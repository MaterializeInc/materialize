// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Schema discovery and change stream validation, from `information_schema`.
//!
//! Change streams report neither dropped tables nor most option changes in
//! their records, so the reader repeats these checks whenever Materialize
//! revalidates it (see [`crate::change_stream::ChangeStreamReader::revalidate`]),
//! and also looks for replaced tables (see [`crate::ddl_history`]).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use mz_source_sdk::Offset;
use mz_source_sdk::catalog::Column;

use crate::change_stream;
use crate::client::{Dialect, SpannerClient};
use crate::ddl_history;
use crate::error::Error;
use crate::types::{CommitTs, TableSchema, column_type_from_spanner_type};

/// Schemas that hold system tables, in both dialects.
const SYSTEM_SCHEMAS: &str =
    "('INFORMATION_SCHEMA', 'SPANNER_SYS', 'information_schema', 'spanner_sys', 'pg_catalog')";

/// A user table and the columns that cannot be ingested.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscoveredTable {
    pub schema: TableSchema,
    pub excluded_columns: Vec<ExcludedColumn>,
}

/// A column left out of a [`DiscoveredTable`]'s schema.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExcludedColumn {
    pub name: String,
    pub reason: String,
}

/// A user table that cannot be ingested.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnavailableTable {
    /// `[schema, table]`, as in [`TableSchema::reference`].
    pub reference: Vec<String>,
    pub reason: String,
    pub hint: Option<String>,
}

/// The user tables of a database, split by whether they can be ingested.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Discovered {
    pub tables: Vec<DiscoveredTable>,
    pub unavailable: Vec<UnavailableTable>,
    /// From [`SpannerClient::discover_tables`]: an offset at or after its
    /// schema reads, which a snapshot frontier read later is above.
    pub at: Option<Offset>,
}

/// A validated change stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChangeStreamInfo {
    pub name: String,
    pub value_capture_type: String,
    /// The stream's `retention_period`. `None` when the option is unset and
    /// the server default applies.
    pub retention: Option<Duration>,
    /// The tables the stream tracks, by `(schema, table)`, or `None` for
    /// `FOR ALL`. A table maps to its tracked columns, or to `None` when the
    /// stream tracks all of them. Key columns are always tracked.
    pub tracked: Option<BTreeMap<(String, String), Option<BTreeSet<String>>>>,
}

impl ChangeStreamInfo {
    fn tracks_table(&self, schema: &str, table: &str) -> bool {
        match &self.tracked {
            None => true,
            Some(tracked) => tracked.contains_key(&(schema.to_string(), table.to_string())),
        }
    }

    /// The statement that makes the stream track `schema.table` as well,
    /// for a stream with a `FOR` list.
    fn track_statement(&self, dialect: Dialect, schema: &str, table: &str) -> String {
        let name = |schema: &str, table: &str| match schema {
            "" => dialect.quote_ident(table),
            schema => format!(
                "{}.{}",
                dialect.quote_ident(schema),
                dialect.quote_ident(table)
            ),
        };
        let mut entries: Vec<String> = self
            .tracked
            .iter()
            .flatten()
            .map(|((s, t), columns)| match columns {
                None => name(s, t),
                Some(columns) => {
                    let columns: Vec<_> = columns.iter().map(|c| dialect.quote_ident(c)).collect();
                    format!("{}({})", name(s, t), columns.join(", "))
                }
            })
            .collect();
        entries.push(name(schema, table));
        format!(
            "ALTER CHANGE STREAM {} SET FOR {}",
            self.name,
            entries.join(", ")
        )
    }

    fn tracks_column(&self, schema: &str, table: &str, column: &str) -> bool {
        match &self.tracked {
            None => true,
            Some(tracked) => match tracked.get(&(schema.to_string(), table.to_string())) {
                None => false,
                Some(None) => true,
                Some(Some(columns)) => columns.contains(column),
            },
        }
    }
}

impl SpannerClient {
    /// Lists user tables with their ingestible columns and primary keys.
    pub async fn list_tables(&self) -> Result<Vec<DiscoveredTable>, Error> {
        Ok(self.catalog_tables().await?.tables)
    }

    /// Lists user tables with their ingestible columns and primary keys.
    ///
    /// Generated columns that are not part of the key are excluded, because
    /// change streams do not carry them. Tables whose key has an unsupported
    /// type are unavailable.
    async fn catalog_tables(&self) -> Result<Discovered, Error> {
        let tables = self.table_names().await?;
        let columns = self
            .catalog_query(
                &format!(
                    "SELECT table_schema, table_name, column_name, ordinal_position, \
                     is_nullable, spanner_type, is_generated FROM information_schema.columns \
                     WHERE table_schema NOT IN {SYSTEM_SCHEMAS}"
                ),
                &[],
            )
            .await?;
        let keys = self
            .catalog_query(
                &format!(
                    "SELECT table_schema, table_name, column_name, ordinal_position \
                     FROM information_schema.index_columns \
                     WHERE index_type = 'PRIMARY_KEY' AND table_schema NOT IN {SYSTEM_SCHEMAS}"
                ),
                &[],
            )
            .await?;

        let mut columns_by_table: BTreeMap<(String, String), Vec<_>> = BTreeMap::new();
        for c in &columns {
            columns_by_table
                .entry((c.str(0).to_string(), c.str(1).to_string()))
                .or_default()
                .push(c);
        }
        let mut keys_by_table: BTreeMap<(String, String), Vec<(i64, String)>> = BTreeMap::new();
        for k in &keys {
            keys_by_table
                .entry((k.str(0).to_string(), k.str(1).to_string()))
                .or_default()
                .push((k.i64(3), k.str(2).to_string()));
        }

        let mut out = Discovered::default();
        for id in tables {
            let mut cols = columns_by_table.remove(&id).unwrap_or_default();
            cols.sort_by_key(|c| c.i64(3));
            let mut key_names = keys_by_table.remove(&id).unwrap_or_default();
            key_names.sort();
            let key_names: Vec<String> = key_names.into_iter().map(|(_, n)| n).collect();

            let mut table = DiscoveredTable {
                schema: TableSchema {
                    reference: vec![id.0.clone(), id.1.clone()],
                    columns: Vec::new(),
                    key: Vec::new(),
                },
                excluded_columns: Vec::new(),
            };
            let mut unsupported_key = None;
            for c in cols {
                let name = c.str(2).to_string();
                let spanner_type = c.str(5).to_string();
                let is_key = key_names.contains(&name);
                let reason = match column_type_from_spanner_type(&spanner_type) {
                    None => Some(format!("its type {spanner_type} is not supported")),
                    Some(_) if c.str(6) == "ALWAYS" && !is_key => {
                        Some("change streams do not carry generated columns".into())
                    }
                    Some(ty) => {
                        table.schema.columns.push(Column {
                            name,
                            ty,
                            nullable: c.str(4) == "YES",
                        });
                        None
                    }
                };
                if let Some(reason) = reason {
                    if is_key {
                        unsupported_key = Some((c.str(2).to_string(), spanner_type));
                    }
                    table.excluded_columns.push(ExcludedColumn {
                        name: c.str(2).to_string(),
                        reason,
                    });
                }
            }
            if let Some((column, ty)) = unsupported_key {
                out.unavailable.push(UnavailableTable {
                    reference: vec![id.0.clone(), id.1.clone()],
                    reason: format!(
                        "its primary key column {column} has type {ty}, which is not supported"
                    ),
                    hint: None,
                });
                continue;
            }
            for k in &key_names {
                let idx = table
                    .schema
                    .columns
                    .iter()
                    .position(|c| &c.name == k)
                    .ok_or_else(|| {
                        Error::Protocol(format!("key column {k} of {id:?} is not a column"))
                    })?;
                table.schema.key.push(idx);
            }
            out.tables.push(table);
        }
        Ok(out)
    }

    /// The `(schema, table)` of every user table, sorted.
    async fn table_names(&self) -> Result<Vec<(String, String)>, Error> {
        let rows = self
            .catalog_query(
                &format!(
                    "SELECT table_schema, table_name FROM information_schema.tables \
                     WHERE table_type = 'BASE TABLE' AND table_schema NOT IN {SYSTEM_SCHEMAS}"
                ),
                &[],
            )
            .await?;
        let mut names: Vec<_> = rows
            .iter()
            .map(|t| (t.str(0).to_string(), t.str(1).to_string()))
            .collect();
        names.sort();
        Ok(names)
    }

    /// Validates that `stream` exists and carries full new rows, and lists
    /// the tables it tracks, restricted to their tracked columns. Tables it
    /// does not track are unavailable.
    ///
    /// The discovered columns of a table are exactly those its change records
    /// list, which is what lets the reader treat a record with other columns
    /// as a schema change.
    pub async fn discover_tables(&self, stream: &str) -> Result<Discovered, Error> {
        let info = self.change_stream(stream).await?;
        // A zero-width read checks read permissions and the record format,
        // neither of which the catalog shows.
        let now = self.current_timestamp().await?;
        change_stream::probe(self, stream, now).await?;

        let catalog = self.catalog_tables().await?;
        let mut out = Discovered {
            tables: Vec::new(),
            unavailable: catalog.unavailable,
            at: Some(self.current_timestamp().await?),
        };
        for mut table in catalog.tables {
            let (schema, name) = (table.schema.schema_name(), table.schema.table_name());
            if !info.tracks_table(schema, name) {
                out.unavailable.push(UnavailableTable {
                    reference: table.schema.reference.clone(),
                    reason: format!("change stream {stream} does not track it"),
                    hint: Some(format!(
                        "Run {}, then create the table again.",
                        info.track_statement(self.dialect(), schema, name)
                    )),
                });
                continue;
            }
            let mut kept = TableSchema {
                reference: table.schema.reference.clone(),
                columns: Vec::new(),
                key: Vec::new(),
            };
            for (i, column) in table.schema.columns.iter().enumerate() {
                let is_key = table.schema.key.contains(&i);
                if is_key || info.tracks_column(schema, name, &column.name) {
                    kept.columns.push(column.clone());
                } else {
                    table.excluded_columns.push(ExcludedColumn {
                        name: column.name.clone(),
                        reason: format!("change stream {stream} does not track it"),
                    });
                }
            }
            for &k in &table.schema.key {
                let name = &table.schema.columns[k].name;
                let idx = kept
                    .columns
                    .iter()
                    .position(|c| &c.name == name)
                    .expect("key columns are kept");
                kept.key.push(idx);
            }
            table.schema = kept;
            out.tables.push(table);
        }
        Ok(out)
    }

    /// Reads `stream`'s settings and checks that it carries full new rows of
    /// every change.
    pub async fn change_stream(&self, stream: &str) -> Result<ChangeStreamInfo, Error> {
        change_stream::check_identifier(stream)?;
        let p1 = self.dialect().param(1);
        let streams = self
            .catalog_query(
                &format!(
                    "SELECT * FROM information_schema.change_streams \
                     WHERE change_stream_name = {p1}"
                ),
                &[stream],
            )
            .await?;
        let Some(row) = streams.first() else {
            return Err(Error::ChangeStreamNotFound(stream.to_string()));
        };
        let all_tables = row.bool("all");

        let mut options = BTreeMap::new();
        for o in self
            .catalog_query(
                &format!(
                    "SELECT option_name, option_value FROM information_schema.change_stream_options \
                     WHERE change_stream_name = {p1}"
                ),
                &[stream],
            )
            .await?
        {
            options.insert(o.str(0).to_lowercase(), o.str(1).to_string());
        }
        let option = |name: &str| options.get(name).map(String::as_str);
        let is_true = |name: &str| option(name).is_some_and(|v| v.eq_ignore_ascii_case("true"));
        let mut problems = Vec::new();
        let mut fixes = Vec::new();
        let mut problem = |problem: String, setting: &str| {
            problems.push(problem);
            fixes.push(self.dialect().alter_change_stream(stream, setting));
        };
        // OLD_AND_NEW_VALUES is the server default.
        let value_capture_type = option("value_capture_type")
            .unwrap_or("OLD_AND_NEW_VALUES")
            .to_string();
        if !matches!(
            value_capture_type.as_str(),
            "NEW_ROW" | "NEW_ROW_AND_OLD_VALUES"
        ) {
            problem(
                format!(
                    "change stream {stream} uses {value_capture_type}; Materialize requires NEW_ROW"
                ),
                "value_capture_type = 'NEW_ROW'",
            );
        }
        for name in [
            "exclude_insert",
            "exclude_update",
            "exclude_delete",
            "exclude_ttl_deletes",
        ] {
            if is_true(name) {
                problem(
                    format!(
                        "change stream {stream} sets {name}, so it omits changes and the ingested \
                         tables would diverge"
                    ),
                    &format!("{name} = false"),
                );
            }
        }
        if is_true("allow_txn_exclusion") {
            problem(
                format!(
                    "change stream {stream} sets allow_txn_exclusion, so writers can hide \
                     transactions from it"
                ),
                "allow_txn_exclusion = false",
            );
        }
        if option("partition_mode").is_some_and(|m| m.eq_ignore_ascii_case("MUTABLE_KEY_RANGE")) {
            problem(
                format!(
                    "change stream {stream} uses partition_mode MUTABLE_KEY_RANGE, which is not \
                     supported"
                ),
                "partition_mode = 'IMMUTABLE_KEY_RANGE'",
            );
        }
        if !problems.is_empty() {
            return Err(Error::InvalidChangeStream {
                stream: stream.to_string(),
                problems,
                fixes,
            });
        }

        let tracked = if all_tables {
            None
        } else {
            let mut tracked = BTreeMap::new();
            for t in self
                .catalog_query(
                    &format!(
                        "SELECT * FROM information_schema.change_stream_tables \
                         WHERE change_stream_name = {p1}"
                    ),
                    &[stream],
                )
                .await?
            {
                let id = (
                    t.str("table_schema").to_string(),
                    t.str("table_name").to_string(),
                );
                let columns = (!t.bool("all_columns")).then(BTreeSet::new);
                tracked.insert(id, columns);
            }
            for c in self
                .catalog_query(
                    &format!(
                        "SELECT table_schema, table_name, column_name \
                         FROM information_schema.change_stream_columns \
                         WHERE change_stream_name = {p1}"
                    ),
                    &[stream],
                )
                .await?
            {
                let id = (c.str(0).to_string(), c.str(1).to_string());
                if let Some(Some(columns)) = tracked.get_mut(&id) {
                    columns.insert(c.str(2).to_string());
                }
            }
            Some(tracked)
        };

        let retention = option("retention_period")
            .map(|r| {
                parse_duration(r)
                    .ok_or_else(|| Error::Protocol(format!("cannot parse retention_period {r:?}")))
            })
            .transpose()?;
        Ok(ChangeStreamInfo {
            name: stream.to_string(),
            value_capture_type,
            retention,
            tracked,
        })
    }

    /// Checks what change records do not show: that `stream` still carries
    /// full new rows, and that every one of `tables` still exists, is still
    /// tracked by it, and was not replaced.
    ///
    /// Column changes are left to the records, which list each table's
    /// current columns.
    pub(crate) async fn revalidate(
        &self,
        stream: &str,
        tables: &[TableSchema],
    ) -> Result<(), Error> {
        let info = self.change_stream(stream).await?;
        let existing: BTreeSet<_> = self.table_names().await?.into_iter().collect();
        for (i, table) in tables.iter().enumerate() {
            let (schema, name) = (table.schema_name(), table.table_name());
            let unavailable = |detail: String, hint: String| Error::TableUnavailable {
                table: i,
                name: table.qualified_name(),
                detail,
                hint,
            };
            if !existing.contains(&(schema.to_string(), name.to_string())) {
                return Err(unavailable(
                    "was dropped".into(),
                    "Drop the table in Materialize, and create it again if the upstream table \
                     was recreated."
                        .into(),
                ));
            }
            if !info.tracks_table(schema, name) {
                return Err(unavailable(
                    format!("is no longer tracked by change stream {stream}"),
                    format!(
                        "Changes made while the stream did not track it are lost. Run {}, then \
                         recreate the table in Materialize.",
                        info.track_statement(self.dialect(), schema, name)
                    ),
                ));
            }
        }
        self.check_replaced(tables).await
    }

    /// Fails the first of `tables` that was dropped or renamed away after it
    /// was discovered. The other checks miss that when a table of the same
    /// name and columns took its place.
    async fn check_replaced(&self, tables: &[TableSchema]) -> Result<(), Error> {
        let watch = self.watch();
        if watch.since.is_empty() {
            return Ok(());
        }
        let Some(history) = watch.readable(self.ddl_history().await) else {
            return Ok(());
        };
        for (i, table) in tables.iter().enumerate() {
            let Some(&since) = watch.since.get(&table.reference) else {
                continue;
            };
            let (schema, name) = (table.schema_name(), table.table_name());
            if let Some(change) =
                ddl_history::replacement(self.dialect(), &history, schema, name, since)
            {
                return Err(Error::TableUnavailable {
                    table: i,
                    name: table.qualified_name(),
                    detail: format!(
                        "was replaced upstream by `{}`, committed at {}",
                        change.statement,
                        CommitTs(change.committed)
                    ),
                    hint: "Materialize still holds rows of the replaced table. Drop the table \
                           in Materialize and create it again."
                        .into(),
                });
            }
        }
        Ok(())
    }

    /// Why `table` can no longer be read with its columns, if it cannot: it
    /// was dropped, or one of its columns was dropped or changed type.
    pub(crate) async fn table_problem(&self, table: &TableSchema) -> Result<Option<String>, Error> {
        let tables = self.list_tables().await?;
        let Some(now) = tables
            .iter()
            .find(|t| t.schema.reference == table.reference)
        else {
            return Ok(Some("was dropped".into()));
        };
        for c in &table.columns {
            match now.schema.columns.iter().find(|n| n.name == c.name) {
                None => return Ok(Some(format!("no longer has column {}", c.name))),
                Some(n) if n.ty != c.ty => {
                    return Ok(Some(format!(
                        "column {} changed type from {:?} to {:?}",
                        c.name, c.ty, n.ty
                    )));
                }
                Some(_) => {}
            }
        }
        Ok(None)
    }
}

/// Parses a retention period such as `36h` or `7d`.
fn parse_duration(s: &str) -> Option<Duration> {
    let s = s.trim();
    let split = s.find(|c: char| !c.is_ascii_digit())?;
    let (n, unit) = s.split_at(split);
    let n: u64 = n.parse().ok()?;
    let secs = match unit {
        "s" => n,
        "m" => n.checked_mul(60)?,
        "h" => n.checked_mul(3600)?,
        "d" => n.checked_mul(86400)?,
        _ => return None,
    };
    Some(Duration::from_secs(secs))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test] // allow(test-attribute)
    fn retention_periods() {
        assert_eq!(parse_duration("36h"), Some(Duration::from_secs(36 * 3600)));
        assert_eq!(parse_duration("7d"), Some(Duration::from_secs(7 * 86400)));
        assert_eq!(parse_duration("90m"), Some(Duration::from_secs(5400)));
        assert_eq!(parse_duration("7"), None);
        assert_eq!(parse_duration("1w"), None);
    }

    #[test] // allow(test-attribute)
    fn track_statement_keeps_the_tables_already_tracked() {
        let tracked = BTreeMap::from([
            (("".to_string(), "Singers".to_string()), None),
            (
                ("".to_string(), "Albums".to_string()),
                Some(BTreeSet::from(["title".to_string()])),
            ),
        ]);
        let info = ChangeStreamInfo {
            name: "cs".into(),
            value_capture_type: "NEW_ROW".into(),
            retention: None,
            tracked: Some(tracked),
        };
        assert_eq!(
            info.track_statement(Dialect::GoogleSql, "", "Songs"),
            "ALTER CHANGE STREAM cs SET FOR `Albums`(`title`), `Singers`, `Songs`"
        );
        let info = ChangeStreamInfo {
            tracked: Some(BTreeMap::new()),
            ..info
        };
        assert_eq!(
            info.track_statement(Dialect::PostgreSql, "public", "songs"),
            "ALTER CHANGE STREAM cs SET FOR \"public\".\"songs\""
        );
    }
}
