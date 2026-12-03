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
//! their records, so these checks run before reading and again periodically
//! while reading (see [`crate::change_stream::ChangeStreamOptions`]).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use crate::change_stream;
use crate::client::{Dialect, SpannerClient};
use crate::error::Error;
use crate::types::{Column, TableSchema, column_type_from_spanner_type};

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
    pub spanner_type: String,
    pub reason: String,
}

/// A validated change stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChangeStreamInfo {
    pub name: String,
    pub value_capture_type: String,
    /// The stream's `retention_period`. `None` when the option is unset and
    /// the server default applies.
    pub retention: Option<Duration>,
    /// Whether the stream is `FOR ALL`.
    pub all_tables: bool,
}

impl SpannerClient {
    /// Lists user tables with their ingestible columns and primary keys.
    ///
    /// Generated columns that are not part of the key are excluded, because
    /// change streams do not carry them. Tables whose key has an unsupported
    /// type are skipped.
    pub async fn list_tables(&self) -> Result<Vec<DiscoveredTable>, Error> {
        let tables = self
            .catalog_query(
                &format!(
                    "SELECT table_schema, table_name FROM information_schema.tables \
                     WHERE table_type = 'BASE TABLE' AND table_schema NOT IN {SYSTEM_SCHEMAS}"
                ),
                &[],
            )
            .await?;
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

        let mut out = Vec::new();
        for t in &tables {
            let id = (t.str(0).to_string(), t.str(1).to_string());
            let mut cols = columns_by_table.remove(&id).unwrap_or_default();
            cols.sort_by_key(|c| c.i64(3));
            let mut key_names = keys_by_table.remove(&id).unwrap_or_default();
            key_names.sort();
            let key_names: Vec<String> = key_names.into_iter().map(|(_, n)| n).collect();

            let mut schema = TableSchema {
                reference: vec![id.0.clone(), id.1.clone()],
                columns: Vec::new(),
                key: Vec::new(),
            };
            let mut excluded_columns = Vec::new();
            let mut unsupported_key = None;
            for c in cols {
                let name = c.str(2).to_string();
                let spanner_type = c.str(5).to_string();
                let is_key = key_names.contains(&name);
                let reason = match column_type_from_spanner_type(&spanner_type) {
                    None => Some("unsupported type"),
                    Some(_) if c.str(6) == "ALWAYS" && !is_key => {
                        Some("generated columns are not in change streams")
                    }
                    Some(ty) => {
                        schema.columns.push(Column {
                            name,
                            ty,
                            nullable: c.str(4) == "YES",
                        });
                        None
                    }
                };
                if let Some(reason) = reason {
                    if is_key {
                        unsupported_key = Some(spanner_type.clone());
                    }
                    excluded_columns.push(ExcludedColumn {
                        name: c.str(2).to_string(),
                        spanner_type,
                        reason: reason.to_string(),
                    });
                }
            }
            if let Some(ty) = unsupported_key {
                tracing::warn!(table = ?id, key_type = %ty, "skipping table with unsupported key type");
                continue;
            }
            for k in &key_names {
                let idx = schema
                    .columns
                    .iter()
                    .position(|c| &c.name == k)
                    .ok_or_else(|| {
                        Error::Protocol(format!("key column {k} of {id:?} is not a column"))
                    })?;
                schema.key.push(idx);
            }
            out.push(DiscoveredTable {
                schema,
                excluded_columns,
            });
        }
        Ok(out)
    }

    /// Validates that `stream` exists, carries full new rows for every column
    /// of `tables`, and can be read. Returns its settings.
    pub async fn validate_change_stream(
        &self,
        stream: &str,
        tables: &[TableSchema],
    ) -> Result<ChangeStreamInfo, Error> {
        let info = self.check_change_stream(stream, tables).await?;
        // A zero-width read checks read permissions and the record format,
        // neither of which the catalog shows.
        let now = self.current_timestamp().await?;
        change_stream::probe(self, stream, now).await?;
        Ok(info)
    }

    /// The catalog half of [`SpannerClient::validate_change_stream`].
    pub(crate) async fn check_change_stream(
        &self,
        stream: &str,
        tables: &[TableSchema],
    ) -> Result<ChangeStreamInfo, Error> {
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
        let alter = |setting: &str| match self.dialect() {
            Dialect::GoogleSql => format!("ALTER CHANGE STREAM {stream} SET OPTIONS ({setting})"),
            Dialect::PostgreSql => format!("ALTER CHANGE STREAM {stream} SET ({setting})"),
        };

        let mut problems = Vec::new();
        // OLD_AND_NEW_VALUES is the server default.
        let value_capture_type = option("value_capture_type")
            .unwrap_or("OLD_AND_NEW_VALUES")
            .to_string();
        if !matches!(
            value_capture_type.as_str(),
            "NEW_ROW" | "NEW_ROW_AND_OLD_VALUES"
        ) {
            problems.push(format!(
                "change stream {stream} uses {value_capture_type}; Materialize requires NEW_ROW: {}",
                alter("value_capture_type = 'NEW_ROW'")
            ));
        }
        for name in [
            "exclude_insert",
            "exclude_update",
            "exclude_delete",
            "exclude_ttl_deletes",
        ] {
            if is_true(name) {
                problems.push(format!(
                    "change stream {stream} sets {name}, so it omits changes and the ingested \
                     tables would diverge: {}",
                    alter(&format!("{name} = false"))
                ));
            }
        }
        if is_true("allow_txn_exclusion") {
            problems.push(format!(
                "change stream {stream} sets allow_txn_exclusion, so writers can hide \
                 transactions from it: {}",
                alter("allow_txn_exclusion = false")
            ));
        }
        if option("partition_mode").is_some_and(|m| m.eq_ignore_ascii_case("MUTABLE_KEY_RANGE")) {
            problems.push(format!(
                "change stream {stream} uses partition_mode MUTABLE_KEY_RANGE, which is not \
                 supported: {}",
                alter("partition_mode = 'IMMUTABLE_KEY_RANGE'")
            ));
        }

        if !all_tables {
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
                tracked.insert(
                    (
                        t.str("table_schema").to_string(),
                        t.str("table_name").to_string(),
                    ),
                    t.bool("all_columns"),
                );
            }
            let mut tracked_columns = BTreeSet::new();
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
                tracked_columns.insert((
                    c.str(0).to_string(),
                    c.str(1).to_string(),
                    c.str(2).to_string(),
                ));
            }
            for table in tables {
                let id = (
                    table.schema_name().to_string(),
                    table.table_name().to_string(),
                );
                let name = table.qualified_name();
                match tracked.get(&id) {
                    None => problems.push(format!(
                        "change stream {stream} does not track table {name}: add it to the \
                         stream's FOR clause with ALTER CHANGE STREAM {stream} SET FOR ..."
                    )),
                    Some(true) => {}
                    Some(false) => {
                        for (i, c) in table.columns.iter().enumerate() {
                            let tracked = tracked_columns.contains(&(
                                id.0.clone(),
                                id.1.clone(),
                                c.name.clone(),
                            ));
                            if !tracked && !table.key.contains(&i) {
                                problems.push(format!(
                                    "change stream {stream} does not track column {name}.{}: \
                                     track all columns with ALTER CHANGE STREAM {stream} SET FOR {name}",
                                    c.name
                                ));
                            }
                        }
                    }
                }
            }
        }

        if !problems.is_empty() {
            return Err(Error::InvalidChangeStream {
                stream: stream.to_string(),
                problems,
            });
        }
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
            all_tables,
        })
    }

    /// Checks that every table still exists with every ingested column at
    /// the same type.
    pub(crate) async fn check_tables_unchanged(&self, tables: &[TableSchema]) -> Result<(), Error> {
        let current: BTreeMap<_, _> = self
            .list_tables()
            .await?
            .into_iter()
            .map(|t| (t.schema.reference.clone(), t.schema))
            .collect();
        for table in tables {
            let name = table.qualified_name();
            let Some(now) = current.get(&table.reference) else {
                return Err(Error::SchemaChanged {
                    table: name,
                    detail: "the table was dropped".into(),
                });
            };
            for c in &table.columns {
                match now.columns.iter().find(|n| n.name == c.name) {
                    None => {
                        return Err(Error::SchemaChanged {
                            table: name,
                            detail: format!("column {} was dropped", c.name),
                        });
                    }
                    Some(n) if n.ty != c.ty => {
                        return Err(Error::SchemaChanged {
                            table: name,
                            detail: format!(
                                "column {} changed type from {:?} to {:?}",
                                c.name, c.ty, n.ty
                            ),
                        });
                    }
                    Some(_) => {}
                }
            }
        }
        Ok(())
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

    #[test]
    fn retention_periods() {
        assert_eq!(parse_duration("36h"), Some(Duration::from_secs(36 * 3600)));
        assert_eq!(parse_duration("7d"), Some(Duration::from_secs(7 * 86400)));
        assert_eq!(parse_duration("90m"), Some(Duration::from_secs(5400)));
        assert_eq!(parse_duration("7"), None);
        assert_eq!(parse_duration("1w"), None);
    }
}
