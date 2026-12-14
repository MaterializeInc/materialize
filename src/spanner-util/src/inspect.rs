// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Queries that describe a Spanner database: its tables, its change streams
//! and its current timestamp.
//!
//! The dialect of a database, [`DIALECT_GOOGLE_SQL`] or `POSTGRESQL`, is fixed
//! when the database is created and decides the SQL syntax and the type
//! names. The dialect query is valid in both dialects. [`tables`] and
//! [`change_stream`] need a GoogleSQL database.
//!
//! A source needs every change with its full old row.
//! [`ChangeStreamDesc::unusable_reason`] rejects a stream with an option that
//! silently drops changes or values. It also rejects mutable key range
//! partitions, which use record types this reader does not understand.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use google_cloud_spanner::statement::Statement;
use google_cloud_spanner::transaction::TimestampBound;

use crate::cdc::REQUIRED_VALUE_CAPTURE_TYPE;
use crate::config::Client;
use crate::desc::{SpannerColumnRaw, SpannerTableRaw};
use crate::timestamp::CommitTimestamp;
use crate::{SpannerError, quote_identifier};

pub const DIALECT_GOOGLE_SQL: &str = "GOOGLE_STANDARD_SQL";

/// Returns a timestamp at which a read observes every transaction that
/// committed before this call.
pub async fn strong_read_timestamp(client: &Client) -> Result<CommitTimestamp, SpannerError> {
    let read = async {
        let transaction = client.database().read_only_transaction().build().await?;
        // The transaction may only begin with its first statement.
        let mut results = transaction.execute_query("SELECT 1").await?;
        while results.next().await.transpose()?.is_some() {}
        transaction
            .read_timestamp()
            .as_ref()
            .and_then(CommitTimestamp::from_wkt)
            .ok_or_else(|| SpannerError::ProgrammingError("no read timestamp".into()))
    };
    client
        .unstalled("reading the current timestamp", read)
        .await
}

pub async fn database_dialect(client: &Client) -> Result<String, SpannerError> {
    let sql = "SELECT option_value FROM information_schema.database_options \
               WHERE option_name = 'database_dialect'";
    let mut results = client
        .database()
        .single_use()
        .build()
        .execute_query(sql)
        .await?;
    match results.next().await.transpose()? {
        Some(row) => Ok(row.get::<String>(0)?),
        None => Ok(DIALECT_GOOGLE_SQL.to_string()),
    }
}

/// Returns every user table of a GoogleSQL database.
pub async fn tables(client: &Client) -> Result<Vec<SpannerTableRaw>, SpannerError> {
    let transaction = client.database().read_only_transaction().build().await?;

    let sql = "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, ORDINAL_POSITION \
               FROM INFORMATION_SCHEMA.INDEX_COLUMNS \
               WHERE INDEX_TYPE = 'PRIMARY_KEY' AND ORDINAL_POSITION IS NOT NULL";
    let mut key_ordinals = BTreeMap::new();
    let mut results = transaction.execute_query(sql).await?;
    while let Some(row) = results.next().await.transpose()? {
        let column = (
            row.get::<String>(0)?,
            row.get::<String>(1)?,
            row.get::<String>(2)?,
        );
        let ordinal = u32::try_from(row.get::<i64>(3)? - 1)
            .map_err(|_| SpannerError::ProgrammingError("invalid key ordinal".into()))?;
        key_ordinals.insert(column, ordinal);
    }

    let sql = "SELECT c.TABLE_SCHEMA, c.TABLE_NAME, c.COLUMN_NAME, c.SPANNER_TYPE, \
                      c.IS_NULLABLE, c.IS_GENERATED \
               FROM INFORMATION_SCHEMA.COLUMNS AS c \
               JOIN INFORMATION_SCHEMA.TABLES AS t \
                 ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME \
               WHERE t.TABLE_TYPE = 'BASE TABLE' \
                 AND c.TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS') \
               ORDER BY c.TABLE_SCHEMA, c.TABLE_NAME, c.ORDINAL_POSITION";
    let mut tables: Vec<SpannerTableRaw> = Vec::new();
    let mut results = transaction.execute_query(sql).await?;
    while let Some(row) = results.next().await.transpose()? {
        let schema: String = row.get(0)?;
        let table: String = row.get(1)?;
        let name: String = row.get(2)?;
        let column = SpannerColumnRaw {
            primary_key_ordinal: key_ordinals
                .get(&(schema.clone(), table.clone(), name.clone()))
                .copied(),
            name: name.into(),
            spanner_type: row.get::<String>(3)?.into(),
            is_nullable: row.get::<String>(4)? == "YES",
            is_generated: row.get::<String>(5)? == "ALWAYS",
        };
        match tables.last_mut() {
            Some(last) if *last.schema_name == *schema && *last.name == *table => {
                last.columns.push(column)
            }
            _ => tables.push(SpannerTableRaw {
                schema_name: schema.into(),
                name: table.into(),
                columns: vec![column],
            }),
        }
    }
    Ok(tables)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchedColumns {
    /// Every column, including ones added later.
    All,
    /// The primary key and these columns.
    Some(BTreeSet<String>),
}

/// A change stream as `INFORMATION_SCHEMA` describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeStreamDesc {
    pub name: Arc<str>,
    /// Whether the stream watches every table, including ones created later.
    pub all: bool,
    /// The tables the stream names, by schema and table. Empty if `all`.
    pub tables: BTreeMap<(String, String), WatchedColumns>,
    /// The options that were set explicitly. An option that is absent has its
    /// default.
    pub options: BTreeMap<String, String>,
}

impl ChangeStreamDesc {
    /// Returns `None` if the stream does not watch the table.
    pub fn watched(&self, schema: &str, table: &str) -> Option<&WatchedColumns> {
        if self.all {
            return Some(&WatchedColumns::All);
        }
        self.tables.get(&(schema.to_string(), table.to_string()))
    }

    fn option_enabled(&self, name: &str) -> bool {
        self.options
            .get(name)
            .is_some_and(|v| v.eq_ignore_ascii_case("true"))
    }

    /// Why the stream cannot feed a source, if it cannot.
    pub fn unusable_reason(&self) -> Option<String> {
        let capture = self.options.get("value_capture_type").map(String::as_str);
        if capture != Some(REQUIRED_VALUE_CAPTURE_TYPE) {
            return Some(format!(
                "value_capture_type is {}, but must be {REQUIRED_VALUE_CAPTURE_TYPE}",
                capture.unwrap_or("OLD_AND_NEW_VALUES"),
            ));
        }
        for option in [
            "exclude_insert",
            "exclude_update",
            "exclude_delete",
            "exclude_ttl_deletes",
            "allow_txn_exclusion",
        ] {
            if self.option_enabled(option) {
                return Some(format!("{option} is enabled"));
            }
        }
        if let Some(mode) = self.options.get("partition_mode") {
            if !mode.eq_ignore_ascii_case("IMMUTABLE_KEY_RANGE") {
                return Some(format!("partition_mode is {mode}"));
            }
        }
        None
    }
}

/// Returns `None` if the database has no change stream `name`.
pub async fn change_stream(
    client: &Client,
    name: &str,
) -> Result<Option<ChangeStreamDesc>, SpannerError> {
    let transaction = client.database().read_only_transaction().build().await?;
    let statement = |sql: &str| Statement::builder(sql).add_param("name", name).build();

    let sql = "SELECT `ALL` FROM INFORMATION_SCHEMA.CHANGE_STREAMS \
               WHERE CHANGE_STREAM_SCHEMA = '' AND CHANGE_STREAM_NAME = @name";
    let mut results = transaction.execute_query(statement(sql)).await?;
    let Some(row) = results.next().await.transpose()? else {
        return Ok(None);
    };
    let all: bool = row.get(0)?;

    let sql = "SELECT OPTION_NAME, OPTION_VALUE FROM INFORMATION_SCHEMA.CHANGE_STREAM_OPTIONS \
               WHERE CHANGE_STREAM_SCHEMA = '' AND CHANGE_STREAM_NAME = @name";
    let mut options = BTreeMap::new();
    let mut results = transaction.execute_query(statement(sql)).await?;
    while let Some(row) = results.next().await.transpose()? {
        options.insert(row.get::<String>(0)?, row.get::<String>(1)?);
    }

    let sql = "SELECT TABLE_SCHEMA, TABLE_NAME, ALL_COLUMNS \
               FROM INFORMATION_SCHEMA.CHANGE_STREAM_TABLES \
               WHERE CHANGE_STREAM_SCHEMA = '' AND CHANGE_STREAM_NAME = @name";
    let mut tables = BTreeMap::new();
    let mut results = transaction.execute_query(statement(sql)).await?;
    while let Some(row) = results.next().await.transpose()? {
        let watched = if row.get::<bool>(2)? {
            WatchedColumns::All
        } else {
            WatchedColumns::Some(BTreeSet::new())
        };
        tables.insert((row.get::<String>(0)?, row.get::<String>(1)?), watched);
    }

    let sql = "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME \
               FROM INFORMATION_SCHEMA.CHANGE_STREAM_COLUMNS \
               WHERE CHANGE_STREAM_SCHEMA = '' AND CHANGE_STREAM_NAME = @name";
    let mut results = transaction.execute_query(statement(sql)).await?;
    while let Some(row) = results.next().await.transpose()? {
        let table = (row.get::<String>(0)?, row.get::<String>(1)?);
        if let Some(WatchedColumns::Some(columns)) = tables.get_mut(&table) {
            columns.insert(row.get::<String>(2)?);
        }
    }

    Ok(Some(ChangeStreamDesc {
        name: name.into(),
        all,
        tables,
        options,
    }))
}

pub fn select_statement<'a>(
    schema: &str,
    table: &str,
    columns: impl IntoIterator<Item = &'a str>,
) -> String {
    let columns: Vec<_> = columns.into_iter().map(quote_identifier).collect();
    let table = if schema.is_empty() {
        quote_identifier(table)
    } else {
        format!("{}.{}", quote_identifier(schema), quote_identifier(table))
    };
    // A table can be read with no columns selected, for example when only its
    // row count matters. `SELECT FROM` is not valid, a constant is.
    let columns = if columns.is_empty() {
        "1".to_string()
    } else {
        columns.join(", ")
    };
    format!("SELECT {columns} FROM {table}")
}

/// The bound for a read at exactly `timestamp`.
pub fn read_at(timestamp: CommitTimestamp) -> TimestampBound {
    TimestampBound::read_timestamp(timestamp.to_wkt())
}
