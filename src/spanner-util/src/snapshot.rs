// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Reading the contents of a table at one timestamp.
//!
//! Spanner splits the read into partitions that can run in parallel, on any
//! connection to the same database, so a [`SnapshotPartition`] can be encoded
//! and read through another [`Client`]. All of them observe the table at the
//! same timestamp, which is what lets a change stream that starts just after
//! that timestamp continue from the snapshot.
//!
//! NOTE: The timestamp must stay inside the database's
//! `version_retention_period`, one hour by default, until the last partition
//! has been read. A read that falls out of it fails.
//!
//! The table may have changed between the time its description was read and
//! the timestamp of the snapshot, so [`SnapshotRows::check_columns`] compares
//! the column types of the result.

use google_cloud_spanner::batch::Partition;
use google_cloud_spanner::model::PartitionOptions;
use google_cloud_spanner::result::ResultSet;
use google_cloud_spanner::value::Value;
use itertools::Itertools;
use serde::{Deserialize, Serialize};

use crate::config::Client;
use crate::desc::SpannerTableDesc;
use crate::inspect::{read_at, select_statement};
use crate::timestamp::CommitTimestamp;
use crate::types::SpannerType;
use crate::{SpannerError, quote_identifier};

/// One part of a table as of a fixed timestamp.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SnapshotPartition(Partition);

/// Splits the read of `columns` of a table as of `at` into partitions.
pub async fn plan<'a>(
    client: &Client,
    at: CommitTimestamp,
    schema: &str,
    table: &str,
    columns: impl IntoIterator<Item = &'a str>,
) -> Result<Vec<SnapshotPartition>, SpannerError> {
    let sql = select_statement(schema, table, columns);
    let plan = async {
        let transaction = client
            .database()
            .batch_read_only_transaction()
            .set_timestamp_bound(read_at(at))
            .build()
            .await?;
        let partitions = transaction
            .partition_query(sql.as_str(), PartitionOptions::default())
            .await?;
        Ok::<_, SpannerError>(partitions)
    };
    let partitions = client.unstalled("planning a snapshot", plan).await?;
    Ok(partitions.into_iter().map(SnapshotPartition).collect())
}

impl SnapshotPartition {
    pub fn encode(&self) -> Result<Vec<u8>, SpannerError> {
        serde_json::to_vec(&self.0)
            .map_err(|e| SpannerError::ProgrammingError(format!("snapshot partition: {e}")))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, SpannerError> {
        serde_json::from_slice(bytes)
            .map(SnapshotPartition)
            .map_err(|e| SpannerError::ProgrammingError(format!("snapshot partition: {e}")))
    }

    pub async fn read(&self, client: &Client) -> Result<SnapshotRows, SpannerError> {
        let results = client
            .unstalled(
                "starting a snapshot read",
                self.0.execute(client.database()),
            )
            .await?;
        Ok(SnapshotRows {
            results,
            client: client.clone(),
        })
    }
}

pub struct SnapshotRows {
    results: ResultSet,
    client: Client,
}

impl SnapshotRows {
    /// Fails if a column of the rows does not have the type `table` expects.
    pub fn check_columns(&self, table: &SpannerTableDesc) -> Result<(), String> {
        let metadata = self.results.metadata();
        let columns = metadata
            .column_names()
            .iter()
            .zip_eq(metadata.column_types());
        for (name, ty) in columns {
            let Some(column) = table.columns.iter().find(|c| *c.name == **name) else {
                continue;
            };
            let expected = column.spanner_type();
            let found = SpannerType::from_result_type(&ty.clone().into());
            if found != expected {
                return Err(format!(
                    "column {name} changed type from {expected:?} to {found:?}"
                ));
            }
        }
        Ok(())
    }

    /// Returns the next row, its values in the order of the planned columns.
    pub async fn next(&mut self) -> Result<Option<Vec<Value>>, SpannerError> {
        let next = async { self.results.next().await.transpose() };
        let row = self.client.unstalled("reading snapshot rows", next).await?;
        Ok(row.map(|row| row.raw_values().to_vec()))
    }
}

pub async fn count_rows(
    client: &Client,
    at: CommitTimestamp,
    schema: &str,
    table: &str,
) -> Result<u64, SpannerError> {
    let table = if schema.is_empty() {
        quote_identifier(table)
    } else {
        format!("{}.{}", quote_identifier(schema), quote_identifier(table))
    };
    let sql = format!("SELECT COUNT(*) FROM {table}");
    let mut results = client
        .database()
        .single_use()
        .set_timestamp_bound(read_at(at))
        .build()
        .execute_query(sql.as_str())
        .await?;
    let row = results
        .next()
        .await
        .transpose()?
        .ok_or_else(|| SpannerError::ProgrammingError("COUNT(*) returned no row".into()))?;
    let count: i64 = row.get(0)?;
    u64::try_from(count).map_err(|_| SpannerError::ProgrammingError("negative count".into()))
}
