// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Consistent snapshots at an exact commit timestamp.
//!
//! [`SpannerClient::plan_snapshot`] opens one batch read-only transaction at
//! T and splits a `SELECT` of each table into partitions. Partitions are
//! serializable, so they can be read on other workers, and every partition
//! sees the database exactly as of T: all commits with timestamp <= T and
//! none after. Reading the change stream from T + 1µs then continues without
//! gaps or overlap.
//!
//! Reads at T fail once T is older than the database's
//! `version_retention_period` (default one hour). A snapshot that takes
//! longer must start over at a new T.

use google_cloud_spanner::batch::Partition;
use google_cloud_spanner::model::PartitionOptions;
use google_cloud_spanner::result::ResultSet;
use google_cloud_spanner::statement::Statement;
use google_cloud_spanner::transaction::TimestampBound;
use google_cloud_spanner::value::Value as SpannerValue;
use mz_source_sdk::Offset;
use mz_source_sdk::types::{DataType, Row};
use serde::{Deserialize, Serialize};

use crate::client::SpannerClient;
use crate::error::Error;
use crate::types::{CommitTs, TableSchema, decode, offset_to_timestamp};

/// One independently readable piece of a snapshot.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SnapshotPartition {
    /// Index of the table in the slice given to [`SpannerClient::plan_snapshot`].
    pub table_idx: usize,
    partition: Partition,
}

impl SpannerClient {
    /// Plans a snapshot of `tables` as of `at`.
    pub async fn plan_snapshot(
        &self,
        tables: &[TableSchema],
        at: Offset,
    ) -> Result<Vec<SnapshotPartition>, Error> {
        let tx = self
            .db()
            .batch_read_only_transaction()
            .set_timestamp_bound(TimestampBound::read_timestamp(offset_to_timestamp(at)?))
            .build()
            .await
            .map_err(|e| Error::spanner(format!("starting a snapshot at {}", CommitTs(at)), e))?;
        let mut out = Vec::new();
        for (table_idx, table) in tables.iter().enumerate() {
            let partitions = tx
                .partition_query(
                    Statement::builder(self.select_sql(table)).build(),
                    PartitionOptions::default(),
                )
                .await
                .map_err(|e| {
                    Error::spanner(
                        format!("partitioning the snapshot of {}", table.qualified_name()),
                        e,
                    )
                })?;
            out.extend(partitions.into_iter().map(|partition| SnapshotPartition {
                table_idx,
                partition,
            }));
        }
        Ok(out)
    }

    /// Starts reading one partition. `table` is the schema the partition was
    /// planned with.
    pub async fn read_snapshot_partition(
        &self,
        partition: &SnapshotPartition,
        table: &TableSchema,
    ) -> Result<SnapshotRows, Error> {
        let decoder = RowDecoder::new(table);
        let rs = partition.partition.execute(self.db()).await.map_err(|e| {
            Error::spanner(format!("reading the snapshot of {}", decoder.table_name), e)
        })?;
        Ok(SnapshotRows { rs, decoder })
    }

    fn select_sql(&self, table: &TableSchema) -> String {
        let d = self.dialect();
        let columns: Vec<_> = table
            .columns
            .iter()
            .map(|c| d.quote_ident(&c.name))
            .collect();
        let from = match table.schema_name() {
            "" => d.quote_ident(table.table_name()),
            schema => format!(
                "{}.{}",
                d.quote_ident(schema),
                d.quote_ident(table.table_name())
            ),
        };
        format!("SELECT {} FROM {from}", columns.join(", "))
    }
}

/// The rows of one [`SnapshotPartition`], streamed from the server.
pub struct SnapshotRows {
    rs: ResultSet,
    decoder: RowDecoder,
}

impl SnapshotRows {
    /// The next row, in [`TableSchema::columns`] order, or `None` at the end.
    pub async fn next(&mut self) -> Option<Result<Row, Error>> {
        match self.rs.next().await? {
            Ok(row) => Some(self.decoder.decode(row.into_values())),
            Err(e) => Some(Err(Error::spanner(
                format!("reading the snapshot of {}", self.decoder.table_name),
                e,
            ))),
        }
    }
}

/// Decodes the snapshot rows of one table.
pub(crate) struct RowDecoder {
    table_name: String,
    columns: Vec<(String, DataType)>,
}

impl RowDecoder {
    pub(crate) fn new(table: &TableSchema) -> RowDecoder {
        RowDecoder {
            table_name: table.qualified_name(),
            columns: table
                .columns
                .iter()
                .map(|c| (c.name.clone(), c.ty.clone()))
                .collect(),
        }
    }

    /// Decodes the values of one row, in [`TableSchema::columns`] order.
    pub(crate) fn decode(&self, values: Vec<SpannerValue>) -> Result<Row, Error> {
        let mut out = Vec::with_capacity(self.columns.len());
        for (i, (name, ty)) in self.columns.iter().enumerate() {
            let Some(v) = values.get(i) else {
                return Err(Error::Protocol(format!(
                    "snapshot row of {} has {} columns, expected {}",
                    self.table_name,
                    values.len(),
                    self.columns.len()
                )));
            };
            match decode(ty, v) {
                Ok(v) => out.push(v),
                Err(detail) => {
                    return Err(Error::Decode {
                        table: self.table_name.clone(),
                        column: name.clone(),
                        detail,
                    });
                }
            }
        }
        Ok(Row(out))
    }
}
