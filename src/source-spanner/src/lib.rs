// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The Google Cloud Spanner source connector, built on change streams.
//!
//! [`CONNECTOR`] implements [`mz_source_sdk::SourceConnector`] on top of an
//! engine that knows nothing about Materialize beyond the SDK's types: it
//! reads a consistent snapshot of a set of tables, then follows a change
//! stream from just after the snapshot, emitting committed transactions in
//! commit timestamp order along with a progress frontier.
//!
//! Ingestion, in order:
//! 1. [`SpannerClient::connect`] and [`SpannerClient::discover_tables`].
//! 2. Pick T with [`SpannerClient::current_timestamp`], plan a snapshot at T
//!    with [`SpannerClient::plan_snapshot`], and read every partition with
//!    [`SpannerClient::read_snapshot_partition`]. All rows are as of T.
//! 3. [`ChangeStreamReader::run`] from T + 1µs. Durably record the latest
//!    [`Event::Progress`] offset and resume from it after any error.
//!
//! Offsets are commit timestamps in microseconds since the Unix epoch, so the
//! SDK's frontier F maps to a snapshot read at F - 1µs and a change stream
//! read from `start_timestamp => F`.
//!
//! The change stream must use `value_capture_type = 'NEW_ROW'` (or
//! `NEW_ROW_AND_OLD_VALUES`): no capture type carries the unmodified columns
//! of an updated row otherwise, so every change becomes an upsert of the
//! full new row. The stream must also be created before T and retain T until
//! the reader catches up.
//!
//! NOTE: the Spanner emulator differs from production in ways tests trip
//! over. It emits FLOAT NaN and infinities as JSON null in change records,
//! the string "NULL" for NULL elements of INT64 arrays (and crashes on NULL
//! elements of STRING arrays), a 9999-12-31 sentinel for commit timestamp
//! columns in INSERT records, and heartbeats only while tailing. It never
//! splits a transaction across partitions, and it churns partitions about
//! every 20 seconds.

#[cfg(test)]
mod bench;
mod change_stream;
mod client;
mod connector;
mod ddl_history;
mod discover;
mod error;
mod record;
mod snapshot;
mod types;

pub use crate::change_stream::{ChangeStreamOptions, ChangeStreamReader, Event};
pub use crate::client::{Auth, ConnectionConfig, Dialect, SpannerClient};
pub use crate::connector::{CONNECTOR, SpannerConnector};
pub use crate::discover::{
    ChangeStreamInfo, Discovered, DiscoveredTable, ExcludedColumn, UnavailableTable,
};
pub use crate::error::Error;
pub use crate::snapshot::{SnapshotPartition, SnapshotRows};
pub use crate::types::TableSchema;
