// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! A Google Cloud Spanner source engine built on change streams.
//!
//! The engine reads a consistent snapshot of a set of tables, then follows a
//! change stream from just after the snapshot, emitting committed
//! transactions in commit timestamp order along with a progress frontier.
//! Its API is source-neutral (commit-timestamp [`Offset`]s, rows of
//! [`Value`]s, upserts and deletes) so a source SDK can wrap it, and it
//! depends on no Materialize crates.
//!
//! Ingestion, in order:
//! 1. [`SpannerClient::connect`], [`SpannerClient::list_tables`] and
//!    [`SpannerClient::validate_change_stream`].
//! 2. Pick T with [`SpannerClient::current_timestamp`], plan a snapshot at T
//!    with [`SpannerClient::plan_snapshot`], and read every partition with
//!    [`SpannerClient::read_snapshot_partition`]. All rows are as of T.
//! 3. [`ChangeStreamReader::run`] from T + 1µs. Durably record the latest
//!    [`Event::Progress`] offset and resume from it after any error;
//!    [`Error::is_transient`] says whether retrying can help.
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

mod change_stream;
mod client;
mod discover;
mod error;
mod snapshot;
mod types;

pub use crate::change_stream::{ChangeStreamOptions, ChangeStreamReader, Event};
pub use crate::client::{Auth, ConnectionConfig, Dialect, SpannerClient};
pub use crate::discover::{ChangeStreamInfo, DiscoveredTable, ExcludedColumn};
pub use crate::error::Error;
pub use crate::snapshot::{SnapshotPartition, SnapshotRows};
pub use crate::types::{Change, Column, ColumnType, Offset, TableSchema, Value};
