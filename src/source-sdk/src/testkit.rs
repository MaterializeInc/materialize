// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The conformance kit: proves a connector correct locally, without timely or persist.
//!
//! - [`driver`] does with a connector what Materialize's adapter does, enforcing the contract
//!   through [`validate`](crate::validate), and keeps each table's contents.
//! - [`Upstream`] is what a connector's tests implement to write to and read from the real
//!   upstream.
//! - [`conformance`] runs the standard checks against any connector in one call.
//! - [`mock`] is an in-memory connector with fault knobs, the kit's own regression subject.
//! - [`faults`] injects transient errors into readers.
//!
//! The kit needs a Tokio runtime with time enabled, for timeouts.

use async_trait::async_trait;

use crate::catalog::TableDesc;
use crate::reader::ChangeKind;
use crate::types::Row;

pub mod conformance;
pub mod driver;
pub mod faults;
pub mod mock;
mod rng;
mod workload;

/// Drives a connector's real upstream in tests.
#[async_trait]
pub trait Upstream: Send {
    /// Applies `txn` as one upstream transaction.
    async fn apply(&mut self, txn: &[Mutation]) -> Result<(), String>;

    /// Reads the current contents of `table`, independently of the connector, as rows in the order
    /// of `table.columns`.
    async fn read_table(&mut self, table: &TableDesc) -> Result<Vec<Row>, String>;
}

/// One write of an upstream transaction.
///
/// Rows follow the order of `table.columns`, and keys the order of `table.shape`'s key. The kind
/// matches the table's shape:
/// - `Upsert(row)` inserts the row, or replaces the row with the same key.
/// - `Delete(key)` deletes the row with this key, which may not exist.
/// - `Insert(row)` adds the row.
/// - `Retract(row)` removes one copy of this exact row, which exists.
#[derive(Clone, Debug, PartialEq)]
pub struct Mutation {
    pub table: TableDesc,
    pub kind: ChangeKind,
}
