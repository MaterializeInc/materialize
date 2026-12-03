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
//! - [`PermissiveContext`] is the [`ConnectorContext`] the kit passes to connectors.
//! - [`resolve_config`] checks options and applies defaults, as planning does.
//!
//! The kit needs a Tokio runtime with time enabled, for timeouts.

use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};

use async_trait::async_trait;

use crate::catalog::{Column, TableDesc, TableRef};
use crate::context::{ConnectorContext, TaskHandle};
use crate::error::ConnectorError;
use crate::reader::ChangeKind;
use crate::types::Row;

pub mod conformance;
pub mod driver;
pub mod faults;
pub mod mock;
mod options;
mod rng;
mod workload;

pub use options::resolve_config;

/// Drives a connector's real upstream in tests.
///
/// Only [`apply`](Self::apply) and [`read_table`](Self::read_table) are required. The other methods
/// default to [`UpstreamError::Unsupported`], and the conformance checks that need them report
/// themselves skipped. The kit awaits the methods inline, so their futures need not be `Send`.
///
/// The conformance suite checks the tables the connector discovers when it starts, so a test
/// creates them first, covering every type the connector maps. The suite writes these values,
/// which `apply` must encode for the upstream:
///
/// - Nulls in nullable columns only, and never in keys.
/// - Integers in small signed ranges, and floats that are multiples of 0.25.
/// - Numerics as plain decimal text with at most one fractional digit.
/// - Text of up to 7 ASCII letters and digits, and up to 8 arbitrary bytes.
/// - Times and timestamps in whole microseconds, with timestamps between 1970 and 2033.
/// - JSON objects such as `{"a":1}`, and arrays of up to 2 non-null elements.
/// - Null in every `Unsupported` column.
#[async_trait(?Send)]
pub trait Upstream {
    /// Applies `txn` as one upstream transaction.
    async fn apply(&mut self, txn: &[Mutation]) -> Result<(), String>;

    /// Reads the current contents of `table`, independently of the connector, as rows of the
    /// columns `table.columns` names, in that order.
    ///
    /// The conformance suite checks what it reads against the mutations it applied, so a value
    /// that both this method and the connector decode wrongly still fails the suite.
    async fn read_table(&mut self, table: &TableDesc) -> Result<Vec<Row>, String>;

    /// Applies each of `txns` as its own upstream transaction, in order, such that the connector
    /// reports all of them at one offset.
    async fn apply_tied(&mut self, txns: &[Vec<Mutation>]) -> Result<(), UpstreamError> {
        let _ = txns;
        Err(UpstreamError::Unsupported)
    }

    /// Appends a nullable `column` to `table`. Existing rows hold null in it.
    async fn add_column(&mut self, table: &TableRef, column: &Column) -> Result<(), UpstreamError> {
        let _ = (table, column);
        Err(UpstreamError::Unsupported)
    }

    /// Drops the column named `column`, which is not part of a key, from `table`.
    async fn drop_column(&mut self, table: &TableRef, column: &str) -> Result<(), UpstreamError> {
        let _ = (table, column);
        Err(UpstreamError::Unsupported)
    }

    /// Drops `table`.
    async fn drop_table(&mut self, table: &TableRef) -> Result<(), UpstreamError> {
        let _ = table;
        Err(UpstreamError::Unsupported)
    }

    /// Makes the next `reads` reads of the connector from the upstream fail the way a lost
    /// connection would. Zero disarms faults not yet spent.
    async fn fail_reads(&mut self, reads: usize) -> Result<(), UpstreamError> {
        let _ = reads;
        Err(UpstreamError::Unsupported)
    }
}

/// Why an optional [`Upstream`] method did not do its work.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UpstreamError {
    /// The upstream or its test harness cannot do this.
    Unsupported,
    Failed(String),
}

impl From<String> for UpstreamError {
    fn from(message: String) -> Self {
        UpstreamError::Failed(message)
    }
}

impl fmt::Display for UpstreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            UpstreamError::Unsupported => write!(f, "unsupported"),
            UpstreamError::Failed(message) => write!(f, "{message}"),
        }
    }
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

/// A [`ConnectorContext`] that allows every address and spawns tasks on the current Tokio
/// runtime.
#[derive(Clone, Copy, Debug, Default)]
pub struct PermissiveContext;

#[async_trait]
impl ConnectorContext for PermissiveContext {
    async fn check_address(
        &self,
        host: &str,
        port: u16,
    ) -> Result<Vec<SocketAddr>, ConnectorError> {
        let addresses: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
            .await
            .map_err(|e| ConnectorError::transient(format!("resolving {host}: {e}")))?
            .collect();
        if addresses.is_empty() {
            return Err(ConnectorError::transient(format!(
                "{host} resolves to no address"
            )));
        }
        Ok(addresses)
    }

    fn spawn(&self, _name: &str, task: Pin<Box<dyn Future<Output = ()> + Send>>) -> TaskHandle {
        // The kit depends on no Materialize crate, so `mz_ore::task` is out of reach.
        #[allow(clippy::disallowed_methods)]
        let handle = tokio::spawn(task);
        TaskHandle::new(AbortOnDrop(handle))
    }
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Future for AbortOnDrop {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        // A panicked task completes the handle too, as `TaskHandle` documents.
        Pin::new(&mut self.0).poll(cx).map(|_| ())
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}
