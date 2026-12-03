// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Transient error injection.
//!
//! A faulty reader counts the writer calls of its `snapshot` and `stream` futures. At the chosen
//! call it blocks that call and fails both futures with a transient error, the way a dropped
//! network connection cancels in-flight work. Each fault is deterministic given the plan's seed.

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::Mutex;
use std::task::Poll;

use async_trait::async_trait;

use crate::catalog::{Column, Discovery};
use crate::config::Config;
use crate::connector::{OpenRequest, SourceConnector};
use crate::context::ConnectorContext;
use crate::error::ConnectorError;
use crate::offset::Offset;
use crate::reader::{
    Change, ChangeWriter, SnapshotTable, SnapshotWriter, SourceReader, StreamEnd, TableId,
};
use crate::spec::{ConnectorInfo, OptionScope};
use crate::testkit::rng::Rng;
use crate::types::Row;

/// Which readers fail, and after how many writer calls.
#[derive(Clone, Debug)]
pub struct FaultPlan {
    rng: Rng,
    remaining: usize,
    max_calls: u64,
}

impl FaultPlan {
    /// Fails each of the next `faults` readers at a random writer call between the first and the
    /// `max_calls`th. Readers after those run unharmed, so a run with retries still finishes.
    pub fn new(seed: u64, faults: usize, max_calls: u64) -> Self {
        FaultPlan {
            rng: Rng::new(seed),
            remaining: faults,
            max_calls: max_calls.max(1),
        }
    }

    /// Wraps `reader` to fail if the plan has faults left.
    pub fn wrap(&mut self, reader: Box<dyn SourceReader>) -> Box<dyn SourceReader> {
        if self.remaining == 0 {
            return reader;
        }
        self.remaining -= 1;
        let fail_at = 1 + self.rng.below(self.max_calls);
        Box::new(FaultyReader {
            inner: reader,
            budget: Budget(Mutex::new(fail_at)),
        })
    }
}

/// A connector whose readers fail as `plan` says.
#[derive(Debug)]
pub struct TransientFaults<C> {
    inner: C,
    plan: Mutex<FaultPlan>,
}

impl<C> TransientFaults<C> {
    pub fn new(inner: C, plan: FaultPlan) -> Self {
        TransientFaults {
            inner,
            plan: Mutex::new(plan),
        }
    }
}

#[async_trait]
impl<C: SourceConnector> SourceConnector for TransientFaults<C> {
    fn info(&self) -> &ConnectorInfo {
        self.inner.info()
    }

    fn validate_config(&self, scope: OptionScope, config: &Config) -> Result<(), ConnectorError> {
        self.inner.validate_config(scope, config)
    }

    async fn check_connection(
        &self,
        cx: &dyn ConnectorContext,
        connection: &Config,
    ) -> Result<(), ConnectorError> {
        self.inner.check_connection(cx, connection).await
    }

    async fn discover(
        &self,
        cx: &dyn ConnectorContext,
        connection: &Config,
        source: &Config,
    ) -> Result<Discovery, ConnectorError> {
        self.inner.discover(cx, connection, source).await
    }

    async fn upstream_frontier(
        &self,
        cx: &dyn ConnectorContext,
        connection: &Config,
        source: &Config,
    ) -> Result<Offset, ConnectorError> {
        self.inner.upstream_frontier(cx, connection, source).await
    }

    async fn open(&self, request: OpenRequest) -> Result<Box<dyn SourceReader>, ConnectorError> {
        let reader = self.inner.open(request).await?;
        Ok(self.plan.lock().expect("plan lock poisoned").wrap(reader))
    }
}

/// Writer calls left before the fault. Zero once it has fired.
#[derive(Debug)]
struct Budget(Mutex<u64>);

impl Budget {
    /// Spends one writer call, returning false once the fault fires.
    fn spend(&self) -> bool {
        let mut left = self.0.lock().expect("budget lock poisoned");
        if *left <= 1 {
            *left = 0;
            false
        } else {
            *left -= 1;
            true
        }
    }

    fn fired(&self) -> bool {
        *self.0.lock().expect("budget lock poisoned") == 0
    }

    /// Blocks forever once the fault fires. [`Budget::race`] then fails the reader future.
    async fn gate(&self) {
        if !self.spend() {
            std::future::pending::<()>().await;
        }
    }

    async fn race<T>(
        &self,
        future: impl Future<Output = Result<T, ConnectorError>>,
    ) -> Result<T, ConnectorError> {
        let mut future = pin!(future);
        poll_fn(|cx| {
            if let Poll::Ready(result) = future.as_mut().poll(cx) {
                return Poll::Ready(result);
            }
            if self.fired() {
                return Poll::Ready(Err(ConnectorError::transient("injected transient fault")));
            }
            Poll::Pending
        })
        .await
    }
}

struct FaultyReader {
    inner: Box<dyn SourceReader>,
    budget: Budget,
}

#[async_trait]
impl SourceReader for FaultyReader {
    async fn upstream_frontier(&self) -> Result<Offset, ConnectorError> {
        self.inner.upstream_frontier().await
    }

    async fn revalidate(&self) -> Result<(), ConnectorError> {
        self.inner.revalidate().await
    }

    async fn snapshot(
        &self,
        tables: &[SnapshotTable],
        out: &mut dyn SnapshotWriter,
    ) -> Result<(), ConnectorError> {
        let mut out = FaultySnapshotWriter {
            inner: out,
            budget: &self.budget,
        };
        self.budget
            .race(self.inner.snapshot(tables, &mut out))
            .await
    }

    async fn stream(
        &self,
        from: Offset,
        out: &mut dyn ChangeWriter,
    ) -> Result<StreamEnd, ConnectorError> {
        let mut out = FaultyChangeWriter {
            inner: out,
            budget: &self.budget,
        };
        self.budget.race(self.inner.stream(from, &mut out)).await
    }

    async fn committed(&self, frontier: Offset) -> Result<(), ConnectorError> {
        self.inner.committed(frontier).await
    }
}

struct FaultySnapshotWriter<'w> {
    inner: &'w mut dyn SnapshotWriter,
    budget: &'w Budget,
}

#[async_trait]
impl SnapshotWriter for FaultySnapshotWriter<'_> {
    async fn start(&mut self, table: TableId, frontier: Offset) -> Result<(), ConnectorError> {
        self.budget.gate().await;
        self.inner.start(table, frontier).await
    }

    async fn schema(&mut self, table: TableId, columns: Vec<Column>) -> Result<(), ConnectorError> {
        self.budget.gate().await;
        self.inner.schema(table, columns).await
    }

    async fn rows(&mut self, table: TableId, rows: Vec<Row>) -> Result<(), ConnectorError> {
        self.budget.gate().await;
        self.inner.rows(table, rows).await
    }

    async fn finish(&mut self, table: TableId) -> Result<(), ConnectorError> {
        self.budget.gate().await;
        self.inner.finish(table).await
    }
}

struct FaultyChangeWriter<'w> {
    inner: &'w mut dyn ChangeWriter,
    budget: &'w Budget,
}

#[async_trait]
impl ChangeWriter for FaultyChangeWriter<'_> {
    async fn schema(&mut self, table: TableId, columns: Vec<Column>) -> Result<(), ConnectorError> {
        self.budget.gate().await;
        self.inner.schema(table, columns).await
    }

    async fn changes(
        &mut self,
        offset: Offset,
        changes: Vec<Change>,
    ) -> Result<(), ConnectorError> {
        self.budget.gate().await;
        self.inner.changes(offset, changes).await
    }

    async fn progress(&mut self, frontier: Offset) -> Result<(), ConnectorError> {
        self.budget.gate().await;
        self.inner.progress(frontier).await
    }
}
