// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! An in-memory upstream and a connector over it, with knobs that break the contract on purpose.
//!
//! [`MockUpstream`] commits each transaction at its own offset, 10 past the previous one, so
//! frontiers and offsets never coincide by accident. [`MockConnector`] supports both change shapes
//! and both snapshot modes. With a [`Fault`] set, it breaks one rule, which is how the kit proves
//! that its checks catch that kind of bug.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use tokio::sync::watch;

use crate::catalog::{ChangeShape, Discovery, TableDesc, TableRef};
use crate::config::Config;
use crate::connector::{OpenRequest, SourceConnector};
use crate::error::ConnectorError;
use crate::offset::Offset;
use crate::reader::{
    Change, ChangeKind, ChangeWriter, SnapshotTable, SnapshotWriter, SourceReader, TableId,
};
use crate::spec::{Capabilities, ConnectorInfo, SnapshotMode};
use crate::testkit::driver::{Contents, Effect};
use crate::testkit::{Mutation, Upstream};
use crate::types::{Row, Value};

/// The gap between the offsets of consecutive transactions.
const STRIDE: u64 = 10;

/// Rows per [`SnapshotWriter::rows`] call, small so snapshots take several calls.
const SNAPSHOT_BATCH: usize = 2;

/// An in-memory upstream. Clones share the same data.
#[derive(Clone, Debug)]
pub struct MockUpstream {
    shared: Arc<Shared>,
}

#[derive(Debug)]
struct Shared {
    state: Mutex<MockState>,
    /// Bumped on every commit, to wake streams.
    commits: watch::Sender<u64>,
}

#[derive(Debug)]
struct MockState {
    mode: SnapshotMode,
    tables: Vec<TableDesc>,
    log: Vec<(Offset, Vec<Mutation>)>,
}

impl MockUpstream {
    /// An upstream whose connector takes snapshots in `mode`.
    pub fn new(mode: SnapshotMode) -> Self {
        MockUpstream {
            shared: Arc::new(Shared {
                state: Mutex::new(MockState {
                    mode,
                    tables: vec![],
                    log: vec![],
                }),
                commits: watch::channel(0).0,
            }),
        }
    }

    pub fn add_table(&self, table: TableDesc) {
        self.lock().tables.push(table);
    }

    /// Every committed transaction has an offset below this frontier.
    pub fn frontier(&self) -> Offset {
        frontier(&self.lock())
    }

    /// Commits `txn` as one transaction and returns its offset.
    pub fn commit(&self, txn: &[Mutation]) -> Result<Offset, String> {
        let mut state = self.lock();
        let current = frontier(&state);
        let mut contents: BTreeMap<TableRef, Contents> = BTreeMap::new();
        for mutation in txn {
            let Some(table) = state
                .tables
                .iter()
                .find(|t| t.reference == mutation.table.reference)
            else {
                return Err(format!("no table {}", mutation.table.reference));
            };
            let well_formed = match (&table.shape, &mutation.kind) {
                (ChangeShape::Upsert { .. }, ChangeKind::Upsert(row))
                | (ChangeShape::Differential { .. }, ChangeKind::Insert(row))
                | (ChangeShape::Differential { .. }, ChangeKind::Retract(row)) => {
                    row.0.len() == table.columns.len()
                }
                (ChangeShape::Upsert { key }, ChangeKind::Delete(values)) => {
                    values.0.len() == key.len()
                }
                _ => false,
            };
            if !well_formed {
                return Err(format!("malformed mutation {mutation:?}"));
            }
            let entry = contents
                .entry(table.reference.clone())
                .or_insert_with(|| replay(&state.log, table, current));
            let effect = Effect::of(&table.shape, vec![mutation.kind.clone()]);
            if entry.apply(&effect).is_err() {
                return Err(format!(
                    "{} has no row to retract: {mutation:?}",
                    table.reference
                ));
            }
        }
        let offset = Offset(state.log.last().map_or(STRIDE, |(o, _)| o.0 + STRIDE));
        state.log.push((offset, txn.to_vec()));
        self.shared.commits.send_modify(|commits| *commits += 1);
        Ok(offset)
    }

    /// The contents of `table` at `frontier`, sorted.
    pub fn contents_at(&self, table: &TableRef, frontier: Offset) -> Vec<Row> {
        let state = self.lock();
        let Some(desc) = state.tables.iter().find(|t| &t.reference == table) else {
            return vec![];
        };
        replay(&state.log, desc, frontier).rows()
    }

    fn lock(&self) -> MutexGuard<'_, MockState> {
        self.shared.state.lock().expect("mock lock poisoned")
    }
}

fn frontier(state: &MockState) -> Offset {
    Offset(state.log.last().map_or(1, |(o, _)| o.0 + 1))
}

fn replay(log: &[(Offset, Vec<Mutation>)], table: &TableDesc, frontier: Offset) -> Contents {
    let mut contents = Contents::new(&table.shape);
    for (_, txn) in log.iter().take_while(|(o, _)| *o < frontier) {
        let changes = txn
            .iter()
            .filter(|m| m.table.reference == table.reference)
            .map(|m| m.kind.clone())
            .collect();
        // Commit checked every retraction.
        let _ = contents.apply(&Effect::of(&table.shape, changes));
    }
    contents
}

#[async_trait]
impl Upstream for MockUpstream {
    async fn apply(&mut self, txn: &[Mutation]) -> Result<(), String> {
        self.commit(txn).map(|_| ())
    }

    async fn read_table(&mut self, table: &TableDesc) -> Result<Vec<Row>, String> {
        Ok(self.contents_at(&table.reference, self.frontier()))
    }
}

/// A rule [`MockConnector`] breaks on purpose. "First" means the first transaction each `stream`
/// call sends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// Sends the first change of the first transaction twice.
    DuplicateChange,
    /// Omits the first change of the first transaction.
    DropChange,
    /// Sends the first transaction at offset 0.
    OffsetZero,
    /// Sends the second transaction one offset below the first.
    RegressOffset,
    /// Appends a null to the first row of the first transaction.
    WrongArity,
    /// Reverses each transaction's changes in every other reader, so the last change per key
    /// differs between readers.
    Nondeterministic,
    /// Sends the changes to every table but the first of each transaction one offset later.
    SplitTransaction,
    /// Never reports progress, so the frontier stays at the last change offset.
    StallProgress,
    /// Starts each snapshot one past the frontier it reads at.
    WrongSnapshotFrontier,
    /// Skips the first transaction when resuming from a frontier past the first stream's.
    ResumeGap,
}

/// A connector over a [`MockUpstream`].
#[derive(Debug)]
pub struct MockConnector {
    info: ConnectorInfo,
    upstream: MockUpstream,
    fault: Option<Fault>,
    readers: AtomicU64,
    /// The smallest frontier any stream started from, to tell resumption from a fresh start.
    first_from: Arc<Mutex<Option<Offset>>>,
}

impl MockConnector {
    pub fn new(upstream: MockUpstream) -> Self {
        let mode = upstream.lock().mode;
        MockConnector {
            info: ConnectorInfo {
                name: "mock".into(),
                version: "1".into(),
                description: "An in-memory connector for tests.".into(),
                capabilities: Capabilities {
                    snapshot: mode,
                    read_only_safe: true,
                },
                connection_options: vec![],
                source_options: vec![],
                table_options: vec![],
            },
            upstream,
            fault: None,
            readers: AtomicU64::new(0),
            first_from: Arc::new(Mutex::new(None)),
        }
    }

    pub fn with_fault(mut self, fault: Fault) -> Self {
        self.fault = Some(fault);
        self
    }
}

#[async_trait]
impl SourceConnector for MockConnector {
    fn info(&self) -> &ConnectorInfo {
        &self.info
    }

    async fn check_connection(&self, _connection: &Config) -> Result<(), ConnectorError> {
        Ok(())
    }

    async fn discover(
        &self,
        _connection: &Config,
        _source: &Config,
    ) -> Result<Discovery, ConnectorError> {
        Ok(Discovery {
            tables: self.upstream.lock().tables.clone(),
        })
    }

    async fn upstream_frontier(
        &self,
        _connection: &Config,
        _source: &Config,
    ) -> Result<Offset, ConnectorError> {
        Ok(self.upstream.frontier())
    }

    async fn open(&self, request: OpenRequest) -> Result<Box<dyn SourceReader>, ConnectorError> {
        Ok(Box::new(MockReader {
            upstream: self.upstream.clone(),
            tables: request
                .tables
                .iter()
                .map(|t| (t.reference.clone(), t.id))
                .collect(),
            fault: self.fault,
            index: self.readers.fetch_add(1, Ordering::SeqCst),
            first_from: Arc::clone(&self.first_from),
        }))
    }
}

struct MockReader {
    upstream: MockUpstream,
    tables: BTreeMap<TableRef, TableId>,
    fault: Option<Fault>,
    index: u64,
    first_from: Arc<Mutex<Option<Offset>>>,
}

impl MockReader {
    fn reference(&self, table: TableId) -> Result<&TableRef, ConnectorError> {
        self.tables
            .iter()
            .find(|(_, id)| **id == table)
            .map(|(reference, _)| reference)
            .ok_or_else(|| ConnectorError::definite(format!("unknown {table:?}")))
    }

    fn resuming(&self, from: Offset) -> bool {
        let mut first = self.first_from.lock().expect("mock lock poisoned");
        let first = first.get_or_insert(from);
        let resuming = from > *first;
        *first = (*first).min(from);
        resuming
    }

    /// Transactions at or after `from` that touch this reader's tables, the upstream frontier, and
    /// a receiver that wakes on the next commit.
    fn read_from(
        &self,
        from: Offset,
    ) -> (Vec<(Offset, Vec<Change>)>, Offset, watch::Receiver<u64>) {
        let state = self.upstream.lock();
        let txns = state
            .log
            .iter()
            .filter(|(offset, _)| *offset >= from)
            .map(|(offset, txn)| {
                let changes = txn
                    .iter()
                    .filter_map(|m| {
                        let table = *self.tables.get(&m.table.reference)?;
                        Some(Change {
                            table,
                            kind: m.kind.clone(),
                        })
                    })
                    .collect::<Vec<_>>();
                (*offset, changes)
            })
            .filter(|(_, changes)| !changes.is_empty())
            .collect();
        // Subscribed under the state lock, so no commit falls between the read and the wait.
        let commits = self.upstream.shared.commits.subscribe();
        (txns, frontier(&state), commits)
    }
}

#[async_trait]
impl SourceReader for MockReader {
    async fn upstream_frontier(&self) -> Result<Offset, ConnectorError> {
        Ok(self.upstream.frontier())
    }

    async fn snapshot(
        &self,
        tables: &[SnapshotTable],
        out: &mut dyn SnapshotWriter,
    ) -> Result<(), ConnectorError> {
        let mode = self.upstream.lock().mode;
        let current = self.upstream.frontier();
        let mut pending = Vec::new();
        for request in tables {
            let frontier = match mode {
                SnapshotMode::ExactAt => request.frontier,
                SnapshotMode::AtCurrent => current.max(request.frontier),
            };
            let rows = self
                .upstream
                .contents_at(self.reference(request.table)?, frontier);
            let reported = match self.fault {
                Some(Fault::WrongSnapshotFrontier) => Offset(frontier.0 + 1),
                _ => frontier,
            };
            out.start(request.table, reported).await?;
            pending.push((request.table, rows.into_iter()));
        }
        // Interleave tables, as the contract allows.
        loop {
            let mut wrote = false;
            for (table, rows) in &mut pending {
                let batch: Vec<Row> = rows.by_ref().take(SNAPSHOT_BATCH).collect();
                if !batch.is_empty() {
                    wrote = true;
                    out.rows(*table, batch).await?;
                }
            }
            if !wrote {
                break;
            }
        }
        for (table, _) in &pending {
            out.finish(*table).await?;
        }
        Ok(())
    }

    async fn stream(&self, from: Offset, out: &mut dyn ChangeWriter) -> Result<(), ConnectorError> {
        let mut skip_first = self.fault == Some(Fault::ResumeGap) && self.resuming(from);
        let mut cursor = from;
        let mut sent = 0;
        let mut first_offset = None;
        loop {
            let (txns, frontier, mut commits) = self.read_from(cursor);
            for (offset, mut changes) in txns {
                if skip_first {
                    skip_first = false;
                    continue;
                }
                sent += 1;
                let first = sent == 1;
                let mut offset = offset;
                match self.fault {
                    Some(Fault::DuplicateChange) if first => changes.push(changes[0].clone()),
                    Some(Fault::DropChange) if first => {
                        changes.remove(0);
                    }
                    Some(Fault::OffsetZero) if first => offset = Offset(0),
                    Some(Fault::WrongArity) if first => {
                        if let Some(row) = changes.iter_mut().find_map(|c| match &mut c.kind {
                            ChangeKind::Upsert(row)
                            | ChangeKind::Insert(row)
                            | ChangeKind::Retract(row) => Some(row),
                            ChangeKind::Delete(_) => None,
                        }) {
                            row.0.push(Value::Null);
                        }
                    }
                    Some(Fault::RegressOffset) if sent == 2 => {
                        let first: Offset = first_offset.expect("sent one transaction");
                        offset = Offset(first.0 - 1);
                    }
                    Some(Fault::Nondeterministic) if self.index % 2 == 1 => changes.reverse(),
                    _ => {}
                }
                first_offset.get_or_insert(offset);
                if self.fault == Some(Fault::SplitTransaction) && !changes.is_empty() {
                    let lead = changes[0].table;
                    let (head, tail): (Vec<_>, Vec<_>) =
                        changes.into_iter().partition(|c| c.table == lead);
                    out.changes(offset, head).await?;
                    if !tail.is_empty() {
                        out.changes(Offset(offset.0 + 1), tail).await?;
                    }
                } else {
                    out.changes(offset, changes).await?;
                }
            }
            if self.fault != Some(Fault::StallProgress) {
                out.progress(frontier).await?;
            }
            cursor = frontier;
            if commits.changed().await.is_err() {
                // The upstream is gone, so no commit can arrive.
                std::future::pending::<()>().await;
            }
        }
    }
}
