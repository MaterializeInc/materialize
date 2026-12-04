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
//! [`MockUpstream`] logs each transaction, group of tied transactions and schema change at its own
//! offset, 10 past the previous one, so frontiers and offsets never coincide by accident. It
//! supports every optional [`Upstream`] method. [`MockConnector`] supports both change shapes,
//! declares a table's new schema before its first row in that schema, and
//! reports a dropped table as a definite error for that table, from
//! [`revalidate`](SourceReader::revalidate) or when its stream reaches the drop. With a [`Fault`]
//! set, it breaks one
//! rule, which is how the kit proves that its checks catch that kind of bug.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use tokio::sync::watch;

use crate::catalog::{ChangeShape, Column, Discovery, TableDesc, TableRef};
use crate::config::Config;
use crate::connector::{OpenRequest, SourceConnector};
use crate::context::ConnectorContext;
use crate::error::ConnectorError;
use crate::offset::Offset;
use crate::order::OrderedValues;
use crate::reader::{
    Change, ChangeKind, ChangeWriter, SnapshotTable, SnapshotWriter, SourceReader, StreamEnd,
    TableId,
};
use crate::spec::{Capabilities, ConnectorInfo};
use crate::testkit::driver::{Contents, Effect};
use crate::testkit::{Mutation, Upstream, UpstreamError};
use crate::types::{Key, Row, Value};

/// The gap between the offsets of consecutive log entries.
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
    /// Bumped on every log entry, to wake streams.
    commits: watch::Sender<u64>,
}

#[derive(Debug)]
struct MockState {
    /// Tables as created. Columns are only appended and key columns are never dropped, so the key
    /// indices stay valid for stored rows.
    tables: Vec<TableDesc>,
    log: Vec<(Offset, Entry)>,
    /// Reads left to fail, see [`Upstream::fail_reads`].
    failing_reads: usize,
}

/// One upstream event. Stored rows hold a value for every column their table had when they were
/// written, in the order the columns were added, with null in dropped columns.
#[derive(Clone, Debug)]
enum Entry {
    /// Transactions that share one offset, in commit order.
    Commit(Vec<Vec<Write>>),
    AddColumn(TableRef, Column),
    DropColumn(TableRef, String),
    DropTable(TableRef),
}

#[derive(Clone, Debug)]
struct Write {
    table: TableRef,
    kind: ChangeKind,
}

/// A table's schema at some frontier.
#[derive(Clone, Debug)]
struct Schema {
    /// Every column the table has had, in the order they were added, and whether it still exists.
    columns: Vec<(Column, bool)>,
    dropped: bool,
}

impl Schema {
    fn live(&self) -> Vec<Column> {
        self.columns
            .iter()
            .filter(|(_, live)| *live)
            .map(|(column, _)| column.clone())
            .collect()
    }

    /// The stored position of the live column `name`.
    fn position(&self, name: &str) -> Option<usize> {
        self.columns
            .iter()
            .position(|(column, live)| *live && column.name == name)
    }

    /// A stored row, padded to this schema, as the values of `columns`.
    fn project(&self, row: &Row, columns: &[Column]) -> Option<Row> {
        columns
            .iter()
            .map(|c| {
                let i = self.position(&c.name)?;
                Some(row.0.get(i).cloned().unwrap_or(Value::Null))
            })
            .collect::<Option<Vec<_>>>()
            .map(Row)
    }

    /// A stored change with its rows padded to this schema and null in dropped columns, so that
    /// rows written before and after a schema change compare equal.
    fn fit(&self, kind: &ChangeKind) -> ChangeKind {
        let fit = |row: &Row| {
            let values = self
                .columns
                .iter()
                .enumerate()
                .map(|(i, (_, live))| match row.0.get(i) {
                    Some(value) if *live => value.clone(),
                    _ => Value::Null,
                })
                .collect();
            Row(values)
        };
        match kind {
            ChangeKind::Upsert(row) => ChangeKind::Upsert(fit(row)),
            ChangeKind::Insert(row) => ChangeKind::Insert(fit(row)),
            ChangeKind::Retract(row) => ChangeKind::Retract(fit(row)),
            ChangeKind::Delete(key) => ChangeKind::Delete(key.clone()),
        }
    }

    /// `table` described in its live columns.
    fn desc(&self, table: &TableDesc) -> TableDesc {
        let live = self.live();
        let remap = |key: &[usize]| -> Vec<usize> {
            key.iter()
                .map(|&i| {
                    let name = &table.columns[i].name;
                    live.iter()
                        .position(|c| &c.name == name)
                        .expect("key columns are never dropped")
                })
                .collect()
        };
        let shape = match &table.shape {
            ChangeShape::Upsert { key } => ChangeShape::Upsert { key: remap(key) },
            ChangeShape::Differential { key } => ChangeShape::Differential {
                key: key.as_deref().map(remap),
            },
        };
        TableDesc {
            reference: table.reference.clone(),
            columns: live,
            shape,
            details: table.details.clone(),
        }
    }
}

impl MockState {
    fn table(&self, reference: &TableRef) -> Result<&TableDesc, String> {
        self.tables
            .iter()
            .find(|t| &t.reference == reference)
            .ok_or_else(|| format!("no table {reference}"))
    }

    /// Every log entry has an offset below this frontier.
    fn frontier(&self) -> Offset {
        Offset(self.log.last().map_or(1, |(o, _)| o.0 + 1))
    }

    fn schema_at(&self, table: &TableDesc, frontier: Offset) -> Schema {
        let mut schema = Schema {
            columns: table.columns.iter().map(|c| (c.clone(), true)).collect(),
            dropped: false,
        };
        for (_, entry) in self.log.iter().take_while(|(o, _)| *o < frontier) {
            match entry {
                Entry::AddColumn(t, column) if *t == table.reference => {
                    schema.columns.push((column.clone(), true));
                }
                Entry::DropColumn(t, name) if *t == table.reference => {
                    for (column, live) in &mut schema.columns {
                        if column.name == *name {
                            *live = false;
                        }
                    }
                }
                Entry::DropTable(t) if *t == table.reference => schema.dropped = true,
                _ => {}
            }
        }
        schema
    }

    /// `table`'s schema and stored contents at `frontier`, with rows fitted to that schema.
    fn replay(&self, table: &TableDesc, frontier: Offset) -> (Schema, Contents) {
        let schema = self.schema_at(table, frontier);
        let mut contents = Contents::new(&table.shape);
        for (_, entry) in self.log.iter().take_while(|(o, _)| *o < frontier) {
            if let Entry::Commit(txns) = entry {
                let changes = txns
                    .iter()
                    .flatten()
                    .filter(|w| w.table == table.reference)
                    .map(|w| schema.fit(&w.kind))
                    .collect();
                // The commit checked every retraction.
                let _ = contents.apply(&Effect::of(&table.shape, changes));
            }
        }
        (schema, contents)
    }

    /// `table`'s live columns and rows at `frontier`, or `None` if it was dropped.
    fn rows_at(&self, table: &TableDesc, frontier: Offset) -> Option<(Vec<Column>, Vec<Row>)> {
        let (schema, contents) = self.replay(table, frontier);
        if schema.dropped {
            return None;
        }
        let live = schema.live();
        let mut rows: Vec<OrderedValues> = contents
            .rows()
            .iter()
            .map(|row| OrderedValues(schema.project(row, &live).expect("live columns").0))
            .collect();
        rows.sort();
        Some((live, rows.into_iter().map(|v| Row(v.0)).collect()))
    }

    /// `table`'s current schema, if the table exists and was not dropped.
    fn live_schema(&self, reference: &TableRef) -> Result<(TableDesc, Schema), String> {
        let table = self.table(reference)?.clone();
        let schema = self.schema_at(&table, self.frontier());
        if schema.dropped {
            return Err(format!("table {reference} was dropped"));
        }
        Ok((table, schema))
    }

    fn push(&mut self, entry: Entry) -> Offset {
        let offset = Offset(self.log.last().map_or(STRIDE, |(o, _)| o.0 + STRIDE));
        self.log.push((offset, entry));
        offset
    }
}

/// Converts `mutation`, in the columns of `mutation.table`, to a stored change of `table`.
fn store(table: &TableDesc, schema: &Schema, mutation: &Mutation) -> Result<ChangeKind, String> {
    let desc = &mutation.table;
    let malformed = || format!("malformed mutation {mutation:?}");
    if let Some(column) = desc
        .columns
        .iter()
        .find(|c| schema.position(&c.name).is_none())
    {
        return Err(format!("{} has no column {}", table.reference, column.name));
    }
    let row = |row: &Row| -> Result<Row, String> {
        if row.0.len() != desc.columns.len() {
            return Err(malformed());
        }
        let mut stored = Vec::with_capacity(schema.columns.len());
        for (column, live) in &schema.columns {
            let given = desc.columns.iter().position(|c| c.name == column.name);
            stored.push(match given {
                Some(i) if *live => row.0[i].clone(),
                _ if !*live || column.nullable => Value::Null,
                _ => return Err(format!("no value for column {}", column.name)),
            });
        }
        Ok(Row(stored))
    };
    match (&table.shape, &mutation.kind) {
        (ChangeShape::Upsert { .. }, ChangeKind::Upsert(r)) => Ok(ChangeKind::Upsert(row(r)?)),
        (ChangeShape::Differential { .. }, ChangeKind::Insert(r)) => {
            Ok(ChangeKind::Insert(row(r)?))
        }
        (ChangeShape::Differential { .. }, ChangeKind::Retract(r)) => {
            Ok(ChangeKind::Retract(row(r)?))
        }
        (ChangeShape::Upsert { key }, ChangeKind::Delete(values)) => {
            let ChangeShape::Upsert { key: given } = &desc.shape else {
                return Err(malformed());
            };
            if values.0.len() != given.len() || given.len() != key.len() {
                return Err(malformed());
            }
            let mut stored = Vec::with_capacity(key.len());
            for &i in key {
                let name = &schema.columns[i].0.name;
                let p = given
                    .iter()
                    .position(|&j| desc.columns.get(j).is_some_and(|c| &c.name == name))
                    .ok_or_else(malformed)?;
                stored.push(values.0[p].clone());
            }
            Ok(ChangeKind::Delete(Key(stored)))
        }
        _ => Err(malformed()),
    }
}

impl Default for MockUpstream {
    fn default() -> Self {
        Self::new()
    }
}

impl MockUpstream {
    pub fn new() -> Self {
        MockUpstream {
            shared: Arc::new(Shared {
                state: Mutex::new(MockState {
                    tables: vec![],
                    log: vec![],
                    failing_reads: 0,
                }),
                commits: watch::channel(0).0,
            }),
        }
    }

    pub fn add_table(&self, table: TableDesc) {
        self.lock().tables.push(table);
    }

    /// Every committed transaction and schema change has an offset below this frontier.
    pub fn frontier(&self) -> Offset {
        self.lock().frontier()
    }

    /// Commits `txn` as one transaction and returns its offset.
    pub fn commit(&self, txn: &[Mutation]) -> Result<Offset, String> {
        self.commit_tied(&[txn.to_vec()])
    }

    /// Commits each of `txns` as its own transaction, all at one offset, and returns the offset.
    pub fn commit_tied(&self, txns: &[Vec<Mutation>]) -> Result<Offset, String> {
        let mut state = self.lock();
        let current = state.frontier();
        let mut contents: BTreeMap<TableRef, Contents> = BTreeMap::new();
        let mut stored = Vec::with_capacity(txns.len());
        for txn in txns {
            let mut writes = Vec::with_capacity(txn.len());
            for mutation in txn {
                let reference = &mutation.table.reference;
                let (table, schema) = state.live_schema(reference)?;
                let kind = store(&table, &schema, mutation)?;
                let entry = contents
                    .entry(reference.clone())
                    .or_insert_with(|| state.replay(&table, current).1);
                if entry
                    .apply(&Effect::of(&table.shape, vec![kind.clone()]))
                    .is_err()
                {
                    return Err(format!("{reference} has no row to retract: {mutation:?}"));
                }
                writes.push(Write {
                    table: reference.clone(),
                    kind,
                });
            }
            stored.push(writes);
        }
        let offset = state.push(Entry::Commit(stored));
        drop(state);
        self.notify();
        Ok(offset)
    }

    /// The contents of `table` at `frontier` in its columns there, sorted. Empty if the table does
    /// not exist or was dropped.
    pub fn contents_at(&self, table: &TableRef, frontier: Offset) -> Vec<Row> {
        let state = self.lock();
        let Ok(desc) = state.table(table) else {
            return vec![];
        };
        state
            .rows_at(desc, frontier)
            .map_or(vec![], |(_, rows)| rows)
    }

    /// Logs a schema change after `check` accepts it.
    fn change_schema(
        &self,
        table: &TableRef,
        check: impl FnOnce(&TableDesc, &Schema) -> Result<(), String>,
        entry: Entry,
    ) -> Result<(), UpstreamError> {
        let mut state = self.lock();
        let (desc, schema) = state.live_schema(table)?;
        check(&desc, &schema)?;
        state.push(entry);
        drop(state);
        self.notify();
        Ok(())
    }

    fn notify(&self) {
        self.shared.commits.send_modify(|commits| *commits += 1);
    }

    fn lock(&self) -> MutexGuard<'_, MockState> {
        self.shared.state.lock().expect("mock lock poisoned")
    }
}

#[async_trait(?Send)]
impl Upstream for MockUpstream {
    async fn apply(&mut self, txn: &[Mutation]) -> Result<(), String> {
        self.commit(txn).map(|_| ())
    }

    async fn read_table(&mut self, table: &TableDesc) -> Result<Vec<Row>, String> {
        let state = self.lock();
        let (desc, _) = state.live_schema(&table.reference)?;
        let (schema, contents) = state.replay(&desc, state.frontier());
        contents
            .rows()
            .iter()
            .map(|row| {
                schema.project(row, &table.columns).ok_or_else(|| {
                    format!("{} lacks a column of {:?}", table.reference, table.columns)
                })
            })
            .collect()
    }

    async fn apply_tied(&mut self, txns: &[Vec<Mutation>]) -> Result<(), UpstreamError> {
        self.commit_tied(txns)?;
        Ok(())
    }

    async fn add_column(&mut self, table: &TableRef, column: &Column) -> Result<(), UpstreamError> {
        let name = column.name.clone();
        let nullable = column.nullable;
        self.change_schema(
            table,
            |_, schema| {
                if !nullable {
                    return Err(format!("column {name} is not nullable"));
                }
                if schema.columns.iter().any(|(c, _)| c.name == name) {
                    return Err(format!("{table} already had a column {name}"));
                }
                Ok(())
            },
            Entry::AddColumn(table.clone(), column.clone()),
        )
    }

    async fn drop_column(&mut self, table: &TableRef, column: &str) -> Result<(), UpstreamError> {
        self.change_schema(
            table,
            |desc, schema| {
                schema
                    .position(column)
                    .ok_or_else(|| format!("{table} has no column {column}"))?;
                let key = match &desc.shape {
                    ChangeShape::Upsert { key } => key.clone(),
                    ChangeShape::Differential { key } => key.clone().unwrap_or_default(),
                };
                if key.iter().any(|&i| desc.columns[i].name == column) {
                    return Err(format!("column {column} is part of the key of {table}"));
                }
                Ok(())
            },
            Entry::DropColumn(table.clone(), column.into()),
        )
    }

    async fn drop_table(&mut self, table: &TableRef) -> Result<(), UpstreamError> {
        self.change_schema(table, |_, _| Ok(()), Entry::DropTable(table.clone()))
    }

    async fn fail_reads(&mut self, reads: usize) -> Result<(), UpstreamError> {
        self.lock().failing_reads = reads;
        Ok(())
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
    /// Reverses each offset's changes in every other reader, so the last change per key differs
    /// between readers.
    Nondeterministic,
    /// Sends the changes to every table but the first of each transaction one offset later.
    SplitTransaction,
    /// Never reports progress, so the frontier stays at the last change offset.
    StallProgress,
    /// Starts each snapshot one past the frontier it reads at.
    WrongSnapshotFrontier,
    /// Skips the first transaction when resuming from a frontier past the first stream's.
    ResumeGap,
    /// Sends the transactions that share an offset in reverse order.
    TieOrder,
    /// Sends rows in a changed schema without declaring it.
    UndeclaredSchema,
    /// Reports a dropped table as a definite error for the whole source.
    SourceScopedDrop,
    /// Reports injected read failures as definite errors.
    TransientAsDefinite,
    /// Returns [`StreamEnd::UpstreamClosed`] once the stream has caught up with the upstream.
    CloseWhenCaughtUp,
    /// Refuses to open a reader without tables.
    NeedsTables,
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
        MockConnector {
            info: ConnectorInfo {
                name: "mock".into(),
                version: "1".into(),
                description: "An in-memory connector for tests.".into(),
                capabilities: Capabilities::new()
                    .read_only_safe()
                    .prefers_single_replica(),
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

    async fn check_connection(
        &self,
        _cx: &dyn ConnectorContext,
        _connection: &Config,
    ) -> Result<(), ConnectorError> {
        Ok(())
    }

    async fn discover(
        &self,
        _cx: &dyn ConnectorContext,
        _connection: &Config,
        _source: &Config,
    ) -> Result<Discovery, ConnectorError> {
        let state = self.upstream.lock();
        let current = state.frontier();
        let tables = state
            .tables
            .iter()
            .filter_map(|table| {
                let schema = state.schema_at(table, current);
                (!schema.dropped).then(|| schema.desc(table))
            })
            .collect();
        Ok(Discovery {
            tables,
            ..Default::default()
        })
    }

    async fn upstream_frontier(
        &self,
        _cx: &dyn ConnectorContext,
        _connection: &Config,
        _source: &Config,
    ) -> Result<Offset, ConnectorError> {
        Ok(self.upstream.frontier())
    }

    async fn open(&self, request: OpenRequest) -> Result<Box<dyn SourceReader>, ConnectorError> {
        if self.fault == Some(Fault::NeedsTables) && request.tables.is_empty() {
            return Err(ConnectorError::internal("a reader needs a table"));
        }
        // A reader without tables sends no changes, so [`Fault::Nondeterministic`] does not
        // count it.
        let index = match request.tables.is_empty() {
            true => 0,
            false => self.readers.fetch_add(1, Ordering::SeqCst),
        };
        Ok(Box::new(MockReader {
            upstream: self.upstream.clone(),
            tables: request
                .tables
                .iter()
                .map(|t| (t.desc.reference.clone(), (t.id, t.desc.columns.clone())))
                .collect(),
            fault: self.fault,
            index,
            first_from: Arc::clone(&self.first_from),
        }))
    }
}

struct MockReader {
    upstream: MockUpstream,
    /// The reader's tables, with the columns their rows start out in.
    tables: BTreeMap<TableRef, (TableId, Vec<Column>)>,
    fault: Option<Fault>,
    index: u64,
    first_from: Arc<Mutex<Option<Offset>>>,
}

/// What a stream sends for one log entry.
enum Batch {
    /// Changes at one offset: per transaction, the changes to the reader's tables, in each table's
    /// live columns at the offset, which `schemas` lists for every table the changes touch.
    Commit {
        offset: Offset,
        txns: Vec<Vec<Change>>,
        schemas: BTreeMap<TableId, Vec<Column>>,
    },
    /// One of the reader's tables was dropped.
    Dropped(TableId),
}

impl MockReader {
    fn table(&self, table: TableId) -> Result<(&TableRef, &Vec<Column>), ConnectorError> {
        self.tables
            .iter()
            .find(|(_, (id, _))| *id == table)
            .map(|(reference, (_, columns))| (reference, columns))
            .ok_or_else(|| ConnectorError::definite(format!("unknown {table:?}")))
    }

    fn dropped(&self, table: TableId) -> ConnectorError {
        let error = ConnectorError::definite("the upstream table was dropped");
        match self.fault {
            Some(Fault::SourceScopedDrop) => error,
            _ => error.for_table(table),
        }
    }

    /// Spends one injected read failure, if any are left.
    fn read(&self) -> Result<(), ConnectorError> {
        let mut state = self.upstream.lock();
        if state.failing_reads == 0 {
            return Ok(());
        }
        state.failing_reads -= 1;
        Err(match self.fault {
            Some(Fault::TransientAsDefinite) => ConnectorError::definite("injected read failure"),
            _ => ConnectorError::transient("injected read failure"),
        })
    }

    fn resuming(&self, from: Offset) -> bool {
        let mut first = self.first_from.lock().expect("mock lock poisoned");
        let first = first.get_or_insert(from);
        let resuming = from > *first;
        *first = (*first).min(from);
        resuming
    }

    /// The batches at or after `cursor` for this reader's tables, the upstream frontier, and a
    /// receiver that wakes on the next log entry. A dropped table ends the batches.
    fn read_from(&self, cursor: Offset) -> (Vec<Batch>, Offset, watch::Receiver<u64>) {
        let state = self.upstream.lock();
        // Subscribed under the state lock, so no entry falls between the read and the wait.
        let commits = self.upstream.shared.commits.subscribe();
        let frontier = state.frontier();
        for (reference, (id, _)) in &self.tables {
            if let Ok(table) = state.table(reference)
                && state.schema_at(table, cursor).dropped
            {
                return (vec![Batch::Dropped(*id)], frontier, commits);
            }
        }
        let mut batches = vec![];
        for (offset, entry) in state.log.iter().filter(|(o, _)| *o >= cursor) {
            match entry {
                Entry::DropTable(reference) => {
                    if let Some((id, _)) = self.tables.get(reference) {
                        batches.push(Batch::Dropped(*id));
                        break;
                    }
                }
                Entry::Commit(txns) => {
                    let mut schemas: BTreeMap<TableId, Schema> = BTreeMap::new();
                    let txns: Vec<Vec<Change>> = txns
                        .iter()
                        .map(|txn| {
                            txn.iter()
                                .filter_map(|write| {
                                    let (id, _) = self.tables.get(&write.table)?;
                                    let schema = schemas.entry(*id).or_insert_with(|| {
                                        let table = state.table(&write.table).expect("logged");
                                        state.schema_at(table, *offset)
                                    });
                                    let live = schema.live();
                                    let project = |row: &Row| {
                                        schema.project(row, &live).expect("live columns")
                                    };
                                    let kind = match &write.kind {
                                        ChangeKind::Upsert(row) => ChangeKind::Upsert(project(row)),
                                        ChangeKind::Insert(row) => ChangeKind::Insert(project(row)),
                                        ChangeKind::Retract(row) => {
                                            ChangeKind::Retract(project(row))
                                        }
                                        ChangeKind::Delete(key) => ChangeKind::Delete(key.clone()),
                                    };
                                    Some(Change { table: *id, kind })
                                })
                                .collect()
                        })
                        .collect();
                    if txns.iter().any(|txn| !txn.is_empty()) {
                        batches.push(Batch::Commit {
                            offset: *offset,
                            txns,
                            schemas: schemas.into_iter().map(|(t, s)| (t, s.live())).collect(),
                        });
                    }
                }
                Entry::AddColumn(..) | Entry::DropColumn(..) => {}
            }
        }
        (batches, frontier, commits)
    }
}

#[async_trait]
impl SourceReader for MockReader {
    async fn upstream_frontier(&self) -> Result<Offset, ConnectorError> {
        self.read()?;
        Ok(self.upstream.frontier())
    }

    async fn revalidate(&self) -> Result<(), ConnectorError> {
        self.read()?;
        let state = self.upstream.lock();
        let current = state.frontier();
        for (reference, (id, _)) in &self.tables {
            let dropped = state
                .table(reference)
                .map_or(true, |table| state.schema_at(table, current).dropped);
            if dropped {
                return Err(self.dropped(*id));
            }
        }
        Ok(())
    }

    async fn snapshot(
        &self,
        tables: &[SnapshotTable],
        out: &mut dyn SnapshotWriter,
    ) -> Result<(), ConnectorError> {
        self.read()?;
        let mut pending = Vec::new();
        for request in tables {
            let frontier = request.frontier;
            let (reference, columns) = self.table(request.table)?;
            let snapshot = {
                let state = self.upstream.lock();
                let table = state.table(reference).map_err(ConnectorError::definite)?;
                state.rows_at(table, frontier)
            };
            let Some((live, rows)) = snapshot else {
                return Err(self.dropped(request.table));
            };
            let reported = match self.fault {
                Some(Fault::WrongSnapshotFrontier) => Offset(frontier.0 + 1),
                _ => frontier,
            };
            out.start(request.table, reported).await?;
            if live != *columns && self.fault != Some(Fault::UndeclaredSchema) {
                out.schema(request.table, live).await?;
            }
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

    async fn stream(
        &self,
        from: Offset,
        out: &mut dyn ChangeWriter,
    ) -> Result<StreamEnd, ConnectorError> {
        let mut skip_first = self.fault == Some(Fault::ResumeGap) && self.resuming(from);
        let mut declared: BTreeMap<TableId, Vec<Column>> = self.tables.values().cloned().collect();
        let mut cursor = from;
        let mut sent = 0;
        let mut first_offset = None;
        loop {
            self.read()?;
            let (batches, frontier, mut commits) = self.read_from(cursor);
            for batch in batches {
                let (offset, mut txns, schemas) = match batch {
                    Batch::Dropped(table) => return Err(self.dropped(table)),
                    Batch::Commit {
                        offset,
                        txns,
                        schemas,
                    } => (offset, txns, schemas),
                };
                if skip_first {
                    skip_first = false;
                    continue;
                }
                if self.fault != Some(Fault::UndeclaredSchema) {
                    for (table, columns) in schemas {
                        if declared.get(&table) != Some(&columns) {
                            out.schema(table, columns.clone()).await?;
                            declared.insert(table, columns);
                        }
                    }
                }
                if self.fault == Some(Fault::TieOrder) {
                    txns.reverse();
                }
                let mut changes: Vec<Change> = txns.into_iter().flatten().collect();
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
            if self.fault == Some(Fault::CloseWhenCaughtUp) {
                return Ok(StreamEnd::UpstreamClosed);
            }
            cursor = frontier;
            if commits.changed().await.is_err() {
                // The upstream is gone, so no entry can arrive.
                std::future::pending::<()>().await;
            }
        }
    }
}
