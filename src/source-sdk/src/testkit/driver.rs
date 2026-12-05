// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The reference driver: what Materialize's adapter does with a connector, minus timely and
//! persist.
//!
//! A [`Driver`] holds tables, each pinned to the snapshot frontier it was created at, and the state
//! Materialize would have made durable for them: a committed frontier per table and the table's
//! changes below it. [`Driver::run`] opens a reader, snapshots every table that has committed
//! nothing, streams from the smallest resume frontier, checks every writer call with
//! [`validate`], and commits a table's changes as its frontier advances. When the
//! reader goes away, everything uncommitted is dropped, so the next `run` resumes exactly as
//! Materialize does after a restart.
//!
//! Contents follow Materialize: the latest row per key for `Upsert` tables, and for `Differential`
//! tables a multiset whose counts must never go negative. Values are not converted, so the driver
//! reports no row errors.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::Poll;
use std::time::Duration;

use async_trait::async_trait;

use crate::catalog::{ChangeShape, Column};
use crate::config::Config;
use crate::connector::{OpenRequest, ReaderTable, SourceConnector};
use crate::context::ConnectorContext;
use crate::error::{ConnectorError, ErrorKind};
use crate::offset::Offset;
use crate::order::OrderedValues;
use crate::reader::{
    Change, ChangeKind, ChangeWriter, SnapshotTable, SnapshotWriter, SourceReader, StreamEnd,
    TableId,
};
use crate::session::{self, Verdict};
use crate::spec::OptionScope;
use crate::testkit::PermissiveContext;
use crate::testkit::faults::FaultPlan;
use crate::testkit::options::with_defaults;
use crate::types::Row;
use crate::validate::{self, ChangeChecker, Projection, Rule, SnapshotChecker, Violation};

/// How a [`Driver`] runs.
#[derive(Debug)]
pub struct DriverOptions {
    /// How long one [`Driver::run`] may take before it fails with [`RunError::Timeout`].
    pub timeout: Duration,
    /// How many transient errors one run retries before it fails with
    /// [`RunError::RetriesExhausted`].
    pub max_retries: usize,
    /// Wraps the readers the driver opens to inject transient errors.
    pub transient_faults: Option<FaultPlan>,
    /// How often the driver calls [`SourceReader::revalidate`] while a reader runs, besides once
    /// before streaming.
    pub revalidate_interval: Duration,
}

impl Default for DriverOptions {
    fn default() -> Self {
        DriverOptions {
            timeout: Duration::from_secs(30),
            max_retries: 10,
            transient_faults: None,
            revalidate_interval: Duration::from_secs(1),
        }
    }
}

/// When a [`Driver::run`] stops and drops its reader.
///
/// A stopping run blocks the reader's next writer call, the way backpressure would, so a
/// connector needs no end bound of its own for bounded runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Until {
    /// Once the source frontier reaches this frontier.
    Frontier(Offset),
    /// Once the source frontier reaches the upstream frontier, as the run's first reader reports
    /// it when opened.
    UpstreamFrontier,
    /// Once the run has accepted this many writer calls.
    WriterCalls(u64),
}

/// The result of a successful [`Driver::run`].
#[derive(Debug)]
pub struct RunReport {
    /// The source frontier when the run stopped.
    pub frontier: Offset,
    /// The frontier the run waited for, once known.
    pub target: Option<Offset>,
    /// Readers the run opened or tried to open.
    pub sessions: usize,
    /// Transient errors the run retried.
    pub transient_errors: Vec<ConnectorError>,
    /// Whether `stream` returned [`StreamEnd::UpstreamClosed`], which closes the source.
    pub closed: bool,
}

/// Why a [`Driver::run`] failed.
#[derive(Debug)]
pub enum RunError {
    /// The connector broke the contract. Materialize would stall the source.
    ContractViolation(Violation),
    /// The connector reported a definite error, which the driver recorded on the affected tables.
    Definite(ConnectorError),
    /// The connector reported an internal error. Materialize would stall the source.
    Internal(ConnectorError),
    /// The run did not reach its target in time.
    Timeout {
        frontier: Offset,
        target: Option<Offset>,
        /// What the run was still waiting for.
        waiting: String,
    },
    /// More transient errors than [`DriverOptions::max_retries`].
    RetriesExhausted(Vec<ConnectorError>),
}

impl std::error::Error for RunError {}

impl fmt::Display for RunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RunError::ContractViolation(violation) => write!(f, "{violation}"),
            RunError::Definite(error) => write!(f, "definite error: {error:#}"),
            RunError::Internal(error) => write!(f, "internal error: {error:#}"),
            RunError::Timeout {
                frontier,
                target,
                waiting,
            } => {
                write!(f, "timed out at frontier {frontier}")?;
                if let Some(target) = target {
                    write!(f, " before reaching frontier {target}")?;
                }
                write!(f, ", waiting for {waiting}")
            }
            RunError::RetriesExhausted(errors) => write!(
                f,
                "gave up after {} transient errors, the last: {}",
                errors.len(),
                errors.last().map_or(String::new(), |e| format!("{e:#}"))
            ),
        }
    }
}

/// One accepted writer call or reader lifecycle step, in the order the driver saw them.
#[derive(Clone, Debug)]
pub enum Event {
    /// A reader opened, streaming from `from` and snapshotting `snapshot`.
    Open {
        from: Offset,
        snapshot: Vec<SnapshotTable>,
    },
    Start(TableId, Offset),
    SnapshotSchema(TableId, Vec<Column>),
    /// A `rows` call, with the number of rows.
    Rows(TableId, usize),
    Finish(TableId),
    Schema(TableId, Vec<Column>),
    /// A `changes` call, with the number of changes.
    Changes(Offset, usize),
    Progress(Offset),
    /// The driver recorded a definite error for a table, for example a dropped ingested column.
    TableError(TableId, ConnectorError),
    /// The reader failed and was dropped.
    Error(ConnectorError),
}

/// Drives one connector over a set of tables, as one source.
///
/// Readers receive a [`PermissiveContext`]. Every other reader receives its tables in reverse
/// order, because a reader must not rely on the order of [`OpenRequest::tables`].
pub struct Driver<'a> {
    connector: &'a dyn SourceConnector,
    context: Arc<dyn ConnectorContext>,
    connection: Config,
    source: Config,
    options: DriverOptions,
    core: Arc<Mutex<Core>>,
    /// Calls to [`SourceConnector::open`] so far.
    opened: usize,
}

impl<'a> Driver<'a> {
    /// A driver that opens readers with `connection` and `source`, after applying the defaults of
    /// the connector's option specs to them.
    pub fn new(
        connector: &'a dyn SourceConnector,
        connection: Config,
        source: Config,
        options: DriverOptions,
    ) -> Self {
        let core = Core {
            tables: BTreeMap::new(),
            frontiers: vec![],
            trace: vec![],
            served: BTreeMap::new(),
            stream_frontier: Offset(0),
            calls: 0,
            stop: Stop::Never,
            stopping: false,
            violation: None,
        };
        let info = connector.info();
        Driver {
            connector,
            context: Arc::new(PermissiveContext),
            connection: with_defaults(info.options(OptionScope::Connection), connection),
            source: with_defaults(info.options(OptionScope::Source), source),
            options,
            core: Arc::new(Mutex::new(core)),
            opened: 0,
        }
    }

    /// Adds a table created when the upstream frontier was `snapshot_frontier`. The next reader
    /// snapshots it at that frontier.
    pub fn add_table(
        &mut self,
        table: ReaderTable,
        snapshot_frontier: Offset,
    ) -> Result<(), Violation> {
        let mut core = lock(&self.core);
        let mut all: Vec<_> = core.tables.values().map(|t| t.table.clone()).collect();
        all.push(table.clone());
        validate::reader_tables(&all)?;
        core.tables
            .insert(table.id, TableState::new(table, snapshot_frontier));
        core.note_frontier();
        Ok(())
    }

    /// Opens readers until `until`, retrying transient errors, then drops the reader.
    pub async fn run(&mut self, until: Until) -> Result<RunReport, RunError> {
        let mut until = until;
        let mut report = RunReport {
            frontier: Offset(0),
            target: None,
            sessions: 0,
            transient_errors: vec![],
            closed: false,
        };
        lock(&self.core).calls = 0;
        let timeout = self.options.timeout;
        let result =
            tokio::time::timeout(timeout, self.run_sessions(&mut until, &mut report)).await;
        let mut core = lock(&self.core);
        let waiting = core.waiting(&report.transient_errors);
        core.end_session();
        report.frontier = core.frontier();
        report.target = match until {
            Until::Frontier(target) => Some(target),
            Until::UpstreamFrontier | Until::WriterCalls(_) => None,
        };
        match result {
            Ok(Ok(())) => Ok(report),
            Ok(Err(error)) => Err(error),
            Err(_elapsed) => Err(RunError::Timeout {
                frontier: report.frontier,
                target: report.target,
                waiting,
            }),
        }
    }

    /// The source frontier: the smallest committed frontier of the tables without a definite
    /// error. Every table's contents below it are final.
    pub fn frontier(&self) -> Offset {
        lock(&self.core).frontier()
    }

    /// `table`'s committed frontier. Offset 0 means its snapshot has not committed.
    pub fn table_frontier(&self, table: TableId) -> Offset {
        lock(&self.core).table(table).frontier
    }

    /// Every distinct source frontier so far, in order.
    pub fn frontiers(&self) -> Vec<Offset> {
        lock(&self.core).frontiers.clone()
    }

    /// `table`'s contents at its committed frontier, sorted.
    pub fn contents(&self, table: TableId) -> Vec<Row> {
        lock(&self.core).table(table).contents.rows()
    }

    /// `table`'s contents at `frontier`, sorted, or `None` if the table has not committed that far.
    pub fn contents_at(&self, table: TableId, frontier: Offset) -> Option<Vec<Row>> {
        self.state_at(table, frontier).map(|c| c.rows())
    }

    /// The definite error recorded for `table`, if any.
    pub fn error(&self, table: TableId) -> Option<ConnectorError> {
        lock(&self.core).table(table).error.clone()
    }

    /// Every accepted writer call and reader lifecycle step so far.
    pub fn trace(&self) -> Vec<Event> {
        lock(&self.core).trace.clone()
    }

    /// `table`'s committed changes, as their net effect per offset. The snapshot is at offset 0.
    pub fn log(&self, table: TableId) -> BTreeMap<Offset, Effect> {
        lock(&self.core).table(table).log.clone()
    }

    pub(crate) fn state_at(&self, table: TableId, frontier: Offset) -> Option<Contents> {
        let core = lock(&self.core);
        let table = core.table(table);
        if frontier > table.frontier {
            return None;
        }
        let mut contents = Contents::new(&table.shape);
        for effect in table.log.range(..frontier).map(|(_, e)| e) {
            // Negative counts failed the commit that logged them, so none are logged.
            let _ = contents.apply(effect);
        }
        Some(contents)
    }

    fn reached(&self, until: Until) -> bool {
        let core = lock(&self.core);
        match until {
            Until::Frontier(target) => core.frontier() >= target,
            Until::WriterCalls(calls) => core.calls >= calls,
            Until::UpstreamFrontier => false,
        }
    }

    async fn run_sessions(
        &mut self,
        until: &mut Until,
        report: &mut RunReport,
    ) -> Result<(), RunError> {
        loop {
            if self.reached(*until) {
                return Ok(());
            }
            report.sessions += 1;
            let end = self.session(until).await;
            let mut core = lock(&self.core);
            core.end_session();
            match end {
                SessionEnd::Stopped | SessionEnd::NoTables => return Ok(()),
                SessionEnd::Closed => {
                    report.closed = true;
                    return Ok(());
                }
                SessionEnd::Violation(violation) => {
                    core.trace.push(Event::Error(violation.clone().into()));
                    return Err(RunError::ContractViolation(violation));
                }
                SessionEnd::Error(error) => {
                    core.trace.push(Event::Error(error.clone()));
                    let served = core.served.iter().map(|(table, start)| (*table, *start));
                    match session::classify(error, core.stream_frontier, served) {
                        Verdict::Seal { tables, error } => {
                            for table in tables {
                                let table = core.tables.get_mut(&table).expect("served table");
                                table.error.get_or_insert_with(|| error.clone());
                            }
                            return Err(RunError::Definite(error));
                        }
                        Verdict::Bug(error) => return Err(RunError::Internal(error)),
                        Verdict::Retry(error) => report.transient_errors.push(error),
                    }
                    if report.transient_errors.len() > self.options.max_retries {
                        return Err(RunError::RetriesExhausted(report.transient_errors.clone()));
                    }
                }
            }
        }
    }

    /// Opens one reader and drives it until it stops or fails.
    async fn session(&mut self, until: &mut Until) -> SessionEnd {
        let (request, requested, from) = {
            let mut core = lock(&self.core);
            let live: Vec<&TableState> =
                core.tables.values().filter(|t| t.error.is_none()).collect();
            if live.is_empty() {
                return SessionEnd::NoTables;
            }
            let requested: Vec<SnapshotTable> = live
                .iter()
                .filter(|t| t.frontier == Offset(0))
                .map(|t| SnapshotTable {
                    table: t.table.id,
                    frontier: t.snapshot_frontier,
                })
                .collect();
            let served: BTreeMap<TableId, Offset> = live
                .iter()
                .map(|t| (t.table.id, t.resume_frontier()))
                .collect();
            let from = served.values().copied().min().expect("live is not empty");
            let mut tables: Vec<ReaderTable> = live.iter().map(|t| t.table.clone()).collect();
            if self.opened % 2 == 1 {
                tables.reverse();
            }
            self.opened += 1;
            let request = OpenRequest {
                context: Arc::clone(&self.context),
                connection: self.connection.clone(),
                source: self.source.clone(),
                tables,
            };
            core.served = served;
            core.stream_frontier = from;
            (request, requested, from)
        };

        let reader = match self.connector.open(request.clone()).await {
            Ok(reader) => reader,
            Err(error) => return failed(&self.core, error),
        };
        let reader = match &mut self.options.transient_faults {
            Some(plan) => plan.wrap(reader),
            None => reader,
        };
        if let Err(error) = reader.revalidate().await {
            return failed(&self.core, error);
        }
        if *until == Until::UpstreamFrontier {
            match reader.upstream_frontier().await {
                Ok(frontier) => *until = Until::Frontier(frontier),
                Err(error) => return failed(&self.core, error),
            }
        }

        {
            let mut core = lock(&self.core);
            core.begin_session(&requested, from, *until);
            if core.stopping {
                return SessionEnd::Stopped;
            }
        }
        let mut snapshot_sink = SnapshotSink {
            core: Arc::clone(&self.core),
            checker: SnapshotChecker::new(&request.tables, &requested),
            schemas: Schemas::new(&request.tables),
        };
        let mut change_sink = ChangeSink {
            core: Arc::clone(&self.core),
            checker: ChangeChecker::new(&request.tables, from),
            schemas: Schemas::new(&request.tables),
        };
        let reader: &dyn SourceReader = &*reader;
        let snapshot = async {
            if requested.is_empty() {
                return Ok(());
            }
            reader.snapshot(&requested, &mut snapshot_sink).await?;
            snapshot_sink.returned()
        };
        let stream = reader.stream(from, &mut change_sink);
        let interval = self.options.revalidate_interval;
        drive(&self.core, reader, interval, snapshot, stream).await
    }
}

enum SessionEnd {
    Stopped,
    Closed,
    NoTables,
    Violation(Violation),
    Error(ConnectorError),
}

/// Polls `snapshot` and `stream` concurrently, calls `committed` as the frontier advances and
/// `revalidate` every `interval`, until the session stops, closes or fails.
async fn drive<'r>(
    core: &Mutex<Core>,
    reader: &'r dyn SourceReader,
    interval: Duration,
    snapshot: impl Future<Output = Result<(), ConnectorError>>,
    stream: impl Future<Output = Result<StreamEnd, ConnectorError>>,
) -> SessionEnd {
    type Call<'r> = Pin<Box<dyn Future<Output = Result<(), ConnectorError>> + Send + 'r>>;
    let mut snapshot = pin!(snapshot);
    let mut stream = pin!(stream);
    let mut snapshot_done = false;
    let mut stream_done = false;
    let mut committed: Option<Call<'r>> = None;
    let mut acknowledged = Offset(0);
    let mut timer = pin!(tokio::time::sleep(interval));
    let mut revalidating: Option<Call<'r>> = None;
    poll_fn(|cx| {
        if !snapshot_done && let Poll::Ready(result) = snapshot.as_mut().poll(cx) {
            snapshot_done = true;
            if let Err(error) = result {
                return Poll::Ready(failed(core, error));
            }
        }
        if !stream_done && let Poll::Ready(result) = stream.as_mut().poll(cx) {
            stream_done = true;
            match result {
                Ok(StreamEnd::UpstreamClosed) => {}
                Err(error) => return Poll::Ready(failed(core, error)),
            }
        }
        if let Some(future) = revalidating.as_mut()
            && let Poll::Ready(result) = future.as_mut().poll(cx)
        {
            revalidating = None;
            if let Err(error) = result {
                return Poll::Ready(failed(core, error));
            }
        }
        if revalidating.is_none() && timer.as_mut().poll(cx).is_ready() {
            timer.as_mut().reset(tokio::time::Instant::now() + interval);
            // Registers the waker for the next tick.
            let _ = timer.as_mut().poll(cx);
            let mut future = reader.revalidate();
            match future.as_mut().poll(cx) {
                Poll::Ready(Err(error)) => return Poll::Ready(failed(core, error)),
                Poll::Ready(Ok(())) => {}
                Poll::Pending => revalidating = Some(future),
            }
        }
        if let Some(future) = committed.as_mut()
            && let Poll::Ready(result) = future.as_mut().poll(cx)
        {
            committed = None;
            if let Err(error) = result
                && ends_session(&error)
            {
                return Poll::Ready(failed(core, error));
            }
        }
        let (violation, stopping, frontier) = {
            let core = lock(core);
            (core.violation.clone(), core.stopping, core.frontier())
        };
        if let Some(violation) = violation {
            return Poll::Ready(SessionEnd::Violation(violation));
        }
        if committed.is_none() && frontier > acknowledged {
            acknowledged = frontier;
            let mut future = reader.committed(frontier);
            match future.as_mut().poll(cx) {
                Poll::Ready(Err(error)) if ends_session(&error) => {
                    return Poll::Ready(failed(core, error));
                }
                Poll::Ready(_) => {}
                Poll::Pending => committed = Some(future),
            }
        }
        // A stream that closes right after the progress that stopped the run still closes the
        // source, so the closure takes precedence.
        if stream_done && snapshot_done {
            let ended = lock(core).end_stream();
            return Poll::Ready(match ended {
                Ok(()) => SessionEnd::Closed,
                Err(violation) => SessionEnd::Violation(violation),
            });
        }
        if stopping {
            return Poll::Ready(SessionEnd::Stopped);
        }
        Poll::Pending
    })
    .await
}

/// Whether an error from [`SourceReader::committed`] ends the session. Materialize only logs any
/// other and acknowledges again at a later frontier.
fn ends_session(error: &ConnectorError) -> bool {
    error.kind() == ErrorKind::Internal
}

/// Classifies an error that ended a reader future. A violation a writer raised takes precedence
/// over whatever the connector returned.
fn failed(core: &Mutex<Core>, error: ConnectorError) -> SessionEnd {
    let violation = lock(core).violation.clone();
    if let Some(violation) = violation {
        return SessionEnd::Violation(violation);
    }
    SessionEnd::Error(error)
}

fn lock(core: &Mutex<Core>) -> MutexGuard<'_, Core> {
    core.lock().expect("driver lock poisoned")
}

/// Blocks a writer call forever once the session is stopping, the way backpressure would, so the
/// driver drops the reader at the frontier it stopped at.
async fn hold_if_stopping(core: &Mutex<Core>) {
    let stopping = lock(core).stopping;
    if stopping {
        std::future::pending::<()>().await;
    }
}

#[derive(Clone, Copy, Debug)]
enum Stop {
    Never,
    Frontier(Offset),
    Calls(u64),
}

/// Driver state shared with the writers of the current reader.
struct Core {
    tables: BTreeMap<TableId, TableState>,
    frontiers: Vec<Offset>,
    trace: Vec<Event>,
    /// The tables of the current reader, each with the offset its changes start at.
    served: BTreeMap<TableId, Offset>,
    /// The current reader's [`ChangeChecker::frontier`]. Until its stream runs, that is the
    /// offset the stream starts from.
    stream_frontier: Offset,
    /// Writer calls accepted in the current run.
    calls: u64,
    stop: Stop,
    stopping: bool,
    violation: Option<Violation>,
}

impl Core {
    fn table(&self, table: TableId) -> &TableState {
        self.tables
            .get(&table)
            .unwrap_or_else(|| panic!("{table:?} was never added to the driver"))
    }

    fn frontier(&self) -> Offset {
        self.tables
            .values()
            .filter(|t| t.error.is_none())
            .map(|t| t.frontier)
            .min()
            .unwrap_or_else(|| self.frontiers.last().copied().unwrap_or(Offset(0)))
    }

    fn note_frontier(&mut self) {
        let frontier = self.frontier();
        if self.frontiers.last() != Some(&frontier) {
            self.frontiers.push(frontier);
        }
    }

    fn begin_session(&mut self, requested: &[SnapshotTable], from: Offset, until: Until) {
        for request in requested {
            if let Some(table) = self.tables.get_mut(&request.table) {
                table.snapshot = Some(SnapshotProgress::default());
            }
        }
        self.trace.push(Event::Open {
            from,
            snapshot: requested.to_vec(),
        });
        self.stop = match until {
            Until::Frontier(frontier) => Stop::Frontier(frontier),
            Until::WriterCalls(calls) => Stop::Calls(calls),
            Until::UpstreamFrontier => Stop::Never,
        };
        self.stopping = false;
        self.violation = None;
        self.check_stop();
    }

    /// What the current reader has yet to do, for a run that timed out after retrying `retried`.
    fn waiting(&self, retried: &[ConnectorError]) -> String {
        let unfinished: Vec<_> = self
            .tables
            .values()
            .filter(|t| t.error.is_none() && t.snapshot.as_ref().is_some_and(|s| !s.finished))
            .map(|t| t.table.desc.reference.to_string())
            .collect();
        let mut waiting = if matches!(self.stop, Stop::Never) {
            // `begin_session` has not run for the current reader.
            "a reader to open: `open`, `revalidate` or `upstream_frontier` has not returned"
                .to_string()
        } else if unfinished.is_empty() {
            format!("`stream` to report progress past {}", self.stream_frontier)
        } else {
            format!("`snapshot` to finish {}", unfinished.join(", "))
        };
        if let Some(last) = retried.last() {
            waiting.push_str(&format!(
                ", after {} transient errors, the last: {last:#}",
                retried.len()
            ));
        }
        waiting
    }

    /// Drops everything the last reader did not commit.
    fn end_session(&mut self) {
        for table in self.tables.values_mut() {
            table.pending.clear();
            table.snapshot = None;
        }
        self.stop = Stop::Never;
        self.stopping = false;
        self.violation = None;
    }

    fn check_stop(&mut self) {
        self.stopping |= match self.stop {
            Stop::Never => false,
            Stop::Frontier(frontier) => self.frontier() >= frontier,
            Stop::Calls(calls) => self.calls >= calls,
        };
    }

    /// Records a writer call that its checker judged. Every call after a violation fails with it,
    /// in case the connector swallowed it.
    fn accept(
        &mut self,
        checked: Result<(), Violation>,
        event: Event,
    ) -> Result<(), ConnectorError> {
        if let Some(violation) = &self.violation {
            return Err(violation.clone().into());
        }
        if let Err(violation) = checked {
            self.violation.get_or_insert_with(|| violation.clone());
            return Err(violation.into());
        }
        self.trace.push(event);
        self.calls += 1;
        Ok(())
    }

    /// Commits whatever the last writer call completed, then checks the stop condition.
    fn settle(&mut self) -> Result<(), ConnectorError> {
        if let Err(violation) = self.advance() {
            self.violation.get_or_insert_with(|| violation.clone());
            return Err(violation.into());
        }
        self.check_stop();
        Ok(())
    }

    /// Commits the changes of the last offset, which the end of the stream completes.
    fn end_stream(&mut self) -> Result<(), Violation> {
        let last = self.stream_frontier;
        if self.tables.values().any(|t| t.pending.contains_key(&last)) {
            self.stream_frontier = last.next();
        }
        self.advance()
    }

    fn advance(&mut self) -> Result<(), Violation> {
        let stream = self.stream_frontier;
        for table in self.tables.values_mut() {
            if table.error.is_some() {
                continue;
            }
            let target = match &table.snapshot {
                None => stream,
                Some(snapshot) => {
                    if snapshot.started.is_none() || !snapshot.finished {
                        continue;
                    }
                    // Frontier 0 means "needs snapshot", so a committed snapshot moves past it.
                    stream.max(table.snapshot_frontier).max(Offset(1))
                }
            };
            if target > table.frontier || table.snapshot.is_some() {
                table.commit(target)?;
            }
        }
        self.note_frontier();
        Ok(())
    }
}

/// One table: its committed state, plus what the current reader has sent but not committed.
struct TableState {
    table: ReaderTable,
    /// `table.desc.shape` over the ingested columns, the columns of the table's contents.
    shape: ChangeShape,
    snapshot_frontier: Offset,
    frontier: Offset,
    log: BTreeMap<Offset, Effect>,
    contents: Contents,
    error: Option<ConnectorError>,
    /// Set while the current reader snapshots the table.
    snapshot: Option<SnapshotProgress>,
    pending: BTreeMap<Offset, Vec<ChangeKind>>,
}

#[derive(Default)]
struct SnapshotProgress {
    started: Option<Offset>,
    rows: Vec<ChangeKind>,
    finished: bool,
}

impl TableState {
    fn new(table: ReaderTable, snapshot_frontier: Offset) -> Self {
        let position = |index: &usize| {
            let name = &table.desc.columns[*index].name;
            table
                .ingested
                .iter()
                .position(|n| n == name)
                .expect("validate::reader_tables checks that key columns are ingested")
        };
        let shape = match &table.desc.shape {
            ChangeShape::Upsert { key } => ChangeShape::Upsert {
                key: key.iter().map(position).collect(),
            },
            ChangeShape::Differential { key } => ChangeShape::Differential {
                key: key.as_ref().map(|key| key.iter().map(position).collect()),
            },
        };
        TableState {
            contents: Contents::new(&shape),
            shape,
            table,
            snapshot_frontier,
            frontier: Offset(0),
            log: BTreeMap::new(),
            error: None,
            snapshot: None,
            pending: BTreeMap::new(),
        }
    }

    /// Where a new reader picks the table up: its snapshot frontier if it needs a snapshot, else
    /// its committed frontier. Changes below it are dropped.
    fn resume_frontier(&self) -> Offset {
        if self.frontier == Offset(0) {
            self.snapshot_frontier
        } else {
            self.frontier
        }
    }

    fn commit(&mut self, target: Offset) -> Result<(), Violation> {
        let rest = self.pending.split_off(&target);
        let ready = std::mem::replace(&mut self.pending, rest);
        let mut batches = BTreeMap::new();
        if let Some(snapshot) = self.snapshot.take() {
            if let ChangeShape::Upsert { key } = &self.shape {
                let mut keys = BTreeSet::new();
                for row in &snapshot.rows {
                    let ChangeKind::Upsert(row) = row else {
                        unreachable!("snapshot rows of an Upsert table are upserts");
                    };
                    let values = OrderedValues(key.iter().map(|&i| row.0[i].clone()).collect());
                    if let Some(duplicate) = keys.replace(values) {
                        return Err(Violation::new(
                            Rule::DuplicateKey,
                            Some((self.table.id, &self.table.desc.reference)),
                            None,
                            format!("key {:?} appears twice in the snapshot", duplicate.0),
                        ));
                    }
                }
            }
            batches.insert(Offset(0), snapshot.rows);
        }
        batches.extend(ready);
        for (offset, changes) in batches {
            let effect = Effect::of(&self.shape, changes);
            if let Err(row) = self.contents.apply(&effect) {
                return Err(Violation::new(
                    Rule::NegativeCount,
                    Some((self.table.id, &self.table.desc.reference)),
                    Some(offset),
                    format!("row {:?} has a negative count", row.0),
                ));
            }
            if !effect.is_empty() {
                self.log.insert(offset, effect);
            }
        }
        self.frontier = target;
        Ok(())
    }
}

/// The net effect of one offset's changes on a table, in its ingested columns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Effect {
    /// Per key, the row it ends with, or `None` if deleted. The last change per key wins.
    Upsert(BTreeMap<OrderedValues, Option<OrderedValues>>),
    /// Per row, the nonzero change in count.
    Differential(BTreeMap<OrderedValues, i64>),
}

impl Effect {
    pub(crate) fn of(shape: &ChangeShape, changes: Vec<ChangeKind>) -> Self {
        match shape {
            ChangeShape::Upsert { key } => {
                let mut rows = BTreeMap::new();
                for change in changes {
                    match change {
                        ChangeKind::Upsert(row) => {
                            let key =
                                OrderedValues(key.iter().map(|&i| row.0[i].clone()).collect());
                            rows.insert(key, Some(OrderedValues(row.0)));
                        }
                        ChangeKind::Delete(key) => {
                            rows.insert(OrderedValues(key.0), None);
                        }
                        ChangeKind::Insert(_) | ChangeKind::Retract(_) => {
                            unreachable!("checked by ChangeChecker")
                        }
                    }
                }
                Effect::Upsert(rows)
            }
            ChangeShape::Differential { .. } => {
                let mut counts = BTreeMap::new();
                for change in changes {
                    let (row, diff) = match change {
                        ChangeKind::Insert(row) => (row, 1),
                        ChangeKind::Retract(row) => (row, -1),
                        ChangeKind::Upsert(_) | ChangeKind::Delete(_) => {
                            unreachable!("checked by ChangeChecker")
                        }
                    };
                    *counts.entry(OrderedValues(row.0)).or_insert(0) += diff;
                }
                counts.retain(|_, count| *count != 0);
                Effect::Differential(counts)
            }
        }
    }

    fn is_empty(&self) -> bool {
        match self {
            Effect::Upsert(rows) => rows.is_empty(),
            Effect::Differential(counts) => counts.is_empty(),
        }
    }
}

/// A table's contents.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Contents {
    Upsert(BTreeMap<OrderedValues, OrderedValues>),
    Differential(BTreeMap<OrderedValues, i64>),
}

impl Contents {
    pub(crate) fn new(shape: &ChangeShape) -> Self {
        match shape {
            ChangeShape::Upsert { .. } => Contents::Upsert(BTreeMap::new()),
            ChangeShape::Differential { .. } => Contents::Differential(BTreeMap::new()),
        }
    }

    /// Applies `effect`, failing with a row whose count went negative.
    pub(crate) fn apply(&mut self, effect: &Effect) -> Result<(), OrderedValues> {
        match (self, effect) {
            (Contents::Upsert(rows), Effect::Upsert(changes)) => {
                for (key, row) in changes {
                    match row {
                        Some(row) => rows.insert(key.clone(), row.clone()),
                        None => rows.remove(key),
                    };
                }
                Ok(())
            }
            (Contents::Differential(counts), Effect::Differential(changes)) => {
                let mut negative = None;
                for (row, diff) in changes {
                    let count = counts.entry(row.clone()).or_insert(0);
                    *count += diff;
                    if *count < 0 && negative.is_none() {
                        negative = Some(row.clone());
                    }
                }
                counts.retain(|_, count| *count != 0);
                negative.map_or(Ok(()), Err)
            }
            _ => unreachable!("contents and effects of one table share its shape"),
        }
    }

    /// The rows, sorted, with `Differential` rows repeated by their count.
    pub(crate) fn sorted(&self) -> Vec<OrderedValues> {
        let mut rows: Vec<OrderedValues> = match self {
            Contents::Upsert(rows) => rows.values().cloned().collect(),
            Contents::Differential(counts) => counts
                .iter()
                .flat_map(|(row, &count)| {
                    let count = usize::try_from(count).unwrap_or(0);
                    std::iter::repeat_n(row.clone(), count)
                })
                .collect(),
        };
        rows.sort();
        rows
    }

    pub(crate) fn rows(&self) -> Vec<Row> {
        self.sorted().into_iter().map(|v| Row(v.0)).collect()
    }
}

/// Each table's declared schema, as one writer last saw it, mapped onto its ingested columns.
struct Schemas {
    ingested: BTreeMap<TableId, Vec<Column>>,
    projections: BTreeMap<TableId, Result<Projection, ConnectorError>>,
}

impl Schemas {
    fn new(tables: &[ReaderTable]) -> Self {
        let mut schemas = Schemas {
            ingested: BTreeMap::new(),
            projections: BTreeMap::new(),
        };
        for table in tables {
            let ingested = table
                .desc
                .columns
                .iter()
                .filter(|c| table.ingested.contains(&c.name))
                .cloned()
                .collect();
            schemas.ingested.insert(table.id, ingested);
            schemas.declare(table.id, &table.desc.columns);
        }
        schemas
    }

    fn declare(&mut self, table: TableId, columns: &[Column]) {
        let projection = Projection::new(table, &self.ingested[&table], columns);
        self.projections.insert(table, projection);
    }

    fn project(&self, table: TableId, change: ChangeKind) -> Result<ChangeKind, ConnectorError> {
        let projection = self.projections[&table].as_ref().map_err(Clone::clone)?;
        Ok(match change {
            ChangeKind::Upsert(row) => ChangeKind::Upsert(projection.apply(&row)),
            ChangeKind::Insert(row) => ChangeKind::Insert(projection.apply(&row)),
            ChangeKind::Retract(row) => ChangeKind::Retract(projection.apply(&row)),
            ChangeKind::Delete(key) => ChangeKind::Delete(key),
        })
    }
}

/// Records a definite error that the adapter, not the connector, raised for `table`.
fn table_error(core: &mut Core, table: TableId, error: ConnectorError) {
    let state = core.tables.get_mut(&table).expect("checked table");
    if state.error.is_none() {
        state.error = Some(error.clone());
        core.trace.push(Event::TableError(table, error));
    }
}

struct SnapshotSink {
    core: Arc<Mutex<Core>>,
    checker: SnapshotChecker,
    schemas: Schemas,
}

impl SnapshotSink {
    fn returned(&self) -> Result<(), ConnectorError> {
        let checked = self.checker.returned();
        let mut core = lock(&self.core);
        if let Err(violation) = checked {
            core.violation.get_or_insert_with(|| violation.clone());
            return Err(violation.into());
        }
        Ok(())
    }
}

#[async_trait]
impl SnapshotWriter for SnapshotSink {
    async fn start(&mut self, table: TableId, frontier: Offset) -> Result<(), ConnectorError> {
        hold_if_stopping(&self.core).await;
        let checked = self.checker.start(table, frontier);
        let mut core = lock(&self.core);
        core.accept(checked, Event::Start(table, frontier))?;
        if let Some(snapshot) = core
            .tables
            .get_mut(&table)
            .and_then(|t| t.snapshot.as_mut())
        {
            snapshot.started = Some(frontier);
        }
        core.settle()
    }

    async fn schema(&mut self, table: TableId, columns: Vec<Column>) -> Result<(), ConnectorError> {
        hold_if_stopping(&self.core).await;
        let checked = self.checker.schema(table, &columns);
        let mut core = lock(&self.core);
        if checked.is_ok() {
            self.schemas.declare(table, &columns);
        }
        core.accept(checked, Event::SnapshotSchema(table, columns))?;
        core.settle()
    }

    async fn rows(&mut self, table: TableId, rows: Vec<Row>) -> Result<(), ConnectorError> {
        hold_if_stopping(&self.core).await;
        let checked = self.checker.rows(table, &rows);
        let mut core = lock(&self.core);
        core.accept(checked, Event::Rows(table, rows.len()))?;
        if core.table(table).error.is_none() {
            let upsert = matches!(
                core.table(table).table.desc.shape,
                ChangeShape::Upsert { .. }
            );
            let mut projected = Vec::with_capacity(rows.len());
            for row in rows {
                let change = if upsert {
                    ChangeKind::Upsert(row)
                } else {
                    ChangeKind::Insert(row)
                };
                match self.schemas.project(table, change) {
                    Ok(change) => projected.push(change),
                    Err(error) => {
                        table_error(&mut core, table, error);
                        return core.settle();
                    }
                }
            }
            if let Some(snapshot) = core
                .tables
                .get_mut(&table)
                .and_then(|t| t.snapshot.as_mut())
            {
                snapshot.rows.extend(projected);
            }
        }
        core.settle()
    }

    async fn finish(&mut self, table: TableId) -> Result<(), ConnectorError> {
        hold_if_stopping(&self.core).await;
        let checked = self.checker.finish(table);
        let mut core = lock(&self.core);
        core.accept(checked, Event::Finish(table))?;
        if let Some(snapshot) = core
            .tables
            .get_mut(&table)
            .and_then(|t| t.snapshot.as_mut())
        {
            snapshot.finished = true;
        }
        core.settle()
    }
}

struct ChangeSink {
    core: Arc<Mutex<Core>>,
    checker: ChangeChecker,
    schemas: Schemas,
}

#[async_trait]
impl ChangeWriter for ChangeSink {
    async fn schema(&mut self, table: TableId, columns: Vec<Column>) -> Result<(), ConnectorError> {
        hold_if_stopping(&self.core).await;
        let checked = self.checker.schema(table, &columns);
        let mut core = lock(&self.core);
        if checked.is_ok() {
            self.schemas.declare(table, &columns);
        }
        core.accept(checked, Event::Schema(table, columns))?;
        core.settle()
    }

    async fn changes(
        &mut self,
        offset: Offset,
        changes: Vec<Change>,
    ) -> Result<(), ConnectorError> {
        hold_if_stopping(&self.core).await;
        let checked = self.checker.changes(offset, &changes);
        let mut core = lock(&self.core);
        core.accept(checked, Event::Changes(offset, changes.len()))?;
        for change in changes {
            if offset < core.served[&change.table] || core.table(change.table).error.is_some() {
                continue;
            }
            match self.schemas.project(change.table, change.kind) {
                Ok(kind) => {
                    let table = core.tables.get_mut(&change.table).expect("checked table");
                    table.pending.entry(offset).or_default().push(kind);
                }
                Err(error) => table_error(&mut core, change.table, error),
            }
        }
        core.stream_frontier = self.checker.frontier();
        core.settle()
    }

    async fn progress(&mut self, frontier: Offset) -> Result<(), ConnectorError> {
        hold_if_stopping(&self.core).await;
        let checked = self.checker.progress(frontier);
        let mut core = lock(&self.core);
        core.accept(checked, Event::Progress(frontier))?;
        core.stream_frontier = self.checker.frontier();
        core.settle()
    }
}
