// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The task that runs a connector's reader.
//!
//! The task makes every call into connector code, so a blocking or slow connector never stalls a
//! timely worker. Its writers check each call against the contract with
//! [`mz_source_sdk::validate`], convert values, and send the operator [`Event`]s through a channel
//! whose byte bound is the backpressure that writer calls await.
//!
//! A stream's changes are buffered until their offset is complete, then sent for every export as
//! one event, so the operator never sees a partial offset. That makes the sent frontier an exact
//! resume point for a new reader, and lets the writer keep only the last change to each `Upsert`
//! key within an offset, which the upsert operator could not order because the changes share a
//! time. One offset's buffered changes are bounded by `storage_source_sdk_max_offset_bytes`.

use std::collections::BTreeMap;
use std::collections::hash_map::Entry;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use mz_ore::collections::HashMap;
use mz_ore::now::NowFn;
use mz_repr::{Diff, Row};
use mz_source_sdk::catalog::Column;
use mz_source_sdk::config::Config;
use mz_source_sdk::types::Row as SdkRow;
use mz_source_sdk::validate::{self, ChangeChecker, SnapshotChecker};
use mz_source_sdk::{
    Change, ChangeKind, ChangeWriter, ConnectorContext, ConnectorError, ErrorKind, ErrorScope,
    Offset, OpenRequest, ReaderTable, SnapshotTable, SnapshotWriter, SourceConnector, SourceReader,
    StreamEnd, TableId,
};
use mz_storage_types::connections::sdk::catch_connector_panic;
use mz_storage_types::dyncfgs::STORAGE_SOURCE_SDK_MAX_OFFSET_BYTES;
use mz_storage_types::errors::{DataflowError, SourceError, SourceErrorDetails};
use mz_storage_types::sources::{MzOffset, SdkSourceExportDetails};
use timely::progress::Antichain;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch};

use super::SdkError;
use super::convert::Converter;
use crate::source::probe::Ticker;
use crate::source::types::{FuelSize, Probe, SourceMessage};

/// The bytes of data the reader may send ahead of the operator.
const MAX_IN_FLIGHT_BYTES: usize = 64 << 20;

/// The most upserts to one export at one offset that a stream writer searches by scanning. Past
/// this the writer indexes the export's upserts by key.
const MAX_SCANNED_UPSERTS: usize = 16;

/// An update to one export.
pub(super) type Update = (Result<SourceMessage, DataflowError>, MzOffset, Diff);

/// Updates to the exports, by output index.
pub(super) type Batches = Vec<(usize, Vec<Update>)>;

/// What the reader task tells the operator, in order.
#[derive(Debug)]
pub(super) enum Event {
    /// Updates, all at their export's snapshot time or all at one complete offset, then, if
    /// `frontier` is set, the news that every change below it has been sent. A stream offset's
    /// updates to every export arrive in one event, with the frontier that completes them.
    Data {
        batches: Batches,
        frontier: Option<MzOffset>,
    },
    /// The connector started serving data.
    Running,
    /// The snapshot of the export at `output` is complete.
    SnapshotDone { output: usize },
    /// A definite error ends the export at `output`, at `offset` or later.
    Seal {
        output: usize,
        offset: MzOffset,
        error: DataflowError,
    },
    /// The upstream will never produce another change, and every change has been sent.
    Ended,
    /// The reader stopped with an error that only a restart can clear.
    Failed(SdkError),
}

/// An event and the share of the byte bound it holds until the operator drops it.
pub(super) type Envelope = (Event, Option<OwnedSemaphorePermit>);

/// The sending side of the event channel, shared by every writer of the task.
pub(super) struct Events {
    tx: mpsc::UnboundedSender<Envelope>,
    in_flight: Arc<Semaphore>,
    running: AtomicBool,
    /// Whether each export, by output index, has ended.
    sealed: Box<[AtomicBool]>,
}

impl Events {
    /// The channel of a source with `outputs` exports.
    pub fn channel(outputs: usize) -> (Self, mpsc::UnboundedReceiver<Envelope>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let events = Events {
            tx,
            in_flight: Arc::new(Semaphore::new(MAX_IN_FLIGHT_BYTES)),
            running: AtomicBool::new(false),
            sealed: (0..outputs).map(|_| AtomicBool::new(false)).collect(),
        };
        (events, rx)
    }

    /// Waits while the operator is too far behind, then returns the share of the byte bound for
    /// updates with a [`FuelSize`] of `bytes`, or `None` for no updates.
    ///
    /// NOTE: The connector may drop a writer call that waits here. A writer must therefore
    /// reserve before it takes updates out of its own state, or a dropped call loses them.
    async fn reserve(&self, bytes: usize) -> Option<OwnedSemaphorePermit> {
        if bytes == 0 {
            return None;
        }
        let permits = u32::try_from(bytes.min(MAX_IN_FLIGHT_BYTES)).expect("bounded");
        // Under `tokio_unstable`, the async acquire opens tracing spans, which took about a
        // third of this function in the reader benchmark at one change per offset. Free
        // permits are never owed to a waiter, so trying first takes nothing the async acquire
        // would not.
        let permit = match Arc::clone(&self.in_flight).try_acquire_many_owned(permits) {
            Ok(permit) => permit,
            Err(_) => Arc::clone(&self.in_flight)
                .acquire_many_owned(permits)
                .await
                .expect("the semaphore is never closed"),
        };
        Some(permit)
    }

    /// Sends `batches`, which hold `permit`, and `frontier` as one event, so a stream offset is
    /// never split.
    fn data(
        &self,
        mut batches: Batches,
        permit: Option<OwnedSemaphorePermit>,
        frontier: Option<MzOffset>,
    ) {
        batches.retain(|(_, updates)| !updates.is_empty());
        if batches.is_empty() && frontier.is_none() {
            return;
        }
        // A closed channel means the operator is gone and the task is about to be aborted.
        let _ = self.tx.send((Event::Data { batches, frontier }, permit));
    }

    pub fn send(&self, event: Event) {
        let _ = self.tx.send((event, None));
    }

    /// Sends [`Event::Running`] the first time it is called.
    fn running(&self) {
        if !self.running.swap(true, Ordering::Relaxed) {
            self.send(Event::Running);
        }
    }

    /// Ends the export at `output` with `error` unless it has already ended.
    fn seal(&self, output: usize, offset: MzOffset, error: &ConnectorError) {
        if !self.sealed[output].swap(true, Ordering::Relaxed) {
            let message = match error.explanation() {
                Some(explanation) => format!("{}: {explanation}", error.message()),
                None => error.message().to_string(),
            };
            self.send(Event::Seal {
                output,
                offset,
                error: definite_error(message, error.hint()),
            });
        }
    }

    fn is_sealed(&self, output: usize) -> bool {
        self.sealed[output].load(Ordering::Relaxed)
    }
}

/// The error that ends an export for good.
fn definite_error(message: String, hint: Option<&str>) -> DataflowError {
    DataflowError::SourceError(Box::new(SourceError {
        error: SourceErrorDetails::Other(message.into()),
        hint: hint.map(Into::into),
    }))
}

/// A table the reader serves.
pub(super) struct TablePlan {
    /// The index of the table's export, which also names it to the connector as a [`TableId`].
    pub output: usize,
    pub details: SdkSourceExportDetails,
    /// Resolved from `details.options` before the reader starts.
    pub options: Config,
    /// Changes below this offset are already durable or covered by the table's snapshot.
    pub threshold: Offset,
    /// The frontier to snapshot the table at, while it needs a snapshot.
    pub snapshot: Option<Offset>,
    /// Converts rows in the discovered schema. Every writer takes a clone, because a schema the
    /// connector declares lasts only for that writer.
    converter: Converter,
}

impl TablePlan {
    /// Plans a table, or fails with the definite error that ends it when Materialize cannot
    /// convert its rows.
    pub fn new(
        output: usize,
        details: SdkSourceExportDetails,
        threshold: Offset,
        snapshot: Option<Offset>,
    ) -> Result<Self, DataflowError> {
        let converter = Converter::new(table_id(output), &details).map_err(|error| {
            let hint = error.hint();
            definite_error(
                error.to_string(),
                Some(hint.as_deref().unwrap_or("Recreate the table.")),
            )
        })?;
        Ok(TablePlan {
            output,
            details,
            options: Config::new(),
            threshold,
            snapshot,
            converter,
        })
    }

    fn id(&self) -> TableId {
        table_id(self.output)
    }
}

fn table_id(output: usize) -> TableId {
    TableId(u32::try_from(output).expect("fewer than 2^32 exports"))
}

/// The reader task: what it reads, where it reports, and the tables it still serves.
pub(super) struct Reader {
    pub connector: &'static dyn SourceConnector,
    pub context: Arc<dyn ConnectorContext>,
    pub connection: Config,
    pub source: Config,
    pub tables: Vec<TablePlan>,
    pub timestamp_interval: Duration,
    /// The most bytes of converted changes one offset may buffer.
    pub max_offset_bytes: usize,
    /// How often an open reader revalidates, after once before it reads.
    pub revalidate_interval: Duration,
    pub now: NowFn,
    pub probes: watch::Sender<Option<Probe<MzOffset>>>,
    /// The frontier every export has durably committed through.
    pub committed: watch::Receiver<Option<MzOffset>>,
    pub read_only: watch::Receiver<bool>,
    pub events: Events,
}

impl Reader {
    /// Runs the reader until the upstream ends or an error needs a restart, and reports the
    /// outcome as the last event.
    pub async fn run(mut self) {
        let event = match self.run_sessions().await {
            Ok(()) => Event::Ended,
            Err(error) => Event::Failed(error),
        };
        self.events.send(event);
    }

    /// Opens readers until the stream ends.
    ///
    /// A definite error seals the tables it applies to and opens a new reader for the rest, which
    /// resumes from the sent frontier. If a snapshot was in flight, its rows cannot be withdrawn,
    /// so the error restarts the dataflow instead.
    async fn run_sessions(&mut self) -> Result<(), SdkError> {
        // Every change below this frontier has been sent, once a reader has streamed.
        let mut frontier: Option<Offset> = None;
        loop {
            let events = &self.events;
            self.tables.retain(|table| !events.is_sealed(table.output));
            let Some(least_threshold) = self.tables.iter().map(|t| t.threshold).min() else {
                return Err(self.probe_upstream().await);
            };
            let from = frontier.map_or(least_threshold, |f| f.max(least_threshold));

            let outcome = self.session(from).await;
            frontier = Some(outcome.frontier);
            let error = match outcome.result {
                Ok(()) => return Ok(()),
                Err(error) => error,
            };
            match error.kind() {
                ErrorKind::Transient => return Err(SdkError::Transient(error)),
                ErrorKind::Internal => return Err(SdkError::Bug(error)),
                ErrorKind::Definite => {}
            }
            let sealed: Vec<usize> = match error.scope() {
                // NOTE: The error says the stream cannot go on from `outcome.frontier`. A table
                // with a later threshold has taken nothing from this reader, and the next reader
                // starts later, where the error need not hold: a start outside the upstream's
                // retention is such an error. An error that does hold there seals the table then.
                ErrorScope::Source => self
                    .tables
                    .iter()
                    .filter(|t| t.threshold <= outcome.frontier)
                    .map(|t| t.output)
                    .collect(),
                ErrorScope::Table(id) => match self.tables.iter().find(|t| t.id() == id) {
                    Some(table) => vec![table.output],
                    None => {
                        return Err(SdkError::Bug(ConnectorError::internal(format!(
                            "definite error for unknown {id:?}: {error}"
                        ))));
                    }
                },
            };
            let at = MzOffset::from(outcome.frontier.0);
            for output in sealed {
                self.events.seal(output, at, &error);
            }
            let interrupted = outcome
                .started_snapshots
                .iter()
                .any(|output| !self.events.is_sealed(*output));
            if interrupted {
                return Err(SdkError::Transient(ConnectorError::transient(format!(
                    "restarting a snapshot interrupted by a definite error: {error}"
                ))));
            }
        }
    }

    fn ticker(&self) -> Ticker<impl Fn() -> Duration + use<>> {
        let interval = self.timestamp_interval;
        Ticker::new(move || interval, self.now.clone())
    }

    /// Probes the upstream while the source has no tables, through a reader of none, until that
    /// fails.
    async fn probe_upstream(&self) -> SdkError {
        let connector = self.connector;
        let request = OpenRequest {
            context: Arc::clone(&self.context),
            connection: self.connection.clone(),
            source: self.source.clone(),
            tables: vec![],
        };
        let probe = async {
            let reader = catch_connector_panic(connector, connector.open(request)).await?;
            self.events.running();
            probe_reader(connector, &*reader, self.ticker(), &self.probes).await
        };
        let error = match probe.await {
            Ok(never) => match never {},
            Err(error) => error,
        };
        match error.kind() {
            ErrorKind::Internal => SdkError::Bug(error),
            // With no tables there is nothing a definite error could end.
            ErrorKind::Transient | ErrorKind::Definite => SdkError::Transient(error),
        }
    }

    /// Runs one reader over the remaining tables, from `open` until it ends or fails, streaming
    /// from `from`.
    async fn session(&mut self, from: Offset) -> Outcome {
        let connector = self.connector;
        let reader_tables: Vec<_> = self.tables.iter().map(reader_table).collect();
        let failed = |error: ConnectorError| Outcome {
            result: Err(error),
            frontier: from,
            started_snapshots: vec![],
        };
        if let Err(violation) = validate::reader_tables(&reader_tables) {
            // Materialize planned these tables, so the connector is not at fault.
            return failed(ConnectorError::transient(format!(
                "Materialize planned tables that break the source SDK contract: {violation}"
            )));
        }
        let request = OpenRequest {
            context: Arc::clone(&self.context),
            connection: self.connection.clone(),
            source: self.source.clone(),
            tables: reader_tables.clone(),
        };
        let reader = match catch_connector_panic(connector, connector.open(request)).await {
            Ok(reader) => reader,
            Err(error) => return failed(error),
        };
        // An upstream change made while no reader was open, such as a dropped table, must fail
        // this reader before it reads, or the stream could pass the change unnoticed.
        if let Err(error) = catch_connector_panic(connector, reader.revalidate()).await {
            return failed(error);
        }

        let requests: Vec<_> = self
            .tables
            .iter()
            .filter_map(|t| {
                t.snapshot.map(|frontier| SnapshotTable {
                    table: t.id(),
                    frontier,
                })
            })
            .collect();
        let checker = SnapshotChecker::new(&reader_tables, &requests);
        let mut snapshot_out = SnapshotOut::new(checker, &self.tables, &self.events);
        let mut change_out = ChangeOut::new(
            &reader_tables,
            from,
            &self.tables,
            &self.events,
            self.max_offset_bytes,
        );

        let result = {
            let snapshot = snapshot(connector, &*reader, &requests, &mut snapshot_out);
            let stream = stream(connector, &*reader, from, &mut change_out);
            // In one set, the loops are polled only when woken, not on every wakeup of the data
            // path.
            let mut loops: FuturesUnordered<BoxFuture<'_, Result<Infallible, ConnectorError>>> = [
                probe_reader(connector, &*reader, self.ticker(), &self.probes).boxed(),
                acknowledge(connector, &*reader, &mut self.committed, &self.read_only).boxed(),
                revalidate(connector, &*reader, self.revalidate_interval).boxed(),
            ]
            .into_iter()
            .collect();
            tokio::select! {
                result = futures::future::try_join(snapshot, stream) => result.map(|_| ()),
                Some(result) = loops.next() => result.map(|never| match never {}),
            }
        };

        let mut started_snapshots = vec![];
        for table in self.tables.iter_mut() {
            if snapshot_out.checker.finished(table.id()) {
                table.snapshot = None;
            } else if snapshot_out.checker.started_at(table.id()).is_some() {
                started_snapshots.push(table.output);
            }
        }
        Outcome {
            result,
            frontier: change_out.sent,
            started_snapshots,
        }
    }
}

fn reader_table(table: &TablePlan) -> ReaderTable {
    let desc = &table.details.table;
    let excluded = &table.details.exclude_columns;
    ReaderTable {
        id: table.id(),
        ingested: desc
            .columns
            .iter()
            .filter(|c| !excluded.contains(&c.name))
            .map(|c| c.name.clone())
            .collect(),
        desc: desc.clone(),
        options: table.options.clone(),
    }
}

fn send_probe(
    probes: &watch::Sender<Option<Probe<MzOffset>>>,
    probe_ts: mz_repr::Timestamp,
    frontier: Offset,
) {
    let _ = probes.send(Some(Probe {
        probe_ts,
        upstream_frontier: Antichain::from_elem(MzOffset::from(frontier.0)),
    }));
}

/// How one reader ended.
struct Outcome {
    /// `Ok` when the stream ended.
    result: Result<(), ConnectorError>,
    /// Every change below this frontier has been sent.
    frontier: Offset,
    /// The exports whose snapshot started but did not finish.
    started_snapshots: Vec<usize>,
}

async fn snapshot(
    connector: &'static dyn SourceConnector,
    reader: &dyn SourceReader,
    requests: &[SnapshotTable],
    out: &mut SnapshotOut<'_>,
) -> Result<(), ConnectorError> {
    if requests.is_empty() {
        return Ok(());
    }
    let result = catch_connector_panic(connector, reader.snapshot(requests, &mut *out)).await;
    // An error the connector swallowed still stops the snapshot.
    if let Some(error) = out.error.take() {
        return Err(error);
    }
    result?;
    out.checker.returned().map_err(ConnectorError::from)
}

async fn stream(
    connector: &'static dyn SourceConnector,
    reader: &dyn SourceReader,
    from: Offset,
    out: &mut ChangeOut<'_>,
) -> Result<(), ConnectorError> {
    let result = catch_connector_panic(connector, reader.stream(from, &mut *out)).await;
    // An error the connector swallowed still stops the stream.
    if let Some(error) = out.error.take() {
        return Err(error);
    }
    match result? {
        StreamEnd::UpstreamClosed => {}
        end => {
            return Err(ConnectorError::internal(format!(
                "the stream ended with {end:?}, which this version of Materialize does not know"
            )));
        }
    }
    out.end().await;
    Ok(())
}

/// Revalidates the reader every `interval`. A definite error takes effect at the frontier the
/// stream has reached by then.
async fn revalidate(
    connector: &'static dyn SourceConnector,
    reader: &dyn SourceReader,
    interval: Duration,
) -> Result<Infallible, ConnectorError> {
    loop {
        tokio::time::sleep(interval).await;
        catch_connector_panic(connector, reader.revalidate()).await?;
    }
}

/// Consecutive transient probe failures a reader rides out before it fails.
///
/// A missed probe only delays the next timestamp binding, while failing restarts the dataflow and
/// every snapshot in flight with it. Probes that keep failing still restart the source, because
/// without them its frontier stops advancing with no error to show for it.
const TOLERATED_PROBE_FAILURES: u32 = 10;

async fn probe_reader(
    connector: &'static dyn SourceConnector,
    reader: &dyn SourceReader,
    mut ticker: Ticker<impl Fn() -> Duration>,
    probes: &watch::Sender<Option<Probe<MzOffset>>>,
) -> Result<Infallible, ConnectorError> {
    let mut failures = 0;
    loop {
        let probe_ts = ticker.tick().await;
        match catch_connector_panic(connector, reader.upstream_frontier()).await {
            Ok(frontier) => {
                failures = 0;
                send_probe(probes, probe_ts, frontier);
            }
            Err(error)
                if error.kind() == ErrorKind::Transient && failures < TOLERATED_PROBE_FAILURES =>
            {
                failures += 1;
                tracing::warn!(%error, failures, "probing the upstream frontier failed");
            }
            Err(error) => return Err(error),
        }
    }
}

/// Passes committed frontiers to the reader, except in read-only mode, where an upstream side
/// effect would move the resume point of the environment that is still live.
async fn acknowledge(
    connector: &'static dyn SourceConnector,
    reader: &dyn SourceReader,
    committed: &mut watch::Receiver<Option<MzOffset>>,
    read_only: &watch::Receiver<bool>,
) -> Result<Infallible, ConnectorError> {
    let mut acknowledged = None;
    loop {
        let frontier = *committed.borrow_and_update();
        let read_only = *read_only.borrow();
        if let Some(frontier) = frontier
            && !read_only
            && acknowledged < Some(frontier)
        {
            match catch_connector_panic(connector, reader.committed(Offset(frontier.offset))).await
            {
                Ok(()) => acknowledged = Some(frontier),
                Err(error) if error.kind() == ErrorKind::Internal => return Err(error),
                // Acknowledgements are best effort, and the next frontier retries.
                Err(error) => tracing::warn!(%error, %frontier, "acknowledging failed"),
            }
        }
        if committed.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// The writer of one `snapshot` call.
struct SnapshotOut<'a> {
    checker: SnapshotChecker,
    tables: BTreeMap<TableId, SnapshotState>,
    events: &'a Events,
    /// The first error a call raised, which fails every later call.
    error: Option<ConnectorError>,
}

struct SnapshotState {
    output: usize,
    converter: Converter,
}

impl<'a> SnapshotOut<'a> {
    fn new(checker: SnapshotChecker, tables: &[TablePlan], events: &'a Events) -> Self {
        let tables = tables
            .iter()
            .filter(|t| t.snapshot.is_some())
            .map(|t| {
                let state = SnapshotState {
                    output: t.output,
                    converter: t.converter.clone(),
                };
                (t.id(), state)
            })
            .collect();
        SnapshotOut {
            checker,
            tables,
            events,
            error: None,
        }
    }

    fn fail(&mut self, error: impl Into<ConnectorError>) -> ConnectorError {
        self.error.get_or_insert_with(|| error.into()).clone()
    }

    /// Fails if an earlier call failed, in case the connector swallowed that error.
    fn check_failed(&self) -> Result<(), ConnectorError> {
        match &self.error {
            Some(error) => Err(error.clone()),
            None => Ok(()),
        }
    }

    /// The state of a table the checker accepted, which is always a requested one.
    fn state(&mut self, table: TableId) -> &mut SnapshotState {
        self.tables
            .get_mut(&table)
            .expect("the checker accepts only requested tables")
    }
}

#[async_trait]
impl SnapshotWriter for SnapshotOut<'_> {
    async fn start(&mut self, table: TableId, frontier: Offset) -> Result<(), ConnectorError> {
        self.check_failed()?;
        if let Err(violation) = self.checker.start(table, frontier) {
            return Err(self.fail(violation));
        }
        self.events.running();
        Ok(())
    }

    async fn schema(&mut self, table: TableId, columns: Vec<Column>) -> Result<(), ConnectorError> {
        self.check_failed()?;
        if let Err(violation) = self.checker.schema(table, &columns) {
            return Err(self.fail(violation));
        }
        let events = self.events;
        let state = self.state(table);
        if let Err(error) = state.converter.declare(&columns) {
            events.seal(state.output, MzOffset::from(0), &error);
        }
        Ok(())
    }

    async fn rows(&mut self, table: TableId, rows: Vec<SdkRow>) -> Result<(), ConnectorError> {
        self.check_failed()?;
        if let Err(violation) = self.checker.rows(table, &rows) {
            return Err(self.fail(violation));
        }
        let events = self.events;
        let state = self.state(table);
        if events.is_sealed(state.output) {
            return Ok(());
        }
        let output = state.output;
        let mut updates = Vec::with_capacity(rows.len());
        let mut bytes = 0;
        for row in &rows {
            let message = if state.converter.is_upsert() {
                state.converter.upsert(row).map(Ok)
            } else {
                state.converter.differential(row)
            };
            match message {
                Ok(message) => {
                    let update = (message, MzOffset::from(0), Diff::ONE);
                    bytes += update.fuel_size();
                    updates.push(update);
                }
                Err(error) => return Err(self.fail(error)),
            }
        }
        let permit = events.reserve(bytes).await;
        events.data(vec![(output, updates)], permit, None);
        Ok(())
    }

    async fn finish(&mut self, table: TableId) -> Result<(), ConnectorError> {
        self.check_failed()?;
        if let Err(violation) = self.checker.finish(table) {
            return Err(self.fail(violation));
        }
        let events = self.events;
        let state = self.state(table);
        if !events.is_sealed(state.output) {
            events.send(Event::SnapshotDone {
                output: state.output,
            });
        }
        Ok(())
    }
}

/// The writer of one `stream` call.
struct ChangeOut<'a> {
    checker: ChangeChecker,
    tables: BTreeMap<TableId, ChangeState>,
    events: &'a Events,
    /// The offset of the buffered changes, which is not complete yet.
    pending: Option<Offset>,
    /// Buffered updates by export, in export order. An `Upsert` export holds only the last change
    /// to each key.
    buffered: Batches,
    /// The position in its export's updates of each buffered `Upsert` change, by export and key,
    /// for exports with more than [`MAX_SCANNED_UPSERTS`] of them.
    upsert_positions: HashMap<(usize, Row), usize>,
    /// The size of the buffered updates.
    buffered_bytes: usize,
    /// The size of `upsert_positions`.
    index_bytes: usize,
    max_offset_bytes: usize,
    /// Every change below this frontier has been sent.
    sent: Offset,
    /// The first error a call raised, which fails every later call.
    error: Option<ConnectorError>,
}

struct ChangeState {
    output: usize,
    converter: Converter,
    threshold: Offset,
    /// The definite error the last declared schema causes, raised at the table's next change.
    schema_error: Option<ConnectorError>,
}

impl<'a> ChangeOut<'a> {
    fn new(
        reader_tables: &[ReaderTable],
        from: Offset,
        tables: &[TablePlan],
        events: &'a Events,
        max_offset_bytes: usize,
    ) -> Self {
        let tables = tables
            .iter()
            .map(|t| {
                let state = ChangeState {
                    output: t.output,
                    converter: t.converter.clone(),
                    threshold: t.threshold,
                    schema_error: None,
                };
                (t.id(), state)
            })
            .collect();
        ChangeOut {
            checker: ChangeChecker::new(reader_tables, from),
            tables,
            events,
            pending: None,
            buffered: Batches::new(),
            upsert_positions: HashMap::new(),
            buffered_bytes: 0,
            index_bytes: 0,
            max_offset_bytes,
            sent: from,
            error: None,
        }
    }

    fn fail(&mut self, error: impl Into<ConnectorError>) -> ConnectorError {
        self.error.get_or_insert_with(|| error.into()).clone()
    }

    /// Fails if an earlier call failed, in case the connector swallowed that error. A failed call
    /// can leave a partial offset buffered, which must never be flushed.
    fn check_failed(&self) -> Result<(), ConnectorError> {
        match &self.error {
            Some(error) => Err(error.clone()),
            None => Ok(()),
        }
    }

    /// Sends every offset the checker reports complete and the new frontier, as one event.
    async fn advance(&mut self) {
        let frontier = self.checker.frontier();
        let batches = match self.pending {
            Some(pending) if pending < frontier => self.take_pending().await,
            _ => (vec![], None),
        };
        let advanced = (self.sent < frontier).then(|| MzOffset::from(frontier.0));
        self.events.data(batches.0, batches.1, advanced);
        self.sent = std::cmp::max(self.sent, frontier);
    }

    /// Takes the buffered updates, all at the pending offset, with their share of the byte bound.
    /// Dropping the returned future leaves them buffered.
    async fn take_pending(&mut self) -> (Batches, Option<OwnedSemaphorePermit>) {
        let permit = self.events.reserve(self.buffered_bytes).await;
        self.pending = None;
        self.buffered_bytes = 0;
        self.index_bytes = 0;
        let indexed = self.upsert_positions.len();
        self.upsert_positions.clear();
        // Keeps an allocation sized for offsets like this one, but not one sized by a huge offset
        // for every small offset after it.
        self.upsert_positions.shrink_to(indexed);
        (std::mem::take(&mut self.buffered), permit)
    }

    /// Sends the changes of the last offset, which the end of the stream completes.
    async fn end(&mut self) {
        if self.pending.is_some() {
            let (batches, permit) = self.take_pending().await;
            self.events.data(batches, permit, None);
        }
    }

    /// Converts and buffers changes at `offset`.
    fn buffer(&mut self, offset: Offset, changes: Vec<Change>) -> Result<(), ConnectorError> {
        let time = MzOffset::from(offset.0);
        let count = changes.len();
        for (i, Change { table, kind }) in changes.into_iter().enumerate() {
            let state = self
                .tables
                .get_mut(&table)
                .expect("the checker accepts only reader tables");
            if offset < state.threshold || self.events.is_sealed(state.output) {
                continue;
            }
            if let Some(error) = &state.schema_error {
                self.events.seal(state.output, time, error);
                continue;
            }
            let output = state.output;
            let (upsert, differential) = match kind {
                ChangeKind::Upsert(row) => (Some(state.converter.upsert(&row)?), None),
                ChangeKind::Delete(key) => (Some(state.converter.delete(&key.0)?), None),
                ChangeKind::Insert(row) => {
                    let message = state.converter.differential(&row)?;
                    (None, Some((message, time, Diff::ONE)))
                }
                ChangeKind::Retract(row) => {
                    let message = state.converter.differential(&row)?;
                    (None, Some((message, time, Diff::MINUS_ONE)))
                }
            };
            let index = match self.buffered.binary_search_by_key(&output, |(o, _)| *o) {
                Ok(index) => index,
                Err(index) => {
                    // Only the first export reserves room for the rest of the call: exact when
                    // the call changes one table, and at most one spare update per change when
                    // it changes many.
                    let capacity = if self.buffered.is_empty() {
                        count - i
                    } else {
                        0
                    };
                    self.buffered
                        .insert(index, (output, Vec::with_capacity(capacity)));
                    index
                }
            };
            let updates = &mut self.buffered[index].1;
            if let Some(message) = upsert {
                let position = if updates.len() <= MAX_SCANNED_UPSERTS {
                    let found = updates
                        .iter()
                        .position(|(m, _, _)| matches!(m, Ok(m) if m.key == message.key));
                    if found.is_none() && updates.len() == MAX_SCANNED_UPSERTS {
                        let keys = updates.iter().map(|(m, _, _)| match m {
                            Ok(m) => &m.key,
                            Err(_) => unreachable!(
                                "the checker admits only upserts and deletes to an Upsert table"
                            ),
                        });
                        for (position, key) in keys.chain([&message.key]).enumerate() {
                            self.index_bytes += index_entry_bytes(key);
                            self.upsert_positions
                                .insert((output, key.clone()), position);
                        }
                    }
                    found
                } else {
                    match self.upsert_positions.entry((output, message.key.clone())) {
                        Entry::Occupied(position) => Some(*position.get()),
                        Entry::Vacant(position) => {
                            self.index_bytes += index_entry_bytes(&position.key().1);
                            position.insert(updates.len());
                            None
                        }
                    }
                };
                let update = (Ok(message), time, Diff::ONE);
                self.buffered_bytes += update.fuel_size();
                match position {
                    Some(position) => {
                        let replaced = std::mem::replace(&mut updates[position], update);
                        self.buffered_bytes -= replaced.fuel_size();
                    }
                    None => updates.push(update),
                }
            }
            if let Some(update) = differential {
                self.buffered_bytes += update.fuel_size();
                updates.push(update);
            }
        }
        if self.buffered_bytes + self.index_bytes > self.max_offset_bytes {
            let name = STORAGE_SOURCE_SDK_MAX_OFFSET_BYTES.name();
            return Err(ConnectorError::transient(format!(
                "the changes at offset {} exceed {} bytes, the limit {name} sets",
                offset.0, self.max_offset_bytes
            ))
            .with_hint(format!(
                "Materialize holds one upstream transaction in memory until it is complete. \
                 Raise {name} on a replica with the memory to spare, and the source resumes."
            )));
        }
        Ok(())
    }
}

/// The size of the index entry for an upsert with `key`.
fn index_entry_bytes(key: &Row) -> usize {
    key.byte_len() + 2 * std::mem::size_of::<usize>()
}

#[async_trait]
impl ChangeWriter for ChangeOut<'_> {
    async fn schema(&mut self, table: TableId, columns: Vec<Column>) -> Result<(), ConnectorError> {
        self.check_failed()?;
        if let Err(violation) = self.checker.schema(table, &columns) {
            return Err(self.fail(violation));
        }
        let state = self
            .tables
            .get_mut(&table)
            .expect("the checker accepts only reader tables");
        state.schema_error = state.converter.declare(&columns).err();
        Ok(())
    }

    async fn changes(
        &mut self,
        offset: Offset,
        changes: Vec<Change>,
    ) -> Result<(), ConnectorError> {
        self.check_failed()?;
        if let Err(violation) = self.checker.changes(offset, &changes) {
            return Err(self.fail(violation));
        }
        self.events.running();
        // Changes at a later offset complete the buffered one.
        self.advance().await;
        self.pending = Some(offset);
        match self.buffer(offset, changes) {
            Ok(()) => Ok(()),
            Err(error) => Err(self.fail(error)),
        }
    }

    async fn progress(&mut self, frontier: Offset) -> Result<(), ConnectorError> {
        self.check_failed()?;
        if let Err(violation) = self.checker.progress(frontier) {
            return Err(self.fail(violation));
        }
        self.events.running();
        self.advance().await;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
