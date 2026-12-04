// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Sources whose connector is built on `mz-source-sdk`.
//!
//! One worker runs the source. Its [`reader`] task makes every call into connector code and sends
//! events to a timely operator, which owns one capability per export.
//!
//! Times are upstream offsets. Snapshots are emitted at offset 0, so an export holds its
//! capability at 0 until its snapshot finishes. The stream starts at the least resume point of the
//! exports, and each export drops the changes below its own resume point, or below the frontier
//! its snapshot was taken at, so no change is applied twice.

use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::rc::Rc;
use std::sync::Arc;

use differential_dataflow::AsCollection;
use futures::StreamExt;
use itertools::Itertools;
use mz_ore::error::ErrorExt;
use mz_ore::future::InTask;
use mz_repr::{Diff, GlobalId};
use mz_source_sdk::config::Config;
use mz_source_sdk::{ConnectorError, Offset};
use mz_storage_types::connections::ConnectionContext;
use mz_storage_types::connections::sdk::{
    SdkContext, SdkOptions, lookup_connector, resolve_options,
};
use mz_storage_types::dyncfgs::{
    STORAGE_SOURCE_SDK_MAX_OFFSET_BYTES, STORAGE_SOURCE_SDK_REVALIDATE_INTERVAL,
};
use mz_storage_types::errors::DataflowError;
use mz_storage_types::sources::{
    MzOffset, SdkSourceConnection, SdkSourceExportDetails, SourceExportDetails, SourceTimestamp,
};
use mz_timely_util::builder_async::{
    AsyncOutputHandle, OperatorBuilder as AsyncOperatorBuilder, PressOnDropButton,
};
use timely::container::CapacityContainerBuilder;
use timely::dataflow::operators::vec::Map;
use timely::dataflow::operators::{CapabilitySet, Concat};
use timely::dataflow::{Scope, StreamVec};
use timely::progress::{Antichain, Timestamp};
use tokio::sync::{mpsc, watch};

use crate::healthcheck::{HealthStatusMessage, HealthStatusUpdate, StatusNamespace};
use crate::source::types::{
    Probe, ResumeUppers, SharedFuel, SignaledFuture, SourceRender, StackedCollection,
};
use crate::source::{RawSourceCreationConfig, SourceMessage};

use self::reader::{Envelope, Event, Events, Reader, TablePlan};

mod convert;
mod reader;

/// Why an SDK source stopped.
#[derive(Debug)]
enum SdkError {
    /// Retrying may succeed. The dataflow restarts after a delay.
    Transient(ConnectorError),
    /// The connector broke the contract or reported an internal error. The dataflow restarts
    /// after a delay, which recovers once a fixed connector is deployed, without a new snapshot.
    Bug(ConnectorError),
}

impl SdkError {
    fn status(&self, connector: &str) -> HealthStatusUpdate {
        let describe = |error: &ConnectorError| match error.explanation() {
            Some(explanation) => format!("{connector}: {}: {explanation}", error.message()),
            None => format!("{connector}: {}", error.message()),
        };
        match self {
            SdkError::Transient(error) => {
                HealthStatusUpdate::halting(describe(error), error.hint().map(Into::into))
            }
            SdkError::Bug(error) => HealthStatusUpdate::halting(
                describe(error),
                Some(
                    "This is a bug in the connector. The source resumes once a fixed version of \
                     the connector is deployed."
                        .into(),
                ),
            ),
        }
    }
}

/// One export of the source, in output index order.
struct Export {
    id: GlobalId,
    resume_upper: Antichain<MzOffset>,
    state: ExportState,
}

/// How an export's capability moves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExportState {
    /// Carries no data. Follows the stream while any table is live, else the upstream frontier.
    NoData,
    /// Holds its capability at 0 until the snapshot finishes, then streams from `floor`.
    Snapshotting { floor: MzOffset },
    /// Follows the stream, never below `floor`.
    Streaming { floor: MzOffset },
    /// Ended by a definite error, in this run or an earlier one.
    Sealed,
}

impl SourceRender for SdkSourceConnection {
    type Time = MzOffset;

    const STATUS_NAMESPACE: StatusNamespace = StatusNamespace::Sdk;

    fn render<'scope>(
        self,
        scope: Scope<'scope, MzOffset>,
        config: &RawSourceCreationConfig,
        resume_uppers: impl futures::Stream<Item = ResumeUppers<MzOffset>> + 'static,
        start_signal: impl std::future::Future<Output = ()> + 'static,
    ) -> (
        BTreeMap<
            GlobalId,
            StackedCollection<'scope, MzOffset, Result<SourceMessage, DataflowError>>,
        >,
        StreamVec<'scope, MzOffset, HealthStatusMessage>,
        StreamVec<'scope, MzOffset, Probe<MzOffset>>,
        Vec<PressOnDropButton>,
    ) {
        let mut exports = Vec::with_capacity(config.source_exports.len());
        let mut tables = Vec::new();
        // Tables whose rows Materialize cannot convert, sealed as the operator starts.
        let mut unconvertible = Vec::new();
        for (output, (id, export)) in config.source_exports.iter().enumerate() {
            let resume_upper = Antichain::from_iter(
                config.source_resume_uppers[id]
                    .iter()
                    .map(MzOffset::decode_row),
            );
            let details = match &export.details {
                SourceExportDetails::Sdk(details) => Some(details),
                SourceExportDetails::None => None,
                other => panic!("unexpected source export details: {other:?}"),
            };
            let state = match (details, resume_upper.as_option()) {
                (_, None) => ExportState::Sealed,
                (None, Some(_)) => ExportState::NoData,
                (Some(details), Some(upper)) => {
                    let (state, threshold, snapshot) = plan_table(details, *upper);
                    match TablePlan::new(output, details.clone(), threshold, snapshot) {
                        Ok(table) => tables.push(table),
                        Err(error) => {
                            unconvertible.push((output, MzOffset::from(threshold.0), error))
                        }
                    }
                    state
                }
            };
            exports.push(Export {
                id: *id,
                resume_upper,
                state,
            });
        }

        let mut builder = AsyncOperatorBuilder::new(config.name.clone(), scope.clone());
        let mut data_outputs = Vec::with_capacity(exports.len());
        let mut data_streams = Vec::with_capacity(exports.len());
        for _ in &exports {
            let (output, stream) = builder.new_output::<CapacityContainerBuilder<Vec<_>>>();
            data_outputs.push(output);
            data_streams.push(stream);
        }
        let (probe_output, probe_stream) = builder.new_output::<CapacityContainerBuilder<_>>();
        let (health_output, health_stream) = builder.new_output::<CapacityContainerBuilder<_>>();

        let connector = lookup_connector(&self.connector).ok();
        let label = match connector {
            Some(connector) => format!("{} {}", connector.info().name, connector.info().version),
            None => self.connector.clone(),
        };
        let export_ids: Vec<_> = exports.iter().map(|e| e.id).collect();
        let config = config.clone();
        let (button, errors) = builder.build_fallible(move |caps| {
            let busy_signal = Arc::clone(&config.busy_signal);
            Box::pin(SignaledFuture::new(busy_signal, async move {
                let export_count = exports.len();
                let (data_caps, caps) = caps.split_at_mut(export_count);
                let [probe_cap, health_cap]: &mut [_; 2] = caps.try_into().unwrap();

                let snapshotting = exports
                    .iter()
                    .any(|e| matches!(e.state, ExportState::Snapshotting { .. }));
                let responsible = config.responsible_for(());
                for statistics in config.statistics.values() {
                    // Every worker reports every gauge, or the aggregate is unknown.
                    if !responsible {
                        statistics.set_offset_known(0);
                        statistics.set_offset_committed(0);
                    }
                    if snapshotting {
                        statistics.set_snapshot_records_known(0);
                        statistics.set_snapshot_records_staged(0);
                    }
                }
                if !responsible {
                    return Ok(());
                }

                let Some(connector) = connector else {
                    return Err(SdkError::Transient(ConnectorError::transient(format!(
                        "this replica has no source connector named {}",
                        self.connector
                    ))));
                };
                for (export, caps) in exports.iter().zip_eq(data_caps.iter_mut()) {
                    match export.resume_upper.as_option() {
                        Some(upper) => {
                            caps.downgrade([upper]);
                            if let Some(statistics) = config.statistics.get(&export.id) {
                                statistics.set_offset_committed(upper.offset);
                            }
                        }
                        None => *caps = CapabilitySet::new(),
                    }
                }
                // Upsert rehydration must finish before new data arrives.
                start_signal.await;

                let (events, event_rx) = Events::channel(export_count);
                let (probe_tx, probe_rx) = watch::channel(None);
                let (committed_tx, committed_rx) = watch::channel(None);
                let stream_from = tables.iter().map(|t| t.threshold).min();
                let resolve = resolve_args(config.config.connection_context.clone(), self, tables);
                let timestamp_interval = config.timestamp_interval;
                let max_offset_bytes =
                    STORAGE_SOURCE_SDK_MAX_OFFSET_BYTES.get(config.config.config_set());
                let revalidate_interval =
                    STORAGE_SOURCE_SDK_REVALIDATE_INTERVAL.get(config.config.config_set());
                let context = Arc::new(SdkContext::new(&config.config));
                let now = config.now_fn.clone();
                let read_only = config.read_only_rx.clone();
                let _reader = mz_ore::task::spawn(|| format!("sdk_reader:{}", config.id), {
                    async move {
                        match resolve.await {
                            Ok((connection, source, tables)) => {
                                let reader = Reader {
                                    connector,
                                    context,
                                    connection,
                                    source,
                                    tables,
                                    timestamp_interval,
                                    max_offset_bytes,
                                    revalidate_interval,
                                    now,
                                    probes: probe_tx,
                                    committed: committed_rx,
                                    read_only,
                                    events,
                                };
                                reader.run().await
                            }
                            Err(error) => events.send(Event::Failed(SdkError::Transient(error))),
                        }
                    }
                })
                .abort_on_drop();

                let mut operator = Operator {
                    exports,
                    data_caps,
                    data_outputs: SharedFuel::new(data_outputs),
                    probe_output,
                    probe_cap,
                    health_output,
                    health_cap,
                    stream_frontier: MzOffset::from(stream_from.map_or(0, |f| f.0)),
                    upstream_frontier: None,
                    staged: BTreeMap::new(),
                    config: &config,
                };
                for (output, offset, error) in unconvertible {
                    operator.seal(output, offset, error).await;
                }
                operator
                    .run(event_rx, probe_rx, resume_uppers, committed_tx)
                    .await
            }))
        });

        let data_collections = export_ids
            .iter()
            .copied()
            .zip_eq(data_streams)
            .map(|(id, stream)| (id, stream.as_collection()))
            .collect();
        let errors = errors.map(move |error: Rc<SdkError>| HealthStatusMessage {
            id: None,
            namespace: StatusNamespace::Sdk,
            update: error.status(&label),
        });
        let health = health_stream.concat(errors);
        (
            data_collections,
            health,
            probe_stream,
            vec![button.press_on_drop()],
        )
    }
}

/// How a table with resume upper `upper` starts: its state, the offset below which its changes
/// are dropped, and the frontier to snapshot it at, if it needs a snapshot.
fn plan_table(
    details: &SdkSourceExportDetails,
    upper: MzOffset,
) -> (ExportState, Offset, Option<Offset>) {
    let at = details.snapshot_frontier;
    if upper == MzOffset::minimum() {
        // A table snapshotted at 0 must still commit past 0, or it would look like it needs a
        // snapshot again.
        let floor = MzOffset::from(at.0.max(1));
        (ExportState::Snapshotting { floor }, at, Some(at))
    } else {
        // NOTE: The resume upper can trail the snapshot frontier just after the snapshot commits.
        // `reclock_resume_uppers` translates the persist upper to the offsets of the last remap
        // binding below it, and a binding rarely falls exactly at the frontier. The snapshot
        // already holds every change below its frontier, so applying those changes again would
        // double them in a `Differential` table.
        (
            ExportState::Streaming { floor: upper },
            Offset(upper.offset).max(at),
            None,
        )
    }
}

/// Resolves the connection, source and table options, reading secrets.
async fn resolve_args(
    context: ConnectionContext,
    connection: SdkSourceConnection,
    mut tables: Vec<TablePlan>,
) -> Result<(Config, Config, Vec<TablePlan>), ConnectorError> {
    let resolve = |options: SdkOptions| {
        let secrets_reader = Arc::clone(&context.secrets_reader);
        async move {
            resolve_options(&options, &secrets_reader, InTask::No)
                .await
                .map_err(|error| {
                    ConnectorError::transient(format!(
                        "reading secrets: {}",
                        error.display_with_causes()
                    ))
                })
        }
    };
    let connection_config = resolve(connection.connection.options).await?;
    let source_config = resolve(connection.options).await?;
    for table in &mut tables {
        table.options = resolve(table.details.options.clone()).await?;
    }
    Ok((connection_config, source_config, tables))
}

/// The most events the operator handles between capability downgrades, which bounds how far
/// the capabilities trail the updates already given.
const MAX_BATCH_EVENTS: usize = 256;

/// The capabilities, outputs and statistics of the operator's responsible worker.
struct Operator<'a> {
    exports: Vec<Export>,
    data_caps: &'a mut [CapabilitySet<MzOffset>],
    data_outputs: SharedFuel<MzOffset, CapacityContainerBuilder<Vec<reader::Update>>>,
    probe_output: AsyncOutputHandle<MzOffset, CapacityContainerBuilder<Vec<Probe<MzOffset>>>>,
    probe_cap: &'a CapabilitySet<MzOffset>,
    health_output: AsyncOutputHandle<MzOffset, CapacityContainerBuilder<Vec<HealthStatusMessage>>>,
    health_cap: &'a CapabilitySet<MzOffset>,
    /// Every change below this frontier has been emitted.
    stream_frontier: MzOffset,
    /// The largest upstream frontier probed so far.
    upstream_frontier: Option<MzOffset>,
    /// Snapshot rows emitted per export.
    staged: BTreeMap<usize, u64>,
    config: &'a RawSourceCreationConfig,
}

impl Operator<'_> {
    /// Handles the reader's events, probes and committed frontiers until the reader ends or
    /// fails.
    async fn run(
        &mut self,
        mut events: mpsc::UnboundedReceiver<Envelope>,
        mut probes: watch::Receiver<Option<Probe<MzOffset>>>,
        resume_uppers: impl futures::Stream<Item = ResumeUppers<MzOffset>>,
        committed: watch::Sender<Option<MzOffset>>,
    ) -> Result<(), SdkError> {
        let mut resume_uppers = std::pin::pin!(resume_uppers.fuse());
        let mut batch = Vec::with_capacity(MAX_BATCH_EVENTS);
        loop {
            tokio::select! {
                received = events.recv_many(&mut batch, MAX_BATCH_EVENTS) => {
                    if received == 0 {
                        return Err(SdkError::Transient(ConnectorError::transient(
                            "the reader task exited",
                        )));
                    }
                    if let ControlFlow::Break(result) = self.events(&mut batch).await {
                        return result;
                    }
                }
                Ok(()) = probes.changed() => {
                    let probe = probes.borrow_and_update().clone();
                    if let Some(probe) = probe {
                        let probe = self.probe(probe);
                        self.probe_output.give(&self.probe_cap[0], probe);
                    }
                }
                Some(uppers) = resume_uppers.next() => {
                    self.committed(&uppers);
                    if let Some(frontier) = uppers.source.and_then(|s| s.into_option()) {
                        committed.send_if_modified(|committed| {
                            let modified = *committed != Some(frontier);
                            *committed = Some(frontier);
                            modified
                        });
                    }
                }
            }
        }
    }

    /// Handles a batch of events, and breaks with the operator's result once the reader ends or
    /// fails.
    ///
    /// A run of `Data` events gives its updates under the capabilities it found, and moves them to
    /// its last frontier once. Downgrading per event would flush a timely message per export for
    /// every offset, and every later stage would see a frontier change per offset.
    async fn events(&mut self, batch: &mut Vec<Envelope>) -> ControlFlow<Result<(), SdkError>> {
        let mut frontier = None;
        for (event, _permit) in batch.drain(..) {
            if !matches!(event, Event::Data { .. })
                && let Some(frontier) = frontier.take()
            {
                self.frontier(frontier);
            }
            match event {
                Event::Data {
                    batches,
                    frontier: advanced,
                } => {
                    for (output, updates) in batches {
                        self.data(output, updates).await;
                    }
                    frontier = std::cmp::max(frontier, advanced);
                }
                Event::Running => {
                    let ids = self.live_ids().map(Some);
                    for id in ids.chain(std::iter::once(None)) {
                        let status = HealthStatusMessage {
                            id,
                            namespace: StatusNamespace::Sdk,
                            update: HealthStatusUpdate::running(),
                        };
                        self.health_output.give(&self.health_cap[0], status);
                    }
                }
                Event::SnapshotDone { output } => self.snapshot_done(output),
                Event::Seal {
                    output,
                    offset,
                    error,
                } => self.seal(output, offset, error).await,
                Event::Ended => {
                    for caps in self.data_caps.iter_mut() {
                        *caps = CapabilitySet::new();
                    }
                    // Closing the upstream frontier closes the remap shard.
                    let probe = Probe {
                        probe_ts: (self.config.now_fn)().into(),
                        upstream_frontier: Antichain::new(),
                    };
                    self.probe_output.give(&self.probe_cap[0], probe);
                    return ControlFlow::Break(Ok(()));
                }
                Event::Failed(error) => return ControlFlow::Break(Err(error)),
            }
        }
        if let Some(frontier) = frontier {
            self.frontier(frontier);
        }
        ControlFlow::Continue(())
    }

    /// The exports that have not ended.
    fn live_ids(&self) -> impl Iterator<Item = GlobalId> + '_ {
        self.exports
            .iter()
            .filter(|e| e.state != ExportState::Sealed)
            .map(|e| e.id)
    }

    async fn data(&mut self, output: usize, updates: Vec<reader::Update>) {
        if self.data_caps[output].is_empty() {
            return;
        }
        // Every update of a batch has one time, and only snapshot rows are at the minimum.
        let snapshot_rows = match updates.first() {
            Some((_, time, _)) if *time == MzOffset::minimum() => updates.len(),
            _ => 0,
        };
        for update in updates {
            self.data_outputs
                .give(output, &self.data_caps[output][0], update)
                .await;
        }
        if snapshot_rows > 0 {
            let staged = self.staged.entry(output).or_default();
            *staged += u64::try_from(snapshot_rows).expect("usize fits in u64");
            if let Some(statistics) = self.config.statistics.get(&self.exports[output].id) {
                statistics.set_snapshot_records_staged(*staged);
            }
        }
    }

    fn snapshot_done(&mut self, output: usize) {
        let ExportState::Snapshotting { floor } = self.exports[output].state else {
            return;
        };
        self.exports[output].state = ExportState::Streaming { floor };
        let staged = self.staged.get(&output).copied().unwrap_or(0);
        if let Some(statistics) = self.config.statistics.get(&self.exports[output].id) {
            statistics.set_snapshot_records_known(staged);
            statistics.set_snapshot_records_staged(staged);
        }
        downgrade(
            &mut self.data_caps[output],
            std::cmp::max(self.stream_frontier, floor),
        );
    }

    /// Emits `error` as the last update of the export at `output` and drops its capabilities.
    async fn seal(&mut self, output: usize, offset: MzOffset, error: DataflowError) {
        let export = &mut self.exports[output];
        let state = std::mem::replace(&mut export.state, ExportState::Sealed);
        if !self.data_caps[output].is_empty() {
            let time = seal_time(
                state,
                offset,
                export.resume_upper.as_option().copied(),
                *self.data_caps[output][0].time(),
            );
            self.data_outputs
                .give(
                    output,
                    &self.data_caps[output][0],
                    (Err(error), time, Diff::ONE),
                )
                .await;
            self.data_caps[output] = CapabilitySet::new();
        }
        self.advance_no_data();
    }

    fn frontier(&mut self, frontier: MzOffset) {
        self.stream_frontier = frontier;
        for (export, caps) in self.exports.iter().zip_eq(self.data_caps.iter_mut()) {
            if let ExportState::Streaming { floor } = export.state {
                downgrade(caps, std::cmp::max(frontier, floor));
            }
        }
        self.advance_no_data();
    }

    /// Records `probe` and returns it with the largest upstream frontier seen.
    fn probe(&mut self, mut probe: Probe<MzOffset>) -> Probe<MzOffset> {
        if let Some(frontier) = probe.upstream_frontier.as_option() {
            let largest = std::cmp::max(*frontier, self.upstream_frontier.unwrap_or(*frontier));
            self.upstream_frontier = Some(largest);
            probe.upstream_frontier = Antichain::from_elem(largest);
            for statistics in self.config.statistics.values() {
                statistics.set_offset_known(largest.offset);
            }
        }
        self.advance_no_data();
        probe
    }

    fn committed(&self, uppers: &ResumeUppers<MzOffset>) {
        for export in &self.exports {
            let upper = uppers.exports.get(&export.id).and_then(|u| u.as_option());
            let statistics = self.config.statistics.get(&export.id);
            if let (Some(upper), Some(statistics)) = (upper, statistics) {
                let seed = export.resume_upper.as_option().copied().unwrap_or(*upper);
                statistics.set_offset_committed(std::cmp::max(*upper, seed).offset);
            }
        }
    }

    /// Moves exports without data to the stream frontier while any table is live, and to the
    /// upstream frontier otherwise.
    fn advance_no_data(&mut self) {
        let live = self.exports.iter().any(|e| {
            matches!(
                e.state,
                ExportState::Snapshotting { .. } | ExportState::Streaming { .. }
            )
        });
        let target = if live {
            Some(self.stream_frontier)
        } else {
            self.upstream_frontier
        };
        let Some(target) = target else {
            return;
        };
        for (export, caps) in self.exports.iter().zip_eq(self.data_caps.iter_mut()) {
            if export.state == ExportState::NoData {
                downgrade(caps, target);
            }
        }
    }
}

/// The time to emit an export's definite error at, given its state before sealing, the offset the
/// reader reported the error at, its resume upper, and its capability.
///
/// An export still snapshotting seals at its snapshot time, so the error becomes visible with the
/// partial snapshot, never after it. Any other export seals at a time remap binds while the other
/// exports keep running, and at or past its resume upper, below which the persist sink drops
/// updates as already written.
fn seal_time(
    state: ExportState,
    offset: MzOffset,
    resume_upper: Option<MzOffset>,
    cap: MzOffset,
) -> MzOffset {
    let time = match (state, resume_upper) {
        (ExportState::Snapshotting { .. }, _) => MzOffset::minimum(),
        (_, Some(upper)) => std::cmp::max(offset, upper),
        (_, None) => offset,
    };
    std::cmp::max(time, cap)
}

/// Downgrades `caps` to `time` unless they are empty or already beyond it.
fn downgrade(caps: &mut CapabilitySet<MzOffset>, time: MzOffset) {
    if !caps.is_empty() && *caps[0].time() < time {
        caps.downgrade([&time]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test]
    fn seal_time_keeps_partial_snapshots_invisible() {
        let at = MzOffset::from;
        let floor = at(100);
        // A table sealed mid-snapshot gets its error at the snapshot's time, next to the rows it
        // already emitted, whatever offset the stream had reached.
        assert_eq!(
            seal_time(
                ExportState::Snapshotting { floor },
                at(500),
                Some(at(0)),
                at(0)
            ),
            at(0)
        );
        // A streaming table seals at the reported offset, but never below its resume upper or
        // its capability.
        let streaming = ExportState::Streaming { floor };
        assert_eq!(
            seal_time(streaming, at(500), Some(at(200)), at(300)),
            at(500)
        );
        assert_eq!(
            seal_time(streaming, at(150), Some(at(200)), at(100)),
            at(200)
        );
        assert_eq!(
            seal_time(streaming, at(150), Some(at(100)), at(300)),
            at(300)
        );
        assert_eq!(seal_time(streaming, at(150), None, at(100)), at(150));
    }

    #[mz_ore::test]
    fn plan_table_never_applies_changes_the_snapshot_holds() {
        use mz_source_sdk::catalog::{ChangeShape, Details, TableDesc, TableRef};

        let details = SdkSourceExportDetails {
            table: TableDesc {
                reference: TableRef(vec!["d".into()]),
                columns: vec![],
                shape: ChangeShape::Differential { key: None },
                details: Details::default(),
            },
            snapshot_frontier: Offset(1000),
            text_columns: vec![],
            exclude_columns: vec![],
            options: Default::default(),
        };
        let at = MzOffset::from;
        assert_eq!(
            plan_table(&details, at(0)),
            (
                ExportState::Snapshotting { floor: at(1000) },
                Offset(1000),
                Some(Offset(1000))
            )
        );
        // A resume upper just past the snapshot's commit, but below its frontier.
        assert_eq!(
            plan_table(&details, at(900)),
            (
                ExportState::Streaming { floor: at(900) },
                Offset(1000),
                None
            )
        );
        assert_eq!(
            plan_table(&details, at(1200)),
            (
                ExportState::Streaming { floor: at(1200) },
                Offset(1200),
                None
            )
        );
    }
}
