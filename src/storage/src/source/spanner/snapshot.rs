// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Reads the tables of a Spanner source as of one timestamp.
//!
//! One worker, the leader, picks the timestamp and splits every table into
//! partitions. The partitions travel over a feedback edge to all workers. A
//! worker's partitions of one table are its share, and a task reads the
//! shares one after the other and hands the rows over in batches. The leader
//! tells the stream reader the timestamp, which is where the rewind of each
//! export ends.
//!
//! The plan is complete for a worker once every worker has let go of it. The
//! stream reader starts once every worker has let go of the rewinds. Without
//! concurrency that is when the snapshot is over, see
//! `RawSourceCreationConfig::concurrent_replication`. The stream reader alone
//! decides the frontier of an export that has no snapshot to read.
//!
//! An error that fails a table for good goes to its output at the minimum
//! timestamp, and the output takes no more rows. An error that another
//! attempt may not meet fails this attempt. `OUT_OF_RANGE` is one, because a
//! snapshot timestamp that fell out of the version retention period is gone
//! for this attempt only. A decode error holds the message alone. The
//! snapshot and the stream word it alike for one row, so that the change that
//! removes the row retracts the error whichever of them reported it.
//!
//! Every worker reports statistics, including the ones that read nothing,
//! because statistics summarize to null otherwise. The first rows are
//! reported at once, so that a snapshot shows as begun. Counting is a second
//! scan of the table, so it runs beside the read, and the stream reader need
//! not wait for it.
//!
//! The test-only failpoint `spanner_snapshot_pause` holds a table once a
//! worker has handed over the first rows of its share and before the share is
//! done.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Instant;

use differential_dataflow::AsCollection;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use mz_ore::cast::CastFrom;
use mz_ore::future::InTask;
use mz_ore::task::AbortOnDropHandle;
use mz_repr::{Diff, GlobalId, Row};
use mz_spanner_util::config::Client;
use mz_spanner_util::decode::SpannerRowDecoder;
use mz_spanner_util::desc::SpannerTableDesc;
use mz_spanner_util::inspect::strong_read_timestamp;
use mz_spanner_util::snapshot::{self, SnapshotPartition};
use mz_spanner_util::{SpannerDecodeError, SpannerError};
use mz_storage_types::errors::{DataflowError, DecodeError, DecodeErrorKind};
use mz_storage_types::sources::spanner::SNAPSHOT_PROGRESS_REPORT_INTERVAL;
use mz_storage_types::sources::{MzOffset, SpannerSourceConnection};
use mz_timely_util::builder_async::{
    Event as AsyncEvent, OperatorBuilder as AsyncOperatorBuilder, PressOnDropButton,
};
use timely::container::CapacityContainerBuilder;
use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::operators::vec::Map;
use timely::dataflow::operators::{CapabilitySet, ConnectLoop, Feedback};
use timely::dataflow::{Scope, StreamVec};
use timely::progress::Timestamp;
use tokio::sync::mpsc;

use crate::metrics::source::spanner::SpannerSourceMetrics;
use crate::source::RawSourceCreationConfig;
use crate::source::spanner::{DefiniteError, ReplicationError, SourceOutputInfo, TransientError};
use crate::source::types::{
    SharedFuel, SignaledFuture, SourceMessage, StackedCollection, snapshot_failpoint_pause,
};

const BATCH_ROWS: usize = 1024;

pub(super) type Message = Result<SourceMessage, DataflowError>;

/// The index of a data output and the timestamp its snapshot is read at.
pub(super) type Rewind = (usize, MzOffset);

/// A partition on its way to a worker: the index of the data output, a number
/// that picks the worker, and the encoded [`SnapshotPartition`].
type PlannedPartition = (usize, u64, Vec<u8>);

/// The collections are in the order of the source exports.
pub(crate) fn render<'scope>(
    scope: Scope<'scope, MzOffset>,
    config: RawSourceCreationConfig,
    outputs: BTreeMap<GlobalId, SourceOutputInfo>,
    source: SpannerSourceConnection,
    metrics: SpannerSourceMetrics,
) -> (
    Vec<StackedCollection<'scope, MzOffset, Message>>,
    StreamVec<'scope, MzOffset, Rewind>,
    StreamVec<'scope, MzOffset, ReplicationError>,
    PressOnDropButton,
) {
    let op_name = format!("SpannerSnapshot({})", config.id);
    let mut builder = AsyncOperatorBuilder::new(op_name, scope.clone());

    let (feedback_handle, feedback_data) = scope.feedback(Default::default());

    let export_count = config.source_exports.len();
    let mut data_outputs = Vec::with_capacity(export_count);
    let mut data_streams = Vec::with_capacity(export_count);
    for _ in 0..export_count {
        let (output, stream) = builder.new_output::<CapacityContainerBuilder<Vec<_>>>();
        data_outputs.push(output);
        data_streams.push(stream.as_collection());
    }
    let (rewinds_handle, rewinds) = builder.new_output::<CapacityContainerBuilder<_>>();
    let (plan_handle, plan) = builder.new_output::<CapacityContainerBuilder<Vec<_>>>();

    // NOTE: Disconnected, because the plan never turns into output at its own
    // time and a connected feedback edge would be a cycle without a delay.
    let mut plan_input = builder.new_disconnected_input(
        feedback_data,
        Exchange::new(|(_, ordinal, _): &PlannedPartition| *ordinal),
    );
    plan.connect_loop(feedback_handle);

    let is_leader = config.responsible_for("snapshot_leader");

    let concurrent = config.concurrent_replication();

    let (button, transient_errors) = builder.build_fallible(move |caps| {
        let busy_signal = Arc::clone(&config.busy_signal);
        Box::pin(SignaledFuture::new(busy_signal, async move {
            let (data_caps, caps) = caps.split_at_mut(export_count);
            let [rewind_cap_set, plan_cap_set]: &mut [_; 2] = caps.try_into().unwrap();
            let mut data_outputs = SharedFuel::new(data_outputs);

            let tables: BTreeMap<usize, (GlobalId, &SourceOutputInfo)> = outputs
                .iter()
                .filter(|(_, o)| o.needs_snapshot() && o.decoder.is_ok())
                .map(|(id, o)| (o.output_index, (*id, o)))
                .collect();
            let stats = |index: usize| {
                config
                    .statistics
                    .get(&tables[&index].0)
                    .expect("statistics are initialized")
            };

            metrics
                .snapshot_table_count
                .set(u64::cast_from(tables.len()));
            if !tables.is_empty() {
                for stats in config.statistics.values() {
                    stats.set_snapshot_records_known(0);
                    stats.set_snapshot_records_staged(0);
                }
            }

            for (index, cap_set) in data_caps.iter_mut().enumerate() {
                if !tables.contains_key(&index) {
                    *cap_set = CapabilitySet::new();
                }
            }
            if tables.is_empty() {
                return Ok::<_, TransientError>(());
            }

            if concurrent && !is_leader {
                *rewind_cap_set = CapabilitySet::new();
            }

            let mut client = None;
            let mut counts = FuturesUnordered::new();
            if is_leader {
                let leader = source
                    .connection
                    .connect(&config.config, InTask::Yes)
                    .await?;
                let snapshot_ts = strong_read_timestamp(&leader).await?;
                tracing::info!(
                    %config.id, %snapshot_ts, tables = tables.len(),
                    "timely-{} snapshot start", config.worker_id,
                );
                for (index, (_, output)) in &tables {
                    if snapshot_ts < output.initial_ts {
                        return Err(TransientError::SnapshotBeforeInitial {
                            table: output.table.qualified_name(),
                            snapshot_ts,
                            initial_ts: output.initial_ts,
                        });
                    }
                    rewinds_handle.give(&rewind_cap_set[0], (*index, MzOffset::from(snapshot_ts)));
                }
                if concurrent {
                    *rewind_cap_set = CapabilitySet::new();
                }

                let mut ordinal = 0;
                for (index, (_, output)) in &tables {
                    let table = &output.table;
                    let decoder = output.decoder.as_ref().expect("filtered above");
                    let planned = snapshot::plan(
                        &leader,
                        snapshot_ts,
                        &table.schema_name,
                        &table.name,
                        decoder.column_names(),
                    )
                    .await;
                    let partitions = match planned {
                        Ok(partitions) => partitions,
                        Err(error) => match definite(&table.qualified_name(), error) {
                            Ok(error) => {
                                let update = (Err(error.into()), MzOffset::minimum(), Diff::ONE);
                                data_outputs
                                    .give(*index, &data_caps[*index][0], update)
                                    .await;
                                continue;
                            }
                            Err(error) => return Err(error.into()),
                        },
                    };
                    for partition in partitions {
                        let planned = (*index, ordinal, partition.encode()?);
                        plan_handle.give(&plan_cap_set[0], planned);
                        ordinal += 1;
                    }

                    let (index, table) = (*index, Arc::clone(table));
                    let leader = leader.clone();
                    let count = mz_ore::task::spawn(|| "spanner-snapshot-count", async move {
                        let (schema, name) = (&table.schema_name, &table.name);
                        snapshot::count_rows(&leader, snapshot_ts, schema, name).await
                    });
                    counts.push(async move { (index, count.abort_on_drop().await) });
                }
                client = Some(leader);
            }

            *plan_cap_set = CapabilitySet::new();
            let mut shares: BTreeMap<usize, Vec<SnapshotPartition>> = BTreeMap::new();
            while let Some(event) = plan_input.next().await {
                let AsyncEvent::Data(_, planned) = event else {
                    continue;
                };
                for (index, _, partition) in planned {
                    let partition = SnapshotPartition::decode(&partition)?;
                    shares.entry(index).or_default().push(partition);
                }
            }
            for index in tables.keys() {
                if !shares.contains_key(index) {
                    data_caps[*index] = CapabilitySet::new();
                    metrics.snapshot_table_count.dec();
                }
            }

            let mut reads = None;
            if !shares.is_empty() {
                let client = match client {
                    Some(client) => client,
                    None => {
                        source
                            .connection
                            .connect(&config.config, InTask::Yes)
                            .await?
                    }
                };
                let shares = shares
                    .into_iter()
                    .map(|(index, partitions)| {
                        let (_, output) = tables[&index];
                        Share {
                            output_index: index,
                            desc: Arc::clone(&output.table),
                            decoder: Arc::clone(output.decoder.as_ref().expect("filtered above")),
                            partitions,
                        }
                    })
                    .collect();
                reads = Some(Reads::spawn(client, shares));
            } else {
                *rewind_cap_set = CapabilitySet::new();
            }

            let report_interval = SNAPSHOT_PROGRESS_REPORT_INTERVAL.get(config.config.config_set());
            let mut staged: BTreeMap<usize, u64> = BTreeMap::new();
            let mut last_report = Instant::now();
            let mut errored = BTreeSet::new();
            loop {
                let event = tokio::select! {
                    Some((index, count)) = counts.next(), if !counts.is_empty() => {
                        report_count(stats(index), index, count);
                        continue;
                    }
                    event = async { reads.as_mut().expect("checked").next().await },
                        if reads.is_some() => event,
                    else => break,
                };
                match event {
                    None => {
                        reads = None;
                        *rewind_cap_set = CapabilitySet::new();
                    }
                    Some(Err(error)) => return Err(error),
                    Some(Ok(ReadEvent::Rows(index, rows))) => {
                        let total = staged.entry(index).or_default();
                        let first = *total == 0;
                        *total += u64::cast_from(rows.len());
                        if errored.contains(&index) {
                            continue;
                        }
                        for message in rows {
                            let update = (message, MzOffset::minimum(), Diff::ONE);
                            data_outputs.give(index, &data_caps[index][0], update).await;
                        }
                        if first || last_report.elapsed() > report_interval {
                            last_report = Instant::now();
                            stats(index).set_snapshot_records_staged(staged[&index]);
                        }
                    }
                    Some(Ok(ReadEvent::Failed(index, error))) => {
                        tracing::warn!(%config.id, %error, "snapshot failed for good");
                        if errored.insert(index) {
                            let update = (Err(error.into()), MzOffset::minimum(), Diff::ONE);
                            data_outputs.give(index, &data_caps[index][0], update).await;
                        }
                    }
                    Some(Ok(ReadEvent::Done(index))) => {
                        let staged = staged.get(&index).copied().unwrap_or(0);
                        stats(index).set_snapshot_records_staged(staged);
                        metrics.snapshot_table_count.dec();
                        tracing::info!(
                            table = %tables[&index].1.table.qualified_name(), staged,
                            "timely-{} snapshot share complete", config.worker_id,
                        );
                        data_caps[index] = CapabilitySet::new();
                    }
                }
            }
            Ok(())
        }))
    });

    let errors = transient_errors.map(ReplicationError::Transient);

    (data_streams, rewinds, errors, button.press_on_drop())
}

fn report_count(
    stats: &crate::statistics::SourceStatistics,
    index: usize,
    count: Result<u64, SpannerError>,
) {
    match count {
        Ok(known) => stats.set_snapshot_records_known(known),
        Err(error) => tracing::warn!(output = index, %error, "cannot count the rows of a table"),
    }
}

/// Sorts an error of a table read into one that fails the export for good,
/// `Ok`, and one that another attempt may not meet.
fn definite(table: &str, error: SpannerError) -> Result<DefiniteError, SpannerError> {
    if error.is_definite() && !error.is_out_of_range() {
        Ok(DefiniteError::Snapshot {
            table: table.into(),
            cause: error.to_string(),
        })
    } else {
        Err(error)
    }
}

struct Share {
    output_index: usize,
    desc: Arc<SpannerTableDesc>,
    decoder: Arc<SpannerRowDecoder>,
    partitions: Vec<SnapshotPartition>,
}

/// What [`Reads`] yields, each for the output at the given index.
enum ReadEvent {
    Rows(usize, Vec<Message>),
    /// The share cannot be read. `Done` follows.
    Failed(usize, DefiniteError),
    Done(usize),
}

struct Reads {
    rx: mpsc::Receiver<Result<ReadEvent, TransientError>>,
    _task: AbortOnDropHandle<()>,
}

impl Reads {
    fn spawn(client: Client, shares: Vec<Share>) -> Self {
        // NOTE: The small bound slows the reads to the pace of the operator.
        let (tx, rx) = mpsc::channel(4);
        let task = mz_ore::task::spawn(|| "spanner-snapshot", async move {
            for share in shares {
                let index = share.output_index;
                let name = share.desc.qualified_name();
                let failed = match read(&client, &share, &tx).await {
                    Ok(Ok(())) => None,
                    Ok(Err(reason)) => Some(DefiniteError::IncompatibleSchemaChange {
                        table: name,
                        reason,
                    }),
                    Err(error) => match definite(&name, error) {
                        Ok(error) => Some(error),
                        Err(error) => {
                            let _ = tx.send(Err(error.into())).await;
                            return;
                        }
                    },
                };
                if let Some(error) = failed {
                    let _ = tx.send(Ok(ReadEvent::Failed(index, error))).await;
                }
                if tx.send(Ok(ReadEvent::Done(index))).await.is_err() {
                    return;
                }
            }
        });
        Reads {
            rx,
            _task: task.abort_on_drop(),
        }
    }

    /// `None` once every share is done. An error is the last event.
    async fn next(&mut self) -> Option<Result<ReadEvent, TransientError>> {
        self.rx.recv().await
    }
}

/// The inner error describes a column whose type changed.
async fn read(
    client: &Client,
    share: &Share,
    tx: &mpsc::Sender<Result<ReadEvent, TransientError>>,
) -> Result<Result<(), String>, SpannerError> {
    let Share {
        output_index,
        desc,
        decoder,
        partitions,
    } = share;

    let mut row = Row::default();
    let mut batch = Vec::with_capacity(BATCH_ROWS);
    let mut paused = false;
    for partition in partitions {
        let mut rows = partition.read(client).await?;
        if let Err(reason) = rows.check_columns(desc) {
            return Ok(Err(reason));
        }
        while let Some(values) = rows.next().await? {
            let decoded = decoder.decode_values(&values, &mut row);
            batch.push(message(decoded.map(|()| &row)));
            if batch.len() < BATCH_ROWS {
                continue;
            }
            let rows = std::mem::replace(&mut batch, Vec::with_capacity(BATCH_ROWS));
            let _ = tx.send(Ok(ReadEvent::Rows(*output_index, rows))).await;
            if !std::mem::replace(&mut paused, true) {
                snapshot_failpoint_pause("spanner_snapshot_pause", &desc.name).await;
            }
        }
    }
    if !batch.is_empty() {
        let _ = tx.send(Ok(ReadEvent::Rows(*output_index, batch))).await;
    }
    if !paused {
        snapshot_failpoint_pause("spanner_snapshot_pause", &desc.name).await;
    }
    Ok(Ok(()))
}

pub(super) fn message(row: Result<&Row, SpannerDecodeError>) -> Message {
    match row {
        Ok(row) => Ok(SourceMessage {
            key: Row::default(),
            value: row.clone(),
            metadata: Row::default(),
        }),
        // NOTE: The stream must word the error alike, see the module docs.
        Err(error) => Err(DataflowError::DecodeError(Box::new(DecodeError {
            kind: DecodeErrorKind::Text(error.to_string().into()),
            raw: vec![],
        }))),
    }
}
