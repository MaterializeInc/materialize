// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Reads the change stream of a Spanner source.
//!
//! One worker reads the stream for all exports. It reports `Running` once it
//! has connected. Reported when the dataflow starts, `Running` would show for
//! as long as each attempt to reach an unreachable Spanner takes. It starts
//! to read once the frontier of the rewinds is empty. A source without tables
//! still follows the stream, so that its frontier advances and a broken
//! stream shows in its status.
//!
//! An output rewinds until the stream has passed its snapshot timestamp. A
//! rewind retracts at the minimum timestamp, so the output stays there. Each
//! export has its own output, because with one output for all exports a table
//! that rewinds would hold the frontier of every other table at the minimum.
//! The snapshot is rewound to the table as of `initial_ts`, which holds the
//! changes up to then, so the reader skips them.
//!
//! A definite error goes to the outputs it affects, which take no more data.
//! An output whose decoder is an error takes it at the resume upper, because
//! an error below the resume upper would be lost. If the stream fails for
//! good, each output takes the error at the first time it can still change,
//! and the error output takes it too, as it affects the whole source.

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::sync::Arc;

use differential_dataflow::AsCollection;
use futures::StreamExt;
use mz_ore::cast::CastFrom;
use mz_ore::future::InTask;
use mz_repr::{Diff, GlobalId};
use mz_spanner_util::cdc::{ChangeStreamEvent, ChangeStreamReader, REQUIRED_VALUE_CAPTURE_TYPE};
use mz_spanner_util::inspect::strong_read_timestamp;
use mz_spanner_util::record::{DataChangeRecord, ModType};
use mz_spanner_util::timestamp::CommitTimestamp;
use mz_storage_types::sources::spanner::HEARTBEAT_INTERVAL;
use mz_storage_types::sources::{MzOffset, SpannerSourceConnection};
use mz_timely_util::builder_async::{
    Event as AsyncEvent, OperatorBuilder as AsyncOperatorBuilder, PressOnDropButton,
};
use timely::container::CapacityContainerBuilder;
use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::operators::vec::Map;
use timely::dataflow::operators::{CapabilitySet, Concat};
use timely::dataflow::{Scope, StreamVec};
use timely::progress::{Antichain, Timestamp};

use crate::healthcheck::{HealthStatusMessage, HealthStatusUpdate, StatusNamespace};
use crate::metrics::source::spanner::SpannerSourceMetrics;
use crate::source::RawSourceCreationConfig;
use crate::source::spanner::snapshot::{Message, Rewind, message};
use crate::source::spanner::{DefiniteError, ReplicationError, SourceOutputInfo, TransientError};
use crate::source::types::{SharedFuel, SignaledFuture, StackedCollection};

static REPL_READER: &str = "reader";

type DataOutputs = SharedFuel<MzOffset, CapacityContainerBuilder<Vec<(Message, MzOffset, Diff)>>>;

/// The collections are in the order of the source exports.
pub(crate) fn render<'scope>(
    scope: Scope<'scope, MzOffset>,
    config: RawSourceCreationConfig,
    outputs: BTreeMap<GlobalId, SourceOutputInfo>,
    source: SpannerSourceConnection,
    metrics: SpannerSourceMetrics,
    rewinds: StreamVec<'scope, MzOffset, Rewind>,
) -> (
    Vec<StackedCollection<'scope, MzOffset, Message>>,
    StreamVec<'scope, MzOffset, ReplicationError>,
    StreamVec<'scope, MzOffset, HealthStatusMessage>,
    PressOnDropButton,
) {
    let op_name = format!("SpannerReplicationReader({})", config.id);
    let mut builder = AsyncOperatorBuilder::new(op_name, scope);

    let export_count = config.source_exports.len();
    let mut data_outputs = Vec::with_capacity(export_count);
    let mut data_streams = Vec::with_capacity(export_count);
    for _ in 0..export_count {
        let (output, stream) = builder.new_output::<CapacityContainerBuilder<Vec<_>>>();
        data_outputs.push(output);
        data_streams.push(stream.as_collection());
    }

    let (definite_error_handle, definite_errors) =
        builder.new_output::<CapacityContainerBuilder<_>>();

    let (running_handle, running) = builder.new_output::<CapacityContainerBuilder<_>>();

    let reader_worker = u64::cast_from(config.responsible_worker(REPL_READER));
    let mut rewind_input =
        builder.new_disconnected_input(rewinds, Exchange::new(move |_| reader_worker));

    let (button, transient_errors) = builder.build_fallible(move |caps| {
        let busy_signal = Arc::clone(&config.busy_signal);
        Box::pin(SignaledFuture::new(busy_signal, async move {
            let (data_caps, caps) = caps.split_at_mut(export_count);
            let [definite_error_cap_set, running_cap_set]: &mut [_; 2] = caps.try_into().unwrap();
            let mut data_outputs = SharedFuel::new(data_outputs);

            if !config.responsible_for(REPL_READER) {
                return Ok::<_, TransientError>(());
            }

            let client = source
                .connection
                .connect(&config.config, InTask::Yes)
                .await?;
            for id in config
                .source_exports
                .keys()
                .copied()
                .map(Some)
                .chain([None])
            {
                let status = HealthStatusMessage {
                    id,
                    namespace: StatusNamespace::Spanner,
                    update: HealthStatusUpdate::Running,
                };
                running_handle.give(&running_cap_set[0], status);
            }
            running_cap_set.downgrade(Antichain::<MzOffset>::new());

            let mut errored = BTreeSet::new();
            for output in outputs.values() {
                if let Err(error) = &output.decoder {
                    if let Some(upper) = output.resume_upper {
                        let error = Err(error.clone().into());
                        give(
                            &mut data_outputs,
                            data_caps,
                            output,
                            error,
                            upper,
                            Diff::ONE,
                        )
                        .await;
                    }
                    errored.insert(output.output_index);
                }
            }

            let mut rewinds = BTreeMap::new();
            while let Some(event) = rewind_input.next().await {
                if let AsyncEvent::Data(_, data) = event {
                    for (index, snapshot_ts) in data {
                        rewinds.insert(index, CommitTimestamp::from(snapshot_ts));
                    }
                }
            }

            let live = |errored: &BTreeSet<usize>| {
                outputs
                    .values()
                    .filter(|o| !errored.contains(&o.output_index))
                    .collect::<Vec<_>>()
            };

            let start = match live(&errored).iter().filter_map(|o| o.stream_start()).min() {
                Some(start) => start,
                None => strong_read_timestamp(&client).await?,
            };
            tracing::info!(
                %config.id, %start, ?rewinds,
                "timely-{} replication starting", config.worker_id,
            );
            let heartbeat = HEARTBEAT_INTERVAL.get(config.config.config_set());
            let mut reader =
                ChangeStreamReader::new(client.clone(), &source.change_stream, start, heartbeat)?;

            let mut tables: BTreeMap<String, Vec<&SourceOutputInfo>> = BTreeMap::new();
            for output in outputs.values() {
                tables
                    .entry(output.table.qualified_name())
                    .or_default()
                    .push(output);
            }

            loop {
                match reader.next().await {
                    Err(error) if error.is_definite() => {
                        let error = DefiniteError::ChangeStream(error.to_string());
                        tracing::warn!(%config.id, %error, "replication failed for good");
                        for output in live(&errored) {
                            let Some(upper) = output.resume_upper else {
                                continue;
                            };
                            let time = upper.max(*data_caps[output.output_index][0].time());
                            let error = Err(error.clone().into());
                            give(&mut data_outputs, data_caps, output, error, time, Diff::ONE)
                                .await;
                        }
                        definite_error_handle.give(
                            &definite_error_cap_set[0],
                            ReplicationError::Definite(Rc::new(error)),
                        );
                        return Ok(());
                    }
                    Err(error) => return Err(error.into()),
                    Ok(ChangeStreamEvent::Progress(frontier)) => {
                        advance(data_caps, &mut rewinds, frontier);
                        metrics
                            .partitions
                            .set(u64::cast_from(reader.open_partitions()));
                    }
                    Ok(ChangeStreamEvent::Data(record)) => {
                        let mods = u64::cast_from(record.mods.len());
                        let Some(table_outputs) = tables.get(&record.table_name) else {
                            metrics.ignored.inc_by(mods);
                            continue;
                        };
                        match record.mod_type {
                            ModType::Insert => metrics.inserts.inc_by(mods),
                            ModType::Update => metrics.updates.inc_by(mods),
                            ModType::Delete => metrics.deletes.inc_by(mods),
                        }
                        for output in table_outputs {
                            if errored.contains(&output.output_index) {
                                continue;
                            }
                            let rewind = rewinds.get(&output.output_index).copied();
                            let result = handle_record(
                                &record,
                                output,
                                rewind,
                                &mut data_outputs,
                                data_caps,
                            )
                            .await;
                            if let Err(error) = result {
                                tracing::warn!(%config.id, %error, "output failed for good");
                                let time = MzOffset::from(record.commit_timestamp);
                                let error = Err(error.into());
                                give(&mut data_outputs, data_caps, output, error, time, Diff::ONE)
                                    .await;
                                errored.insert(output.output_index);
                            }
                        }
                    }
                }
            }
        }))
    });

    let error_stream = definite_errors.concat(transient_errors.map(ReplicationError::Transient));

    (data_streams, error_stream, running, button.press_on_drop())
}

/// Moves every output to `frontier`, except those that still rewind.
fn advance(
    data_caps: &mut [CapabilitySet<MzOffset>],
    rewinds: &mut BTreeMap<usize, CommitTimestamp>,
    frontier: CommitTimestamp,
) {
    rewinds.retain(|_, snapshot_ts| frontier <= *snapshot_ts);
    for (index, cap_set) in data_caps.iter_mut().enumerate() {
        if !rewinds.contains_key(&index) {
            cap_set.downgrade(Antichain::from_elem(MzOffset::from(frontier)));
        }
    }
}

async fn give(
    data_outputs: &mut DataOutputs,
    data_caps: &[CapabilitySet<MzOffset>],
    output: &SourceOutputInfo,
    message: Message,
    time: MzOffset,
    diff: Diff,
) {
    let cap = &data_caps[output.output_index][0];
    data_outputs
        .give(output.output_index, cap, (message, time, diff))
        .await;
}

/// `rewind` is the snapshot timestamp of an output whose snapshot may hold the
/// change already, and an error means the output cannot continue.
async fn handle_record(
    record: &DataChangeRecord,
    output: &SourceOutputInfo,
    rewind: Option<CommitTimestamp>,
    data_outputs: &mut DataOutputs,
    data_caps: &[CapabilitySet<MzOffset>],
) -> Result<(), DefiniteError> {
    let commit_ts = record.commit_timestamp;
    let time = MzOffset::from(commit_ts);
    let ingested = if output.needs_snapshot() {
        commit_ts <= output.initial_ts
    } else {
        output.resume_upper.is_none_or(|upper| time < upper)
    };
    if ingested {
        return Ok(());
    }

    let table = || output.table.qualified_name();
    if record.value_capture_type != REQUIRED_VALUE_CAPTURE_TYPE {
        return Err(DefiniteError::ValueCaptureType {
            found: record.value_capture_type.clone(),
            expected: REQUIRED_VALUE_CAPTURE_TYPE.into(),
        });
    }
    record.check_columns(&output.table).map_err(|reason| {
        DefiniteError::IncompatibleSchemaChange {
            table: table(),
            reason,
        }
    })?;

    let decoder = output.decoder.as_ref().map_err(Clone::clone)?;
    let mut updates = Vec::with_capacity(record.mods.len());
    record
        .decode_mods(decoder, |row, diff| {
            updates.push((message(row), Diff::from(diff)));
        })
        .map_err(|e| DefiniteError::MalformedRecord {
            table: table(),
            cause: e.to_string(),
        })?;

    let in_snapshot = rewind.is_some_and(|snapshot_ts| commit_ts <= snapshot_ts);
    for (message, diff) in updates {
        if in_snapshot {
            let rewound = MzOffset::minimum();
            give(
                data_outputs,
                data_caps,
                output,
                message.clone(),
                rewound,
                -diff,
            )
            .await;
        }
        give(data_outputs, data_caps, output, message, time, diff).await;
    }
    Ok(())
}
