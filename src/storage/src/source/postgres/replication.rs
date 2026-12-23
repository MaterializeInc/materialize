// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Renders the logical replication side of the [`PostgresSourceConnection`] ingestion dataflow.
//!
//! ```text
//!              o
//!              │rewind
//!              │requests
//!          ╭───┴────╮
//!          │exchange│ (collect all requests to one worker)
//!          ╰───┬────╯
//!           ┏━━v━━━━━━━━━━┓
//!           ┃ replication ┃ (single worker)
//!           ┃   reader    ┃
//!           ┗━┯━━━━━━━━┯━━┛
//!             │raw     │
//!             │data    │
//!        ╭────┴─────╮  │
//!        │distribute│  │ (distribute to all workers)
//!        ╰────┬─────╯  │
//! ┏━━━━━━━━━━━┷━┓      │
//! ┃ replication ┃      │ (parallel decode)
//! ┃   decoder   ┃      │
//! ┗━━━━━┯━━━━━━━┛      │
//!       │ replication  │ progress
//!       │ updates      │ output
//!       v              v
//! ```
//!
//! # Progress tracking
//!
//! In order to avoid causing excessive resource usage in the upstream server it's important to
//! track the LSN that we have successfully committed to persist and communicate that back to
//! PostgreSQL. Under normal operation this gauge of progress is provided by the presence of
//! transactions themselves. Since at a given LSN offset there can be only a single message, when a
//! transaction is received and processed we can infer that we have seen all the messages that are
//! not beyond `commit_lsn + 1`.
//!
//! Things are a bit more complicated in the absence of transactions though because even though we
//! don't receive any the server might very well be generating WAL records. This can happen if
//! there is a separate logical database performing writes (which is the case for RDS databases),
//! or, in servers running PostgreSQL version 15 or greater, the logical replication process
//! includes an optimization that omits empty transactions, which can happen if you're only
//! replicating a subset of the tables and there writes going to the other ones.
//!
//! If we fail to detect this situation and don't send LSN feedback in a timely manner the server
//! will be forced to keep around WAL data that can eventually lead to disk space exhaustion.
//!
//! In the absence of transactions the only available piece of information in the replication
//! stream are keepalive messages. Keepalive messages are documented[1] to contain the current end
//! of WAL on the server. That is a useless number when it comes to progress tracking because there
//! might be pending messages at LSNs between the last received commit_lsn and the current end of
//! WAL.
//!
//! Fortunately for us, the documentation for PrimaryKeepalive messages is wrong and it actually
//! contains the last *sent* LSN[2]. Here sent doesn't necessarily mean sent over the wire, but
//! sent to the upstream process that is handling producing the logical stream. Therefore, if we
//! receive a keepalive with a particular LSN we can be certain that there are no other replication
//! messages at previous LSNs, because they would have been already generated and received. We
//! therefore connect the keepalive messages directly to our capability.
//!
//! [1]: https://www.postgresql.org/docs/15/protocol-replication.html#PROTOCOL-REPLICATION-START-REPLICATION
//! [2]: https://www.postgresql.org/message-id/CAFPTHDZS9O9WG02EfayBd6oONzK%2BqfUxS6AbVLJ7W%2BKECza2gg%40mail.gmail.com

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::pin::pin;
use std::rc::Rc;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::LazyLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use differential_dataflow::AsCollection;
use futures::{FutureExt, Stream as AsyncStream, StreamExt, TryStreamExt};
use mz_dyncfg::ConfigSet;
use mz_ore::cast::CastFrom;
use mz_ore::future::InTask;
use mz_postgres_util::PostgresError;
use mz_postgres_util::{Client, Sql, execute, query_opt, simple_query_opt, sql};
use mz_repr::{Datum, DatumVec, Diff, GlobalId, Row};
use mz_storage_types::dyncfgs::PG_SCHEMA_VALIDATION_INTERVAL;
use mz_storage_types::dyncfgs::PG_SOURCE_VALIDATE_TIMELINE;
use mz_storage_types::dyncfgs::STORAGE_PERSIST_SINK_DESCRIPTION_LOOKAHEAD;
use mz_storage_types::errors::DataflowError;
use mz_storage_types::sources::SourceTimestamp;
use mz_storage_types::sources::{MzOffset, PostgresSourceConnection};
use mz_timely_util::builder_async::{
    AsyncOutputHandle, Event as AsyncEvent, OperatorBuilder as AsyncOperatorBuilder,
    PressOnDropButton,
};
use postgres_replication::LogicalReplicationStream;
use postgres_replication::protocol::{LogicalReplicationMessage, ReplicationMessage, TupleData};
use serde::{Deserialize, Serialize};
use timely::container::CapacityContainerBuilder;
use timely::dataflow::channels::pact::{Exchange, Pipeline};
use timely::dataflow::operators::Concat;
use timely::dataflow::operators::Operator;
use timely::dataflow::operators::core::Map;
use timely::dataflow::operators::{Capability, CapabilitySet};
use timely::dataflow::{Scope, StreamVec};
use timely::progress::Antichain;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::PgLsn;
use tracing::{error, trace};

use crate::metrics::source::postgres::PgSourceMetrics;
use crate::source::RawSourceCreationConfig;
use crate::source::postgres::verify_schema;
use crate::source::postgres::{DefiniteError, ReplicationError, SourceOutputInfo, TransientError};
use crate::source::probe;
use crate::source::types::{
    Probe, ResumeUppers, SharedFuel, SignaledFuture, SourceMessage, StackedCollection,
};

/// A logical replication message from the server.
type LogicalReplMsg = ReplicationMessage<LogicalReplicationMessage>;

/// A decoded row from a transaction with source information.
type DecodedRow = (u32, usize, Result<Row, DefiniteError>, Diff);

/// An event of a transaction read from the replication stream.
enum TransactionEvent {
    /// A change to the export at the row's output index.
    Update(DecodedRow),
    /// The export receives no further events.
    Seal(Seal),
}

/// A definite error that ends ingestion of the export at `output_index`.
struct Seal {
    output_index: usize,
    resume_upper: Antichain<MzOffset>,
    error: DefiniteError,
}

/// The data outputs of the replication reader, one per source export.
type DataOutputs = SharedFuel<
    MzOffset,
    CapacityContainerBuilder<Vec<(Result<Row, DataflowError>, MzOffset, Diff)>>,
>;

/// Postgres epoch is 2000-01-01T00:00:00Z
static PG_EPOCH: LazyLock<SystemTime> =
    LazyLock::new(|| UNIX_EPOCH + Duration::from_secs(946_684_800));

/// A request to rewind a snapshot taken at `snapshot_lsn` to the initial LSN captured at
/// purification. This is accomplished by emitting `(data, 0, -diff)` for all updates
/// `(data, lsn, diff)` whose `lsn <= snapshot_lsn` and that the output does not ignore (see
/// `SourceOutputInfo::ignores`). By convention the snapshot is always emitted at LSN 0.
/// ```text
/// LSN 0    confirmed_flush_lsn       initial_lsn                     snapshot_lsn
///     │                      │                 │                                │
///     │                      │ ignored by the  │◄──────── rewound ─────────────►│
///     │                      │ export          │                                │
///     │                      │                 │                                │
///     └──────────────── snapshot reflects all of these ─────────────────────────┘
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct RewindRequest {
    /// The output index that should be rewound.
    pub(crate) output_index: usize,
    /// The LSN that the snapshot was taken at.
    pub(crate) snapshot_lsn: MzOffset,
}

/// What the snapshot operator reports to the replication reader for each export it snapshots.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum SnapshotResult {
    /// The export can begin processing rewinds for the given export. This gets emitted at
    /// different points, depending on which mode the source is in: non-concurrent or concurrent
    /// (`STORAGE_PERSIST_SINK_DESCRIPTION_LOOKAHEAD` > 0).
    ///
    /// - In non-concurrent mode, the snapshot operator establishes a snapshot, verifies the table
    /// schema for the export, and snapshots the upstream table before emitting the rewind requests.
    ///
    /// - In concurrent mode, the snapshot operator establishes a snapshot and verifies the table
    /// schema for the export before emitting the rewind.
    ///
    /// The emission point is chosen in [`super::snapshot::render`].
    Rewind(RewindRequest),
    /// If the upstream table schema didn't match the export schema before the snapshot copy
    /// started, the snapshot operator emits a `Seal` and skips the snapshot. The replication
    /// operator emits the error at the minimum timestamp.
    Seal {
        output_index: usize,
        error: DefiniteError,
    },
}

/// Renders the replication dataflow. See the module documentation for more information.
pub(crate) fn render<'scope>(
    scope: Scope<'scope, MzOffset>,
    config: RawSourceCreationConfig,
    connection: PostgresSourceConnection,
    table_info: BTreeMap<u32, BTreeMap<usize, SourceOutputInfo>>,
    rewind_stream: StreamVec<'scope, MzOffset, SnapshotResult>,
    slot_ready_stream: StreamVec<'scope, MzOffset, Infallible>,
    committed_uppers: impl futures::Stream<Item = ResumeUppers<MzOffset>> + 'static,
    metrics: PgSourceMetrics,
) -> (
    Vec<StackedCollection<'scope, MzOffset, Result<SourceMessage, DataflowError>>>,
    StreamVec<'scope, MzOffset, Probe<MzOffset>>,
    StreamVec<'scope, MzOffset, ReplicationError>,
    PressOnDropButton,
) {
    let op_name = format!("ReplicationReader({})", config.id);
    let mut builder = AsyncOperatorBuilder::new(op_name, scope.clone());

    // Read at render time, matching the value the persist sink reads in the same dataflow build.
    // A read in the async body can observe an `UpdateConfiguration` sequenced after this dataflow's
    // creation and disagree with the sink because the `ConfigSet` is updated in place.
    // A nonzero lookahead is the switch, see `STORAGE_PERSIST_SINK_DESCRIPTION_LOOKAHEAD`.
    let concurrent_replication = !STORAGE_PERSIST_SINK_DESCRIPTION_LOOKAHEAD
        .get(config.config.config_set())
        .is_zero();

    let slot_reader = u64::cast_from(config.responsible_worker("slot"));
    // One data output port per source export, in output index order. With concurrent
    // replication enabled a port holds the minimum capability only while its export has a
    // pending rewind and advances with the stream otherwise. When disabled all ports are
    // managed in lockstep and hold the minimum until every rewind resolves, so every export
    // observes the same frontier.
    let export_count = config.source_exports.len();
    let mut data_outputs = Vec::with_capacity(export_count);
    let mut data_streams = Vec::with_capacity(export_count);
    for _ in 0..export_count {
        let (output, stream) = builder.new_output::<CapacityContainerBuilder<Vec<_>>>();
        data_outputs.push(output);
        data_streams.push(stream);
    }
    let (definite_error_handle, definite_errors) =
        builder.new_output::<CapacityContainerBuilder<_>>();
    let (probe_output, probe_stream) = builder.new_output::<CapacityContainerBuilder<_>>();

    let mut rewind_input =
        builder.new_disconnected_input(rewind_stream, Exchange::new(move |_| slot_reader));
    let mut slot_ready_input = builder.new_disconnected_input(slot_ready_stream, Pipeline);
    let output_uppers = table_info
        .iter()
        .flat_map(|(_, outputs)| outputs.values().map(|o| o.resume_upper.clone()))
        .collect::<Vec<_>>();
    metrics.tables.set(u64::cast_from(output_uppers.len()));
    // Same values as output_uppers above (output_uppers is derived from source_resume_uppers), but it contains an additional
    // entry for the top-level source when legacy syntax is used.
    let resume_lsns: BTreeMap<GlobalId, MzOffset> = config
        .source_resume_uppers
        .iter()
        .filter_map(|(id, upper)| {
            let upper = Antichain::from_iter(upper.iter().map(MzOffset::decode_row));
            Some((*id, upper.into_option()?))
        })
        .collect();

    let reader_table_info = table_info.clone();
    let (button, transient_errors) = builder.build_fallible(move |caps| {
        let mut table_info = reader_table_info;
        let busy_signal = Arc::clone(&config.busy_signal);
        Box::pin(SignaledFuture::new(busy_signal, async move {
            let (id, worker_id) = (config.id, config.worker_id);
            let (data_cap_sets, caps) = caps.split_at_mut(export_count);
            let [definite_error_cap_set, probe_cap]: &mut [_; 2] = caps.try_into().unwrap();
            let mut data_outputs = SharedFuel::new(data_outputs);

            if !config.responsible_for("slot") {
                // Emit 0, to mark this worker as having started up correctly.
                for stat in config.statistics.values() {
                    stat.set_offset_known(0);
                    stat.set_offset_committed(0);
                }
                return Ok(());
            }

            // Determine the slot lsn.
            let connection_config = connection
                .connection
                .config(
                    &config.config.connection_context.secrets_reader,
                    &config.config,
                    InTask::Yes,
                )
                .await?;

            let slot = &connection.publication_details.slot;
            let replication_client = connection_config
                .connect_replication(&config.config.connection_context.ssh_tunnel_manager)
                .await?;

            let metadata_client = connection_config
                .connect(
                    "replication metadata",
                    &config.config.connection_context.ssh_tunnel_manager,
                )
                .await?;
            let metadata_client = Arc::new(metadata_client);

            while let Some(_) = slot_ready_input.next().await {
                // Wait for the slot to be created
            }

            // The slot is always created by the snapshot operator. If the slot doesn't exist,
            // when this check runs, this operator will return an error.
            let slot_metadata = super::fetch_slot_metadata(
                &*metadata_client,
                slot,
                mz_storage_types::dyncfgs::PG_FETCH_SLOT_RESUME_LSN_INTERVAL
                    .get(config.config.config_set()),
            )
            .await?;

            // We're the only application that should be using this replication
            // slot. The only way that there can be another connection using
            // this slot under normal operation is if there's a stale TCP
            // connection from a prior incarnation of the source holding on to
            // the slot. We don't want to wait for the WAL sender timeout and/or
            // TCP keepalives to time out that connection, because these values
            // are generally under the control of the DBA and may not time out
            // the connection for multiple minutes, or at all. Instead we just
            // force kill the connection that's using the slot.
            //
            // Note that there's a small risk that *we're* the zombie cluster
            // that should not be using the replication slot. Kubernetes cannot
            // 100% guarantee that only one cluster is alive at a time. However,
            // this situation should not last long, and the worst that can
            // happen is a bit of transient thrashing over ownership of the
            // replication slot.
            if let Some(active_pid) = slot_metadata.active_pid {
                tracing::warn!(
                    %id, %active_pid,
                    "replication slot already in use; will attempt to kill existing connection",
                );

                match execute(
                    &**metadata_client,
                    sql!("SELECT pg_terminate_backend($1)"),
                    &[&active_pid],
                )
                .await
                {
                    Ok(_) => {
                        tracing::info!(
                            "successfully killed existing connection; \
                            starting replication is likely to succeed"
                        );
                        // Note that `pg_terminate_backend` does not wait for
                        // the termination of the targeted connection to
                        // complete. We may try to start replication before the
                        // targeted connection has cleaned up its state. That's
                        // okay. If that happens we'll just try again from the
                        // top via the suspend-and-restart flow.
                    }
                    Err(e) => {
                        tracing::warn!(
                            %e,
                            "failed to kill existing replication connection; \
                            replication will likely fail to start"
                        );
                        // Continue on anyway, just in case the replication slot
                        // is actually available. Maybe PostgreSQL has some
                        // staleness when it reports `active_pid`, for example.
                    }
                }
            }

            // The overall resumption point for this source is the minimum of the resumption points
            // contributed by each of the outputs.
            let resume_lsn = output_uppers
                .iter()
                .flat_map(|f| f.elements())
                .map(|&lsn| {
                    // An output is either an output that has never had data committed to it or one
                    // that has and needs to resume. We differentiate between the two by checking
                    // whether an output wishes to "resume" from the minimum timestamp. In that case
                    // its contribution to the overal resumption point is the earliest point available
                    // in the slot. This information would normally be something that the storage
                    // controller figures out in the form of an as-of frontier, but at the moment the
                    // storage controller does not have visibility into what the replication slot is
                    // doing.
                    if lsn == MzOffset::from(0) {
                        slot_metadata.confirmed_flush_lsn
                    } else {
                        lsn
                    }
                })
                .min();
            let Some(resume_lsn) = resume_lsn else {
                std::future::pending::<()>().await;
                return Ok(());
            };
            // If we don't set "offset_committed" now, it'll be stuck at 0 (the default value)
            // until we finish processing the table snapshot. If the snapshot is large, that could be a long time.
            // This confuses the ingestion lag calculation in the UI, causing it to yield erroneously high values.
            for (id, stat) in config.statistics.iter() {
                let lsn = resume_lsns
                    .get(id)
                    .map_or(resume_lsn, |lsn| (*lsn).max(resume_lsn));
                stat.set_offset_committed(lsn.offset);
            }
            tracing::info!(
                %id,
                "timely-{worker_id} replication reader started lsn={resume_lsn}, \
                    waiting for snapshot to complete"
            );

            // Emitting an initial probe before we start waiting for rewinds ensures that we will
            // have a timestamp binding in the remap collection while the snapshot is processed.
            // This is important because otherwise the snapshot updates would need to be buffered
            // in the reclock operator, instead of being spilled to S3 in the persist sink.
            //
            // Note that we need to fetch the probe LSN _after_ having created the replication
            // slot, to make sure the fetched LSN will be included in the replication stream.
            let probe_ts = (config.now_fn)().into();
            let max_lsn = mz_postgres_util::fetch_max_lsn(
                &*metadata_client,
                connection.publication_details.get_is_physical_replica(),
            )
            .await?;
            let probe = Probe {
                probe_ts,
                upstream_frontier: Antichain::from_elem(MzOffset::from(max_lsn)),
            };
            probe_output.give(&probe_cap[0], probe);

            let mut rewinds = BTreeMap::new();
            while let Some(event) = rewind_input.next().await {
                if let AsyncEvent::Data(_, data) = event {
                    for result in data {
                        let req = match result {
                            SnapshotResult::Rewind(req) => req,
                            SnapshotResult::Seal {
                                output_index,
                                error,
                            } => {
                                let info = table_info
                                    .values_mut()
                                    .find_map(|outputs| outputs.remove(&output_index))
                                    .expect("snapshotted exports have table info");
                                let seal = Seal {
                                    output_index,
                                    resume_upper: info.resume_upper,
                                    error,
                                };
                                // Nothing was copied, so the error takes the place of the
                                // snapshot at the minimum.
                                seal_export(
                                    &mut data_outputs,
                                    &mut data_cap_sets[output_index],
                                    seal,
                                    MzOffset::from(0),
                                )
                                .await;
                                continue;
                            }
                        };
                        if resume_lsn > req.snapshot_lsn + 1 {
                            let err = DefiniteError::SlotCompactedPastResumePoint(
                                req.snapshot_lsn + 1,
                                resume_lsn,
                            );
                            // If the replication stream cannot be obtained from the resume point there is nothing
                            // else to do. These errors are not retractable.
                            for outputs in table_info.values() {
                                for output_index in outputs.keys() {
                                    // We pick `u64::MAX` as the LSN which will (in practice) never conflict
                                    // any previously revealed portions of the TVC.
                                    let update = (
                                        Err(DataflowError::from(err.clone())),
                                        MzOffset::from(u64::MAX),
                                        Diff::ONE,
                                    );
                                    data_outputs
                                        .give(
                                            *output_index,
                                            &data_cap_sets[*output_index][0],
                                            update,
                                        )
                                        .await;
                                }
                            }
                            definite_error_handle.give(
                                &definite_error_cap_set[0],
                                ReplicationError::Definite(Rc::new(err)),
                            );
                            return Ok(());
                        }
                        rewinds.insert(req.output_index, req);
                    }
                }
            }
            trace!(%id, "timely-{worker_id} pending rewinds {rewinds:?}");

            let mut committed_uppers = pin!(committed_uppers);

            let stream_result = raw_stream(
                &config,
                &connection,
                replication_client,
                Arc::clone(&metadata_client),
                resume_lsn,
                committed_uppers.as_mut(),
                &probe_output,
                &probe_cap[0],
            )
            .await?;

            let stream = match stream_result {
                Ok(stream) => stream,
                Err(err) => {
                    // If the replication stream cannot be obtained in a definite way there is
                    // nothing else to do. These errors are not retractable.
                    for outputs in table_info.values() {
                        for output_index in outputs.keys() {
                            // We pick `u64::MAX` as the LSN which will (in practice) never conflict
                            // any previously revealed portions of the TVC.
                            let update = (
                                Err(DataflowError::from(err.clone())),
                                MzOffset::from(u64::MAX),
                                Diff::ONE,
                            );
                            data_outputs
                                .give(*output_index, &data_cap_sets[*output_index][0], update)
                                .await;
                        }
                    }

                    definite_error_handle.give(
                        &definite_error_cap_set[0],
                        ReplicationError::Definite(Rc::new(err)),
                    );
                    return Ok(());
                }
            };
            let mut stream = pin!(stream.peekable());

            // Run the periodic schema validation on a separate task using a separate client,
            // to prevent it from blocking the replication reading progress.
            let ssh_tunnel_manager = &config.config.connection_context.ssh_tunnel_manager;
            let client = connection_config
                .connect("schema validation", ssh_tunnel_manager)
                .await?;
            let mut schema_errors = spawn_schema_validator(
                client,
                &config,
                connection.publication.clone(),
                table_info.clone(),
                connection.publication_details.get_is_physical_replica(),
            );

            // Instead of downgrading the capability for every transaction we process we only do it
            // if we're about to yield, which is checked at the bottom of the loop. This avoids
            // creating excessive progress tracking traffic when there are multiple small
            // transactions ready to go.
            let mut data_upper = resume_lsn;
            while let Some(event) = stream.as_mut().next().await {
                use LogicalReplicationMessage::*;
                use ReplicationMessage::*;
                match event {
                    Ok(XLogData(data)) => match data.data() {
                        Begin(begin) => {
                            let commit_lsn = MzOffset::from(begin.final_lsn());

                            let mut tx = pin!(extract_transaction(
                                stream.by_ref(),
                                &*metadata_client,
                                commit_lsn,
                                &mut table_info,
                                &metrics,
                                &connection.publication,
                            ));

                            trace!(
                                %id,
                                "timely-{worker_id} extracting transaction \
                                    at {commit_lsn}"
                            );
                            assert!(
                                data_upper <= commit_lsn,
                                "new_upper={data_upper} tx_lsn={commit_lsn}",
                            );
                            data_upper = commit_lsn + 1;
                            while let Some(event) = tx.try_next().await? {
                                let (output_index, event, diff) = match event {
                                    TransactionEvent::Update((_oid, output_index, event, diff)) => {
                                        (output_index, event, diff)
                                    }
                                    TransactionEvent::Seal(seal) => {
                                        // If the error occurred before the snapshot LSN, the rewind
                                        // won't be able to reconstruct a correct view of the
                                        // snapshot. For this case, the seal happens at the minimum
                                        // FromTime rather than emitting a retraction for the error
                                        // followed by emission at a later timestamp.
                                        //
                                        // NOTE: the snapshot continues to run. There is no channel
                                        // back to that operator. This is inefficient, but doesn't
                                        // affect correctness.
                                        let rewound = rewinds
                                            .get(&seal.output_index)
                                            .is_some_and(|req| commit_lsn <= req.snapshot_lsn);
                                        let time = if rewound {
                                            MzOffset::from(0)
                                        } else {
                                            commit_lsn
                                        };
                                        let cap_set = &mut data_cap_sets[seal.output_index];
                                        seal_export(&mut data_outputs, cap_set, seal, time).await;
                                        continue;
                                    }
                                };
                                let event: Result<_, DataflowError> = event.map_err(Into::into);
                                if let Some(req) = rewinds.get(&output_index) {
                                    if commit_lsn <= req.snapshot_lsn {
                                        let update = (event.clone(), MzOffset::from(0), -diff);
                                        data_outputs
                                            .give(
                                                output_index,
                                                &data_cap_sets[output_index][0],
                                                update,
                                            )
                                            .await;
                                    }
                                }
                                let update = (event, commit_lsn, diff);
                                data_outputs
                                    .give(output_index, &data_cap_sets[output_index][0], update)
                                    .await;
                            }
                        }
                        _ => return Err(TransientError::BareTransactionEvent),
                    },
                    Ok(PrimaryKeepAlive(keepalive)) => {
                        trace!( %id,
                            "timely-{worker_id} received keepalive lsn={}",
                            keepalive.wal_end()
                        );

                        // Take the opportunity to report any schema validation errors.
                        while let Ok(error) = schema_errors.try_recv() {
                            use SchemaValidationError::*;
                            match error {
                                Postgres(PostgresError::PublicationMissing(publication)) => {
                                    let err = DefiniteError::PublicationDropped(publication);
                                    for outputs in table_info.values() {
                                        for output_index in outputs.keys() {
                                            let update = (
                                                Err(DataflowError::from(err.clone())),
                                                data_cap_sets[*output_index][0].time().clone(),
                                                Diff::ONE,
                                            );
                                            data_outputs
                                                .give(
                                                    *output_index,
                                                    &data_cap_sets[*output_index][0],
                                                    update,
                                                )
                                                .await;
                                        }
                                    }
                                    definite_error_handle.give(
                                        &definite_error_cap_set[0],
                                        ReplicationError::Definite(Rc::new(err)),
                                    );
                                    return Ok(());
                                }
                                Postgres(pg_error) => Err(TransientError::from(pg_error))?,
                                PhysicalReplicaChanged { expected, actual } => {
                                    // The upstream is no longer the kind of node the
                                    // source was created against (e.g. a physical
                                    // replica was promoted to a primary). Logical
                                    // decoding cannot safely continue, so stall with a
                                    // definite, non-retryable error.
                                    let err =
                                        DefiniteError::InvalidPhysicalReplica { expected, actual };
                                    for outputs in table_info.values() {
                                        for output_index in outputs.keys() {
                                            let update = (
                                                Err(DataflowError::from(err.clone())),
                                                // We don't have a clean way to align on when the replica changed so jump straight to u64::MAX to avoid conflicts.
                                                MzOffset::from(u64::MAX),
                                                Diff::ONE,
                                            );
                                            data_outputs
                                                .give(
                                                    *output_index,
                                                    &data_cap_sets[*output_index][0],
                                                    update,
                                                )
                                                .await;
                                        }
                                    }
                                    definite_error_handle.give(
                                        &definite_error_cap_set[0],
                                        ReplicationError::Definite(Rc::new(err)),
                                    );
                                    return Ok(());
                                }
                                Schema {
                                    oid,
                                    output_index,
                                    error,
                                } => {
                                    let table = table_info.get_mut(&oid).unwrap();
                                    let Some(info) = table.remove(&output_index) else {
                                        continue;
                                    };
                                    let seal = Seal {
                                        output_index,
                                        resume_upper: info.resume_upper,
                                        error,
                                    };

                                    let cap_set = &mut data_cap_sets[output_index];
                                    let time = *cap_set[0].time();
                                    seal_export(&mut data_outputs, cap_set, seal, time).await;
                                }
                            }
                        }
                        data_upper = std::cmp::max(data_upper, keepalive.wal_end().into());
                    }
                    Ok(_) => return Err(TransientError::UnknownReplicationMessage),
                    Err(err) => return Err(err),
                }

                let will_yield = stream.as_mut().peek().now_or_never().is_none();
                if will_yield {
                    trace!(%id, "timely-{worker_id} yielding at lsn={data_upper}");
                    rewinds.retain(|_, req| data_upper <= req.snapshot_lsn);
                    let unsealed = data_cap_sets
                        .iter_mut()
                        .enumerate()
                        .filter(|(_, cap_set)| !cap_set.is_empty());
                    // A port with a pending rewind must stay at the minimum capability since
                    // negated rewind data for its export is emitted at offset 0.
                    if concurrent_replication {
                        // Every other port advances with the stream, so exports that need no
                        // rewind make progress while a snapshot runs.
                        for (output_index, cap_set) in unsealed {
                            if !rewinds.contains_key(&output_index) {
                                cap_set.downgrade([&data_upper]);
                            }
                        }
                    } else if rewinds.is_empty() {
                        for (_, cap_set) in unsealed {
                            cap_set.downgrade([&data_upper]);
                        }
                    }
                }
            }
            // We never expect the replication stream to gracefully end
            Err(TransientError::ReplicationEOF)
        }))
    });

    // We now process the slot updates and apply the cast expressions, with one decode operator
    // per export.
    let mut output_info = BTreeMap::new();
    for outputs in table_info.into_values() {
        for (output_index, info) in outputs {
            output_info.insert(output_index, info);
        }
    }
    let mut replication_updates = Vec::with_capacity(data_streams.len());
    let peers = u64::cast_from(scope.peers());
    let record = Rc::new(Cell::new(0_u64));
    for (output_index, data_stream) in data_streams.into_iter().enumerate() {
        let info = output_info.get(&output_index).cloned();
        let mut final_row = Row::default();
        let mut datum_vec = DatumVec::new();

        // Round robin on 1000-records basis to avoid creating tiny containers when there are a
        // small number of updates and a large number of workers. The counter is shared by every
        // export's exchange so rotation follows total volume.
        let record = Rc::clone(&record);
        let round_robin = Exchange::new(move |_| {
            let n = record.get();
            record.set(n.wrapping_add(1));
            (n / 1000) % peers
        });
        let updates = data_stream
            .unary(
                round_robin,
                &format!("PgCastReplicationRows({output_index})"),
                |_, _| {
                    move |input, output| {
                        input.for_each_stamp(|time, data| {
                            let mut session = output.session(&time);
                            for (event, time, diff) in data.flat_map(|data| data.drain(..)) {
                                let info = info
                                    .as_ref()
                                    .expect("only exports with output info receive data");
                                let event = event.and_then(|row| {
                                    let datums = datum_vec.borrow_with(&row);
                                    super::cast_row(&info.casts, &datums, &mut final_row)?;
                                    Ok(SourceMessage {
                                        key: Row::default(),
                                        value: final_row.clone(),
                                        metadata: Row::default(),
                                    })
                                });
                                session.give((event, time, diff));
                            }
                        });
                    }
                },
            )
            .as_collection();
        replication_updates.push(updates);
    }

    let errors = definite_errors.concat(transient_errors.map(ReplicationError::from));

    (
        replication_updates,
        probe_stream,
        errors,
        button.press_on_drop(),
    )
}

/// Emits the error of `seal` at `time` as the final update of its export and drops the export's
/// capabilities.
///
/// The export's upper advances to the empty frontier once the error is reclocked, which persists
/// that its ingestion has ended. A restarted dataflow excludes exports with an empty upper. One
/// that resumed from its last upper instead would miss every upstream change since the error.
///
/// `time` must be bound by remap while other exports keep running, so it cannot be a placeholder
/// like `u64::MAX`. Reclock defers an update until remap binds its time and only then drops the
/// export's capability.
async fn seal_export(
    data_outputs: &mut DataOutputs,
    cap_set: &mut CapabilitySet<MzOffset>,
    seal: Seal,
    time: MzOffset,
) {
    let Seal {
        output_index,
        resume_upper,
        error,
    } = seal;
    // The stream resumes at the least upper of all exports, so it replays changes this export
    // already committed. The persist sink drops updates below the export's resume upper as
    // written, and an error dropped there would leave the export sealed without it.
    let time = resume_upper
        .as_option()
        .map_or(time, |upper| std::cmp::max(time, *upper));
    let update = (Err(error.into()), time, Diff::ONE);
    data_outputs.give(output_index, &cap_set[0], update).await;
    *cap_set = CapabilitySet::new();
}

/// Produces the logical replication stream while taking care of regularly sending standby
/// keepalive messages with the provided `uppers` stream.
///
/// The returned stream will contain all transactions that whose commit LSN is beyond `resume_lsn`.
async fn raw_stream<'a>(
    config: &'a RawSourceCreationConfig,
    connection: &'a PostgresSourceConnection,
    replication_client: Client,
    metadata_client: Arc<Client>,
    resume_lsn: MzOffset,
    uppers: impl futures::Stream<Item = ResumeUppers<MzOffset>> + 'a,
    probe_output: &'a AsyncOutputHandle<MzOffset, CapacityContainerBuilder<Vec<Probe<MzOffset>>>>,
    probe_cap: &'a Capability<MzOffset>,
) -> Result<
    Result<impl AsyncStream<Item = Result<LogicalReplMsg, TransientError>> + 'a, DefiniteError>,
    TransientError,
> {
    let slot = &connection.publication_details.slot;
    let publication = &connection.publication;
    let is_physical_replica = connection.publication_details.get_is_physical_replica();

    if let Err(err) = ensure_replication_prerequisites(
        &metadata_client,
        &replication_client,
        connection,
        config.config.config_set(),
    )
    .await?
    {
        return Ok(Err(err));
    }

    // How often a proactive standby status update message should be sent to the server.
    //
    // The upstream will periodically request status updates by setting the keepalive's reply field
    // value to 1. However, we cannot rely on these messages arriving on time. For example, when
    // the upstream is sending a big transaction its keepalive messages are queued and can be
    // delayed arbitrarily.
    //
    // See: <https://www.postgresql.org/message-id/CAMsr+YE2dSfHVr7iEv1GSPZihitWX-PMkD9QALEGcTYa+sdsgg@mail.gmail.com>
    //
    // For this reason we query the server's timeout value and proactively send a keepalive at
    // twice the frequency to have a healthy margin from the deadline.
    //
    // Note: We must use the metadata client here which is NOT in replication mode. Some Aurora
    // Postgres versions disallow SHOW commands from within replication connection.
    // See: https://github.com/readysettech/readyset/discussions/28#discussioncomment-4405671
    let row = simple_query_opt(&*metadata_client, sql!("SHOW wal_sender_timeout;"))
        .await?
        .unwrap();
    let wal_sender_timeout = match row.get("wal_sender_timeout") {
        // When this parameter is zero the timeout mechanism is disabled
        Some("0") => None,
        Some(value) => Some(
            mz_repr::adt::interval::Interval::from_str(value)
                .unwrap()
                .duration()
                .unwrap(),
        ),
        None => panic!("ubiquitous parameter missing"),
    };

    // This interval controls the cadence at which we send back status updates and, crucially,
    // request PrimaryKeepAlive messages. PrimaryKeepAlive messages drive the frontier forward in
    // the absence of data updates and we don't want a large `wal_sender_timeout` value to slow us
    // down. For this reason the feedback interval is set to one second, or less if the
    // wal_sender_timeout is less than 2 seconds.
    let feedback_interval = match wal_sender_timeout {
        Some(t) => std::cmp::min(Duration::from_secs(1), t.checked_div(2).unwrap()),
        None => Duration::from_secs(1),
    };

    let mut feedback_timer = tokio::time::interval(feedback_interval);
    // 'Delay' ensures we always tick at least 'feedback_interval'.
    feedback_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    // Postgres will return all transactions that commit *at or after* after the provided LSN,
    // following the timely upper semantics.
    let lsn = PgLsn::from(resume_lsn.offset);
    let query = sql!(
        "START_REPLICATION SLOT {} LOGICAL {} (\"proto_version\" '1', \"publication_names\" {})",
        Sql::ident(slot),
        Sql::raw_unchecked(lsn.to_string()),
        Sql::literal(publication)
    );
    let copy_stream = match replication_client.copy_both_simple(query.as_str()).await {
        Ok(copy_stream) => copy_stream,
        Err(err) if err.code() == Some(&SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE) => {
            let slot_metadata = super::fetch_slot_metadata(
                &*metadata_client,
                slot,
                mz_storage_types::dyncfgs::PG_FETCH_SLOT_RESUME_LSN_INTERVAL
                    .get(config.config.config_set()),
            )
            .await?;
            return Ok(Err(DefiniteError::InvalidReplicationSlot {
                reason: slot_metadata.invalidation_reason,
            }));
        }
        Err(err) => return Err(err.into()),
    };

    // According to the documentation [1] we must check that the slot LSN matches our
    // expectations otherwise we risk getting silently fast-forwarded to a future LSN. In order
    // to avoid a TOCTOU issue we must do this check after starting the replication stream. We
    // cannot use the replication client to do that because it's already in CopyBoth mode.
    // [1] https://www.postgresql.org/docs/15/protocol-replication.html#PROTOCOL-REPLICATION-START-REPLICATION-SLOT-LOGICAL
    let slot_metadata = super::fetch_slot_metadata(
        &*metadata_client,
        slot,
        mz_storage_types::dyncfgs::PG_FETCH_SLOT_RESUME_LSN_INTERVAL
            .get(config.config.config_set()),
    )
    .await?;
    let min_resume_lsn = slot_metadata.confirmed_flush_lsn;
    tracing::info!(
        %config.id,
        "started replication using backend PID={:?}. wal_sender_timeout={:?}",
        slot_metadata.active_pid, wal_sender_timeout
    );

    let (probe_tx, mut probe_rx) = watch::channel(None);
    let timestamp_interval = config.timestamp_interval;
    let now_fn = config.now_fn.clone();
    let max_lsn_task_handle =
        mz_ore::task::spawn(|| format!("pg_current_wal_lsn:{}", config.id), async move {
            let mut probe_ticker = probe::Ticker::new(move || timestamp_interval, now_fn);

            while !probe_tx.is_closed() {
                let probe_ts = probe_ticker.tick().await;
                let probe_or_err =
                    mz_postgres_util::fetch_max_lsn(&*metadata_client, is_physical_replica)
                        .await
                        .map(|lsn| Probe {
                            probe_ts,
                            upstream_frontier: Antichain::from_elem(MzOffset::from(lsn)),
                        });
                let _ = probe_tx.send(Some(probe_or_err));
            }
        })
        .abort_on_drop();

    let stream = async_stream::try_stream!({
        // Ensure we don't pre-drop the task
        let _max_lsn_task_handle = max_lsn_task_handle;

        // ensure we don't drop the replication client!
        let _replication_client = replication_client;

        let mut uppers = pin!(uppers);
        let mut last_committed_upper = resume_lsn;

        let mut stream = pin!(LogicalReplicationStream::new(copy_stream));

        if !(resume_lsn == MzOffset::from(0) || min_resume_lsn <= resume_lsn) {
            let err = TransientError::OvercompactedReplicationSlot {
                available_lsn: min_resume_lsn,
                requested_lsn: resume_lsn,
            };
            error!("timely-{} ({}) {err}", config.worker_id, config.id);
            Err(err)?;
        }

        loop {
            tokio::select! {
                Some(next_message) = stream.next() => match next_message {
                    Ok(ReplicationMessage::XLogData(data)) => {
                        yield ReplicationMessage::XLogData(data);
                        Ok(())
                    }
                    Ok(ReplicationMessage::PrimaryKeepAlive(keepalive)) => {
                        yield ReplicationMessage::PrimaryKeepAlive(keepalive);
                        Ok(())
                    }
                    Err(err) => Err(err.into()),
                    _ => Err(TransientError::UnknownReplicationMessage),
                },
                _ = feedback_timer.tick() => {
                    let ts: i64 = PG_EPOCH.elapsed().unwrap().as_micros().try_into().unwrap();
                    let lsn = PgLsn::from(last_committed_upper.offset);
                    trace!("timely-{} ({}) sending keepalive {lsn:?}", config.worker_id, config.id);
                    // Postgres only sends PrimaryKeepAlive messages when *it* wants a reply, which
                    // happens when out status update is late. Since we send them proactively this
                    // may never happen. It is therefore *crucial* that we set the last parameter
                    // (the reply flag) to 1 here. This will cause the upstream server to send us a
                    // PrimaryKeepAlive message promptly which will give us frontier advancement
                    // information in the absence of data updates.
                    let res = stream.as_mut().standby_status_update(lsn, lsn, lsn, ts, 1).await;
                    res.map_err(|e| e.into())
                },
                Some(uppers) = uppers.next() => {
                    if let Some(lsn) = uppers.source.as_ref().and_then(|upper| upper.as_option()) {
                        if last_committed_upper < *lsn {
                            last_committed_upper = *lsn;
                        }
                    }
                    // `offset_committed` was seeded with `resume_lsn`, so never report below it.
                    for (id, upper) in &uppers.exports {
                        let stat = config.statistics.get(id);
                        if let (Some(lsn), Some(stat)) = (upper.as_option(), stat) {
                            stat.set_offset_committed(std::cmp::max(*lsn, resume_lsn).offset);
                        }
                    }
                    Ok(())
                },
                Ok(()) = probe_rx.changed() => match &*probe_rx.borrow() {
                    Some(Ok(probe)) => {
                        if let Some(offset_known) = probe.upstream_frontier.as_option() {
                            for stat in config.statistics.values() {
                                stat.set_offset_known(offset_known.offset);
                            }
                        }
                        probe_output.give(probe_cap, probe);
                        Ok(())
                    },
                    Some(Err(err)) => Err(anyhow::anyhow!("{err}").into()),
                    None => Ok(()),
                },
                else => return
            }?;
        }
    });
    Ok(Ok(stream))
}

/// The outputs of relation `rel` that a message committed at `commit_lsn` applies to.
fn outputs_at(
    table_info: &BTreeMap<u32, BTreeMap<usize, SourceOutputInfo>>,
    rel: u32,
    commit_lsn: MzOffset,
) -> impl Iterator<Item = (&usize, &SourceOutputInfo)> {
    table_info
        .get(&rel)
        .into_iter()
        .flatten()
        .filter(move |(_, info)| !info.ignores(commit_lsn))
}

/// Removes the outputs of relation `rel` that cannot read a row committed at `commit_lsn`,
/// because the latest Relation message lacks one of their columns, and returns their seals.
fn seal_unreadable_outputs(
    table_info: &mut BTreeMap<u32, BTreeMap<usize, SourceOutputInfo>>,
    rel: u32,
    commit_lsn: MzOffset,
) -> Vec<Seal> {
    let mut seals = Vec::new();
    if let Some(outputs) = table_info.get_mut(&rel) {
        outputs.retain(|output_index, info| {
            let Some(Err(missing)) = &info.projection else {
                return true;
            };
            if info.ignores(commit_lsn) {
                return true;
            }
            seals.push(Seal {
                output_index: *output_index,
                resume_upper: info.resume_upper.clone(),
                error: DefiniteError::ColumnsNotReplicated {
                    namespace: info.desc.namespace.clone(),
                    name: info.desc.name.clone(),
                    columns: missing.clone(),
                },
            });
            false
        });
    }
    seals
}

/// Extracts a single transaction from the replication stream delimited by a BEGIN and COMMIT
/// message. The BEGIN message must have already been consumed from the stream before calling this
/// function.
fn extract_transaction<'a>(
    stream: impl AsyncStream<Item = Result<LogicalReplMsg, TransientError>> + 'a,
    metadata_client: &'a Client,
    commit_lsn: MzOffset,
    table_info: &'a mut BTreeMap<u32, BTreeMap<usize, SourceOutputInfo>>,
    metrics: &'a PgSourceMetrics,
    publication: &'a str,
) -> impl AsyncStream<Item = Result<TransactionEvent, TransientError>> + 'a {
    use LogicalReplicationMessage::*;
    let mut row = Row::default();
    async_stream::try_stream!({
        let mut stream = pin!(stream);
        metrics.transactions.inc();
        metrics.lsn.set(commit_lsn.offset);
        while let Some(event) = stream.try_next().await? {
            // We can ignore keepalive messages while processing a transaction because the
            // commit_lsn will drive progress.
            let message = match event {
                ReplicationMessage::XLogData(data) => data.into_data(),
                ReplicationMessage::PrimaryKeepAlive(_) => {
                    metrics.ignored.inc();
                    continue;
                }
                _ => Err(TransientError::UnknownReplicationMessage)?,
            };
            metrics.total.inc();
            // This has to precede decoding. The row arms below panic on an output that has no
            // projection.
            let row_rel = match &message {
                Insert(body) => Some(body.rel_id()),
                Update(body) => Some(body.rel_id()),
                Delete(body) => Some(body.rel_id()),
                _ => None,
            };
            if let Some(rel) = row_rel {
                for seal in seal_unreadable_outputs(table_info, rel, commit_lsn) {
                    yield TransactionEvent::Seal(seal);
                }
            }
            match message {
                Insert(body) if !table_info.contains_key(&body.rel_id()) => metrics.ignored.inc(),
                Update(body) if !table_info.contains_key(&body.rel_id()) => metrics.ignored.inc(),
                Delete(body) if !table_info.contains_key(&body.rel_id()) => metrics.ignored.inc(),
                Relation(body) if !table_info.contains_key(&body.rel_id()) => metrics.ignored.inc(),
                Insert(body) => {
                    metrics.inserts.inc();
                    let rel = body.rel_id();
                    for (output, info) in outputs_at(table_info, rel, commit_lsn) {
                        let tuple_data = body.tuple().tuple_data();
                        let Some(Ok(ref projection)) = info.projection else {
                            panic!("missing projection for {rel}");
                        };
                        let datums = projection.iter().map(|idx| &tuple_data[*idx]);
                        let row = unpack_tuple(datums, &mut row);
                        yield TransactionEvent::Update((rel, *output, row, Diff::ONE));
                    }
                }
                Update(body) => match body.old_tuple() {
                    Some(old_tuple) => {
                        metrics.updates.inc();
                        let new_tuple = body.new_tuple();
                        let rel = body.rel_id();
                        for (output, info) in outputs_at(table_info, rel, commit_lsn) {
                            let Some(Ok(ref projection)) = info.projection else {
                                panic!("missing projection for {rel}");
                            };
                            let old_tuple =
                                projection.iter().map(|idx| &old_tuple.tuple_data()[*idx]);
                            // If the new tuple contains unchanged toast values we reference the old ones
                            let new_tuple = std::iter::zip(
                                projection.iter().map(|idx| &new_tuple.tuple_data()[*idx]),
                                old_tuple.clone(),
                            )
                            .map(|(new, old)| match new {
                                TupleData::UnchangedToast => old,
                                _ => new,
                            });
                            let old_row = unpack_tuple(old_tuple, &mut row);
                            let new_row = unpack_tuple(new_tuple, &mut row);

                            yield TransactionEvent::Update((
                                rel,
                                *output,
                                old_row,
                                Diff::MINUS_ONE,
                            ));
                            yield TransactionEvent::Update((rel, *output, new_row, Diff::ONE));
                        }
                    }
                    None => {
                        let rel = body.rel_id();
                        for (output, _) in outputs_at(table_info, rel, commit_lsn) {
                            yield TransactionEvent::Update((
                                rel,
                                *output,
                                Err(DefiniteError::DefaultReplicaIdentity),
                                Diff::ONE,
                            ));
                        }
                    }
                },
                Delete(body) => match body.old_tuple() {
                    Some(old_tuple) => {
                        metrics.deletes.inc();
                        let rel = body.rel_id();
                        for (output, info) in outputs_at(table_info, rel, commit_lsn) {
                            let Some(Ok(ref projection)) = info.projection else {
                                panic!("missing projection for {rel}");
                            };
                            let datums = projection.iter().map(|idx| &old_tuple.tuple_data()[*idx]);
                            let row = unpack_tuple(datums, &mut row);
                            yield TransactionEvent::Update((rel, *output, row, Diff::MINUS_ONE));
                        }
                    }
                    None => {
                        let rel = body.rel_id();
                        for (output, _) in outputs_at(table_info, rel, commit_lsn) {
                            yield TransactionEvent::Update((
                                rel,
                                *output,
                                Err(DefiniteError::DefaultReplicaIdentity),
                                Diff::ONE,
                            ));
                        }
                    }
                },
                Relation(body) => {
                    let rel_id = body.rel_id();
                    if let Some(outputs) = table_info.get_mut(&body.rel_id()) {
                        // Because the replication stream doesn't include columns' attnums, we need
                        // to check the current local schema against the current remote schema to
                        // ensure e.g. we haven't received a schema update with the same terminal
                        // column name which is actually a different column.
                        let upstream_info = mz_postgres_util::publication_info(
                            metadata_client,
                            publication,
                            Some(&[rel_id]),
                        )
                        .await?;

                        let mut schema_errors = vec![];

                        outputs.retain(|output_index, info| {
                            match verify_schema(rel_id, info, &upstream_info) {
                                Ok(()) => true,
                                Err(error) => {
                                    schema_errors.push(TransactionEvent::Seal(Seal {
                                        output_index: *output_index,
                                        resume_upper: info.resume_upper.clone(),
                                        error,
                                    }));
                                    false
                                }
                            }
                        });
                        // Recalculate projection vector for the retained valid outputs. Here we
                        // must use the column names in the RelationBody message and not the
                        // upstream_info obtained above, since that one represents the current
                        // schema upstream which may be many versions head of the one we're about
                        // to receive after this Relation message.
                        let column_positions: BTreeMap<_, _> = body
                            .columns()
                            .iter()
                            .enumerate()
                            .map(|(idx, col)| (col.name().unwrap(), idx))
                            .collect();
                        for info in outputs.values_mut() {
                            // A missing column is not an error yet. This message may describe a
                            // schema from before the output was created. The schema or
                            // publication change that made the column appear invalidates the
                            // upstream's relation cache, so another Relation message arrives
                            // ahead of the first row the output reads. If a row arrives first,
                            // `seal_unreadable_outputs` ends the output.
                            let mut projection = vec![];
                            let mut missing = vec![];
                            for col in &info.desc.columns {
                                match column_positions.get(&*col.name) {
                                    Some(position) => projection.push(*position),
                                    None => missing.push(col.name.clone()),
                                }
                            }
                            info.projection = Some(if missing.is_empty() {
                                Ok(projection)
                            } else {
                                Err(missing)
                            });
                        }
                        for schema_error in schema_errors {
                            yield schema_error;
                        }
                    }
                }
                Truncate(body) => {
                    for &rel_id in body.rel_ids() {
                        if let Some(outputs) = table_info.get_mut(&rel_id) {
                            let mut ignored = BTreeMap::new();
                            for (output, info) in std::mem::take(outputs) {
                                if info.ignores(commit_lsn) {
                                    ignored.insert(output, info);
                                    continue;
                                }
                                yield TransactionEvent::Seal(Seal {
                                    output_index: output,
                                    resume_upper: info.resume_upper,
                                    error: DefiniteError::TableTruncated,
                                });
                            }
                            *outputs = ignored;
                        }
                    }
                }
                Commit(body) => {
                    if commit_lsn != body.commit_lsn().into() {
                        Err(TransientError::InvalidTransaction)?
                    }
                    return;
                }
                // TODO: We should handle origin messages and emit an error as they indicate that
                // the upstream performed a point in time restore so all bets are off about the
                // continuity of the stream.
                Origin(_) | Type(_) => metrics.ignored.inc(),
                Begin(_) => Err(TransientError::NestedTransaction)?,
                // The enum is marked as non_exhaustive. Better to be conservative
                _ => Err(TransientError::UnknownLogicalReplicationMessage)?,
            }
        }
        Err(TransientError::ReplicationEOF)?;
    })
}

/// Unpacks an iterator of TupleData into a list of nullable bytes or an error if this can't be
/// done.
#[inline]
fn unpack_tuple<'a, I>(tuple_data: I, row: &mut Row) -> Result<Row, DefiniteError>
where
    I: IntoIterator<Item = &'a TupleData>,
    I::IntoIter: ExactSizeIterator,
{
    let iter = tuple_data.into_iter();
    let mut packer = row.packer();
    for data in iter {
        let datum = match data {
            TupleData::Text(bytes) => super::decode_utf8_text(bytes)?,
            TupleData::Null => Datum::Null,
            TupleData::UnchangedToast => return Err(DefiniteError::MissingToast),
            TupleData::Binary(_) => return Err(DefiniteError::UnexpectedBinaryData),
        };
        packer.push(datum);
    }
    Ok(row.clone())
}

/// Ensures the upstream still meets the conditions the replication stream depends on. Once
/// violated, these conditions stay violated. It returns an outer transient error in case of
/// connection issues and an inner definite error for the first violated condition.
pub(super) async fn ensure_replication_prerequisites(
    metadata_client: &Client,
    replication_client: &Client,
    connection: &PostgresSourceConnection,
    config_set: &ConfigSet,
) -> Result<Result<(), DefiniteError>, TransientError> {
    if let Err(err) = ensure_publication_exists(metadata_client, &connection.publication).await? {
        return Ok(Err(err));
    }

    // This runs before the timeline ID check on purpose. Promoting a physical replica to a primary
    // both flips pg_is_in_recovery() and switches the timeline, so either check could fire. Running
    // this one first means a promotion always surfaces as the specific InvalidPhysicalReplica error
    // (rather than the more generic timeline mismatch), which is the clearer signal for an operator.
    let is_physical_replica = connection.publication_details.get_is_physical_replica();
    if let Err(err) = ensure_physical_replica(metadata_client, is_physical_replica).await? {
        return Ok(Err(err));
    }

    // Sources created before the timeline ID was recorded have none to check against.
    if let Some(expected_timeline_id) = &connection.publication_details.timeline_id {
        if let Err(err) =
            ensure_replication_timeline_id(replication_client, expected_timeline_id, config_set)
                .await?
        {
            return Ok(Err(err));
        }
    }

    Ok(Ok(()))
}

/// Ensures the publication exists on the server. It returns an outer transient error in case of
/// connection issues and an inner definite error if the publication is dropped.
async fn ensure_publication_exists(
    client: &Client,
    publication: &str,
) -> Result<Result<(), DefiniteError>, TransientError> {
    // Figure out the last written LSN and then add one to convert it into an upper.
    let result = query_opt(
        &**client,
        sql!("SELECT 1 FROM pg_publication WHERE pubname = $1;"),
        &[&publication],
    )
    .await?;
    match result {
        Some(_) => Ok(Ok(())),
        None => Ok(Err(DefiniteError::PublicationDropped(
            publication.to_owned(),
        ))),
    }
}

/// Ensure the active replication timeline_id matches the one we expect such that we can safely
/// resume replication. It returns an outer transient error in case of
/// connection issues and an inner definite error if the timeline id does not match.
async fn ensure_replication_timeline_id(
    replication_client: &Client,
    expected_timeline_id: &u64,
    config_set: &ConfigSet,
) -> Result<Result<(), DefiniteError>, TransientError> {
    let timeline_id = mz_postgres_util::get_replication_timeline_id(replication_client).await?;
    if timeline_id == *expected_timeline_id {
        Ok(Ok(()))
    } else {
        if PG_SOURCE_VALIDATE_TIMELINE.get(config_set) {
            Ok(Err(DefiniteError::InvalidTimelineId {
                expected: *expected_timeline_id,
                actual: timeline_id,
            }))
        } else {
            tracing::warn!(
                "Timeline ID mismatch ignored: expected={expected_timeline_id} actual={timeline_id}"
            );
            Ok(Ok(()))
        }
    }
}

async fn ensure_physical_replica(
    metadata_client: &Client,
    expected_is_physical_replica: bool,
) -> Result<Result<(), DefiniteError>, TransientError> {
    let is_physical_replica = mz_postgres_util::get_is_in_recovery(metadata_client).await?;
    if is_physical_replica == expected_is_physical_replica {
        Ok(Ok(()))
    } else {
        Ok(Err(DefiniteError::InvalidPhysicalReplica {
            expected: expected_is_physical_replica,
            actual: is_physical_replica,
        }))
    }
}

enum SchemaValidationError {
    Postgres(PostgresError),
    Schema {
        oid: u32,
        output_index: usize,
        error: DefiniteError,
    },
    /// The upstream's physical-replica status changed out from under us (e.g. a
    /// physical replica was promoted to a primary). `expected` is the status the
    /// source was created against; `actual` is what the upstream reports now.
    PhysicalReplicaChanged {
        expected: bool,
        actual: bool,
    },
}

impl SchemaValidationError {
    /// The `(oid, output_index)` of the one output this error ends, or `None`
    /// if it ends the whole source.
    fn output(&self) -> Option<(u32, usize)> {
        match self {
            Self::Schema {
                oid, output_index, ..
            } => Some((*oid, *output_index)),
            Self::Postgres(_) | Self::PhysicalReplicaChanged { .. } => None,
        }
    }
}

fn spawn_schema_validator(
    client: Client,
    config: &RawSourceCreationConfig,
    publication: String,
    table_info: BTreeMap<u32, BTreeMap<usize, SourceOutputInfo>>,
    is_physical_replica: bool,
) -> mpsc::UnboundedReceiver<SchemaValidationError> {
    let (tx, rx) = mpsc::unbounded_channel();
    let source_id = config.id;
    let config_set = Arc::clone(config.config.config_set());

    mz_ore::task::spawn(
        || format!("schema-validator:{}", source_id),
        run_schema_validator(
            tx,
            move || PG_SCHEMA_VALIDATION_INTERVAL.get(&config_set),
            async move || {
                validate_schemas(
                    source_id,
                    &client,
                    &publication,
                    &table_info,
                    is_physical_replica,
                )
                .await
            },
        ),
    );

    rx
}

/// Runs `validate` once per `interval` and sends each failure to `tx` once.
///
/// Stops after the first failure that ends the whole source, or once the
/// receiver is dropped.
async fn run_schema_validator(
    tx: mpsc::UnboundedSender<SchemaValidationError>,
    interval: impl Fn() -> Duration,
    mut validate: impl AsyncFnMut() -> Vec<SchemaValidationError>,
) {
    // The replication loop drains `tx` only when the replication stream yields
    // a keepalive, so while the stream is silent every send stays queued.
    // Sending each failure once bounds the queue by the number of outputs plus
    // one.
    let mut reported = BTreeSet::new();
    while !tx.is_closed() {
        let validation_start = Instant::now();
        for error in validate().await {
            match error.output() {
                Some(output) => {
                    if reported.insert(output) {
                        let _ = tx.send(error);
                    }
                }
                None => {
                    let _ = tx.send(error);
                    return;
                }
            }
        }
        let wait = interval().saturating_sub(validation_start.elapsed());
        tokio::time::sleep(wait).await;
    }
}

/// Validates the upstream against the source's expectations once.
async fn validate_schemas(
    source_id: GlobalId,
    client: &Client,
    publication: &str,
    table_info: &BTreeMap<u32, BTreeMap<usize, SourceOutputInfo>>,
    is_physical_replica: bool,
) -> Vec<SchemaValidationError> {
    trace!(%source_id, "validating schemas");
    let mut errors = Vec::new();

    // Detect a physical replica being promoted to a primary (or vice
    // versa) while the stream is live. The startup check in raw_stream
    // only catches this across a restart, so we re-check periodically
    // here to surface a definite error proactively.
    match mz_postgres_util::get_is_in_recovery(&**client).await {
        Ok(actual) if actual != is_physical_replica => {
            errors.push(SchemaValidationError::PhysicalReplicaChanged {
                expected: is_physical_replica,
                actual,
            });
        }
        Ok(_) => {}
        Err(error) => {
            errors.push(SchemaValidationError::Postgres(error));
            return errors;
        }
    }

    let upstream_info = match mz_postgres_util::publication_info(
        &**client,
        publication,
        Some(&table_info.keys().copied().collect::<Vec<_>>()),
    )
    .await
    {
        Ok(info) => info,
        Err(error) => {
            errors.push(SchemaValidationError::Postgres(error));
            return errors;
        }
    };

    for (&oid, outputs) in table_info.iter() {
        for (&output_index, info) in outputs {
            if let Err(error) = verify_schema(oid, info, &upstream_info) {
                trace!(
                    %source_id,
                    "schema of output index {output_index} for oid {oid} invalid",
                );
                errors.push(SchemaValidationError::Schema {
                    oid,
                    output_index,
                    error,
                });
            } else {
                trace!(
                    %source_id,
                    "schema of output index {output_index} for oid {oid} valid",
                );
            }
        }
    }
    errors
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use mz_postgres_util::desc::PostgresTableDesc;

    use super::*;

    fn output(projection: Result<Vec<usize>, Vec<String>>, initial_lsn: u64) -> SourceOutputInfo {
        SourceOutputInfo {
            desc: PostgresTableDesc {
                oid: 1,
                namespace: "public".into(),
                name: "t".into(),
                columns: vec![],
                keys: BTreeSet::new(),
            },
            projection: Some(projection),
            casts: vec![],
            resume_upper: Antichain::from_elem(MzOffset::from(0)),
            export_id: GlobalId::User(1),
            initial_lsn: MzOffset::from(initial_lsn),
        }
    }

    #[mz_ore::test]
    fn unreadable_outputs_are_sealed_once_they_read_a_row() {
        let outputs = BTreeMap::from([
            (0, output(Ok(vec![0]), 0)),
            (1, output(Err(vec!["b".into()]), 0)),
            (2, output(Err(vec!["b".into(), "c\"d".into()]), 10)),
        ]);
        let mut table_info = BTreeMap::from([(1, outputs)]);

        let seals = seal_unreadable_outputs(&mut table_info, 2, MzOffset::from(5));
        assert!(seals.is_empty(), "sealed an output of another relation");

        // Output 2 ignores rows below LSN 10, so only output 1 has to read this one.
        let seals = seal_unreadable_outputs(&mut table_info, 1, MzOffset::from(5));
        let [seal] = &seals[..] else {
            panic!("expected one seal, got {}", seals.len());
        };
        assert_eq!(seal.output_index, 1);
        assert_eq!(
            seal.error.to_string(),
            "column \"b\" of table public.t is missing from the replication stream"
        );
        assert_eq!(table_info[&1].keys().collect::<Vec<_>>(), [&0, &2]);

        let seals = seal_unreadable_outputs(&mut table_info, 1, MzOffset::from(10));
        let [seal] = &seals[..] else {
            panic!("expected one seal, got {}", seals.len());
        };
        assert_eq!(seal.output_index, 2);
        assert_eq!(
            seal.error.to_string(),
            "columns \"b\", \"c\\\"d\" of table public.t are missing from the replication stream"
        );
        let hint = seal.error.hint().expect("the error names its recovery");
        assert!(
            hint.contains(
                "CREATE TABLE v2.\"t\"\n  FROM SOURCE <source> (REFERENCE \"public\".\"t\");"
            ),
            "{hint}"
        );
        assert!(
            hint.contains("WITH (EXCLUDE COLUMNS (\"b\", \"c\"\"d\"))"),
            "{hint}"
        );
        assert_eq!(table_info[&1].keys().collect::<Vec<_>>(), [&0]);
    }

    fn connection_error() -> SchemaValidationError {
        SchemaValidationError::Postgres(PostgresError::Generic(anyhow::anyhow!(
            "connection closed"
        )))
    }

    #[mz_ore::test(tokio::test(start_paused = true))]
    async fn schema_validator_stops_after_source_error() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let rounds = Cell::new(0);
        let validator = run_schema_validator(
            tx,
            || Duration::from_secs(15),
            async || {
                rounds.set(rounds.get() + 1);
                assert!(rounds.get() <= 10, "validator retries without waiting");
                vec![connection_error()]
            },
        );
        let _ = tokio::time::timeout(Duration::from_secs(59), validator).await;
        assert_eq!(rounds.get(), 1);
        assert!(matches!(
            rx.try_recv(),
            Ok(SchemaValidationError::Postgres(_))
        ));
        assert!(rx.try_recv().is_err(), "only one error is queued");
    }

    #[mz_ore::test(tokio::test(start_paused = true))]
    async fn schema_validator_reports_each_output_once() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let rounds = Cell::new(0);
        let validator = run_schema_validator(
            tx,
            || Duration::from_secs(15),
            async || {
                rounds.set(rounds.get() + 1);
                // The table leaves the publication, comes back, and leaves again,
                // all before the replication loop drains the queue.
                if rounds.get() % 2 == 1 {
                    vec![SchemaValidationError::Schema {
                        oid: 1,
                        output_index: 0,
                        error: DefiniteError::TableDropped,
                    }]
                } else {
                    Vec::new()
                }
            },
        );
        let _ = tokio::time::timeout(Duration::from_secs(59), validator).await;
        assert_eq!(rounds.get(), 4);
        assert!(matches!(
            rx.try_recv(),
            Ok(SchemaValidationError::Schema {
                oid: 1,
                output_index: 0,
                error: DefiniteError::TableDropped,
            })
        ));
        assert!(rx.try_recv().is_err(), "the output is reported once");
    }
}
