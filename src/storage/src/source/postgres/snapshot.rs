// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Renders the table snapshot side of the [`PostgresSourceConnection`] ingestion dataflow.
//!
//! # Snapshot reading
//!
//! Depending on the resumption LSNs the table reader decides which tables need to be snapshotted.
//! Each table is partitioned across all workers using PostgreSQL's `ctid` (tuple identifier)
//! column, which identifies the physical location of each row. This allows parallel snapshotting
//! of large tables across all available workers.
//!
//! There are a few subtle points about this operation, described in the following sections.
//!
//! ## Consistent LSN point for snapshot transactions
//!
//! Given that all our ingestion is based on correctly timestamping updates with the LSN they
//! happened at it is important that we run the `COPY` query at a specific LSN point that is
//! relatable with the LSN numbers we receive from the replication stream. Such point does not
//! necessarily exist for a normal SQL transaction. To achieve this we must force postgres to
//! produce a consistent point and let us know of the LSN number of that by creating a replication
//! slot as the first statement in a transaction.
//!
//! This is a temporary dummy slot that is only used to put our snapshot transaction on a
//! consistent LSN point. Unfortunately no lighterweight method exists for doing this. See this
//! [postgres thread] for more details.
//!
//! One might wonder why we don't use the actual real slot to provide us with the snapshot point
//! which would automatically be at the correct LSN. The answer is that it's possible that we crash
//! and restart after having already created the slot but before having finished the snapshot. In
//! that case the restarting process will have lost its opportunity to run queries at the slot's
//! consistent point as that opportunity only exists in the ephemeral transaction that created the
//! slot and that is long gone. Additionally there are good reasons of why we'd like to move the
//! slot creation much earlier, e.g during purification, in which case the slot will always be
//! pre-created.
//!
//! [postgres thread]: https://www.postgresql.org/message-id/flat/CAMN0T-vzzNy6TV1Jvh4xzNQdAvCLBQK_kh6_U7kAXgGU3ZFg-Q%40mail.gmail.com
//!
//! ## Reusing the consistent point among all workers
//!
//! Creating replication slots is potentially expensive so the code makes is such that all workers
//! cooperate and reuse one consistent snapshot among them. In order to do so we make use the
//! "export transaction" feature of postgres. This feature allows one SQL session to create an
//! identifier for the transaction (a string identifier) it is currently in, which can be used by
//! other sessions to enter the same "snapshot".
//!
//! We accomplish this by picking one worker at random to function as the transaction leader. The
//! transaction leader is responsible for starting a SQL session, creating a temporary replication
//! slot in a transaction, exporting the transaction id, and broadcasting the transaction
//! information to all other workers via a broadcasted feedback edge.
//!
//! During this phase the follower workers are simply waiting to hear on the feedback edge,
//! effectively synchronizing with the leader. Once all workers have received the snapshot
//! information they can all start to perform their assigned COPY queries.
//!
//! The leader and follower steps described above are accomplished by the [`export_snapshot`] and
//! [`use_snapshot`] functions respectively.
//!
//! ## Coordinated transaction COMMIT
//!
//! When follower workers are done with snapshotting they commit their transaction, close their
//! session, and then drop their snapshot feedback capability. When the leader worker is done with
//! snapshotting it drops its snapshot feedback capability and waits until it observes the
//! snapshot input advancing to the empty frontier. This allows the leader to COMMIT its
//! transaction last, which is the transaction that exported the snapshot.
//!
//! It's unclear if this is strictly necessary, but having the frontiers made it easy enough that I
//! added the synchronization.
//!
//! ## Snapshot rewinding
//!
//! Ingestion dataflows must produce definite data, including the snapshot. What this means
//! practically is that whenever we deem it necessary to snapshot a table we must do so at the same
//! LSN. However, the method for running a transaction described above doesn't let us choose the
//! LSN, it could be an LSN in the future chosen by PostgresSQL while it creates the temporary
//! replication slot.
//!
//! The definition of differential collections states that a collection at some time `t_snapshot`
//! is defined to be the accumulation of all updates that happen at `t <= t_snapshot`, where `<=`
//! is the partial order. In this case we are faced with the problem of knowing the state of a
//! table at `t_snapshot` but actually wanting to know the snapshot at `t_slot <= t_snapshot`.
//!
//! From the definition we can see that the snapshot at `t_slot` is related to the snapshot at
//! `t_snapshot` with the following equations:
//!
//!```text
//! sum(update: t <= t_snapshot) = sum(update: t <= t_slot) + sum(update: t_slot <= t <= t_snapshot)
//!                                         |
//!                                         V
//! sum(update: t <= t_slot) = sum(update: t <= snapshot) - sum(update: t_slot <= t <= t_snapshot)
//! ```
//!
//! Therefore, if we manage to recover the `sum(update: t_slot <= t <= t_snapshot)` term we will be
//! able to "rewind" the snapshot we obtained at `t_snapshot` to `t_slot` by emitting all updates
//! that happen between these two points with their diffs negated.
//!
//! It turns out that this term is exactly what the main replication slot provides us with and we
//! can rewind snapshot at arbitrary points! In order to do this the snapshot dataflow emits rewind
//! requests to the replication reader which informs it that a certain range of updates must be
//! emitted at LSN 0 (by convention) with their diffs negated. These negated diffs are consolidated
//! with the diffs taken at `t_snapshot` that were also emitted at LSN 0 (by convention) and we end
//! up with a TVC that at LSN 0 contains the snapshot at `t_slot`.
//!
//! # Parallel table snapshotting with ctid ranges
//!
//! Each table is partitioned across workers using PostgreSQL's `ctid` column. The `ctid` is a
//! tuple identifier of the form `(block_number, tuple_index)` that represents the physical
//! location of a row on disk. By partitioning the ctid range, each worker can independently
//! fetch a portion of the table.
//!
//! The partitioning works as follows:
//! 1. The snapshot leader queries `pg_class.relpages` to estimate the number of blocks for each
//!    table. This is much faster than querying `max(ctid)` which would require a sequential scan.
//! 2. The leader broadcasts the block count estimates along with the snapshot transaction ID
//!    to all workers, ensuring all workers use consistent estimates for partitioning.
//! 3. Each worker calculates its assigned block range and fetches rows using a `COPY` query
//!    with a `SELECT` that filters by `ctid >= start AND ctid < end`.
//! 4. The last worker uses an open-ended range (`ctid >= start`) to capture any rows beyond
//!    the estimated block count (handles cases where statistics are stale or table has grown).
//!
//! This approach efficiently parallelizes large table snapshots while maintaining the benefits
//! of the `COPY` protocol for bulk data transfer.
//!
//! ## PostgreSQL version requirements
//!
//! Ctid range scans are only efficient on PostgreSQL >= 14 due to TID range scan optimizations
//! introduced in that version. For older PostgreSQL versions, the snapshot falls back to the
//! single-worker-per-table mode where each table is assigned to one worker based on consistent
//! hashing. This is implemented by having the leader broadcast all-zero block counts when
//! PostgreSQL version < 14.
//!
//! # Snapshot decoding
//!
//! Each worker fetches its ctid range directly and decodes the COPY stream locally.
//!
//! ```text
//!                 ╭──────────────────╮
//!    ┏━━━━━━━━━━━━v━┓                │ exported
//!    ┃    table     ┃   ╭─────────╮  │ snapshot id
//!    ┃   readers    ┠─>─┤broadcast├──╯
//!    ┃  (parallel)  ┃   ╰─────────╯
//!    ┗━┯━━━━━━━━━━┯━┛
//!   raw│          │
//!  COPY│          │
//!  data│          │
//! ┏━━━━┷━━━━┓     │
//! ┃  COPY   ┃     │
//! ┃ decoder ┃     │
//! ┗━━━━┯━━━━┛     │
//!      │ snapshot │rewind
//!      │ updates  │requests
//!      v          v
//! ```

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use anyhow::bail;
use bytes::Bytes;
use differential_dataflow::AsCollection;
use futures::{StreamExt as _, TryStreamExt};
use mz_ore::cast::CastFrom;
use mz_ore::future::InTask;
use mz_postgres_util::desc::PostgresTableDesc;
use mz_postgres_util::schemas::get_pg_major_version;
use mz_postgres_util::{Client, Config, PostgresError, Sql, simple_query, simple_query_opt, sql};
use mz_repr::{Datum, DatumVec, Diff, Row};
use mz_storage_types::connections::ConnectionContext;
use mz_storage_types::dyncfgs::{
    PG_FETCH_SLOT_RESUME_LSN_INTERVAL, PG_SOURCE_REPLICATION_SLOT_CREATION_TIMEOUT,
    STORAGE_PERSIST_SINK_DESCRIPTION_LOOKAHEAD,
};
use mz_storage_types::errors::DataflowError;
use mz_storage_types::parameters::PgSourceSnapshotConfig;
use mz_storage_types::sources::{MzOffset, PostgresSourceConnection};
use mz_timely_util::builder_async::{
    Event as AsyncEvent, OperatorBuilder as AsyncOperatorBuilder, PressOnDropButton,
};
use timely::container::CapacityContainerBuilder;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::core::Map;
use timely::dataflow::operators::vec::Broadcast;
use timely::dataflow::operators::{
    Capability, CapabilitySet, Concat, ConnectLoop, Feedback, Operator,
};
use timely::dataflow::{Scope, StreamVec};
use timely::progress::Timestamp;
use tokio_postgres::types::{Oid, PgLsn};
use tracing::trace;

use crate::metrics::source::postgres::PgSnapshotMetrics;
use crate::source::RawSourceCreationConfig;
use crate::source::postgres::replication::{
    RewindRequest, SnapshotResult, ensure_replication_prerequisites,
};
use crate::source::postgres::{
    DefiniteError, ReplicationError, SourceOutputInfo, TransientError, verify_schema,
};
use crate::source::types::{SharedFuel, SignaledFuture, SourceMessage, StackedCollection};
use crate::statistics::SourceStatistics;

/// Information broadcasted from the snapshot leader to all workers.
/// This includes the transaction snapshot ID, LSN, and estimated block counts for each table.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct SnapshotInfo {
    /// The exported transaction snapshot identifier.
    snapshot_id: String,
    /// The LSN at which the snapshot was taken.
    snapshot_lsn: MzOffset,
    /// Estimated number of blocks (pages) for each table, keyed by OID.
    /// This is derived from `pg_class.relpages` and used to partition ctid ranges.
    table_block_counts: BTreeMap<u32, u64>,
    /// The `pg_class.relkind` of each table, keyed by OID. Tables missing upstream have no entry.
    table_kinds: BTreeMap<u32, char>,
    /// The current upstream schema of each table.
    upstream_info: BTreeMap<u32, PostgresTableDesc>,
}

/// Represents a ctid range that a worker should snapshot.
/// The range is [start_block, end_block) where end_block is optional (None means unbounded).
#[derive(Debug)]
struct CtidRange {
    /// The starting block number (inclusive).
    start_block: u64,
    /// The ending block number (exclusive). None means unbounded (open-ended range).
    end_block: Option<u64>,
}

/// Calculate the ctid range for a given worker based on estimated block count.
///
/// The table is partitioned by block number across all workers. Each worker gets a contiguous
/// range of blocks. The last worker gets an open-ended range to handle any rows beyond the
/// estimated block count.
///
/// When `estimated_blocks` is 0 (either because statistics are unavailable, the table appears
/// empty, or PostgreSQL version < 14 doesn't support ctid range scans), the table is assigned
/// to a single worker determined by `config.responsible_for(oid)` and that worker scans the
/// full table.
///
/// Returns None if this worker has no work to do.
fn worker_ctid_range(
    config: &RawSourceCreationConfig,
    estimated_blocks: u64,
    oid: u32,
) -> Option<CtidRange> {
    // If estimated_blocks is 0, fall back to single-worker mode for this table.
    // This handles:
    // - PostgreSQL < 14 (ctid range scans not supported)
    // - Tables that appear empty in statistics
    // - Tables with stale/missing statistics
    // The responsible worker scans the full table with an open-ended range.
    if estimated_blocks == 0 {
        let fallback = if config.responsible_for(oid) {
            Some(CtidRange {
                start_block: 0,
                end_block: None,
            })
        } else {
            None
        };
        return fallback;
    }

    let worker_id = u64::cast_from(config.worker_id);
    let worker_count = u64::cast_from(config.worker_count);

    // If there are more workers than blocks, only assign work to workers with id < estimated_blocks
    // The last assigned worker still gets an open range.
    let effective_worker_count = std::cmp::min(worker_count, estimated_blocks);

    if worker_id >= effective_worker_count {
        // This worker has no work to do
        return None;
    }

    // Calculate start block for this worker (integer division distributes blocks evenly)
    let start_block = worker_id * estimated_blocks / effective_worker_count;

    // The last effective worker gets an open-ended range
    let is_last_effective_worker = worker_id == effective_worker_count - 1;
    if is_last_effective_worker {
        Some(CtidRange {
            start_block,
            end_block: None,
        })
    } else {
        let end_block = (worker_id + 1) * estimated_blocks / effective_worker_count;
        Some(CtidRange {
            start_block,
            end_block: Some(end_block),
        })
    }
}

/// Estimate the number of blocks for each table from pg_class statistics.
/// This is used to partition ctid ranges across workers.
async fn estimate_table_block_counts(
    client: &Client,
    table_oids: &[u32],
) -> Result<BTreeMap<u32, u64>, TransientError> {
    if table_oids.is_empty() {
        return Ok(BTreeMap::new());
    }

    // Query relpages for all tables at once.
    let oid_list = Sql::join(table_oids.iter().copied().map(Sql::from), ",");
    let query = sql!(
        "SELECT oid, relpages FROM pg_class WHERE oid IN ({})",
        oid_list
    );

    let mut block_counts = BTreeMap::new();
    // Initialize all tables with 0 blocks (in case they're not in pg_class)
    for &oid in table_oids {
        block_counts.insert(oid, 0);
    }

    // Execute the query and collect results
    let rows = simple_query(client, query).await?;
    for msg in rows {
        if let tokio_postgres::SimpleQueryMessage::Row(row) = msg {
            let oid: u32 = row.get("oid").unwrap().parse().unwrap();
            let relpages: i64 = row.get("relpages").unwrap().parse().unwrap_or(0);
            // relpages can be -1 if never analyzed, treat as 0
            let relpages = std::cmp::max(0, relpages).try_into().unwrap();
            block_counts.insert(oid, relpages);
        }
    }

    Ok(block_counts)
}

/// Fetches the `pg_class.relkind` of each table. Tables missing upstream have no entry.
async fn fetch_table_kinds(
    client: &Client,
    table_oids: &[u32],
) -> Result<BTreeMap<u32, char>, TransientError> {
    if table_oids.is_empty() {
        return Ok(BTreeMap::new());
    }

    let oid_list = Sql::join(table_oids.iter().copied().map(Sql::from), ",");
    let query = sql!(
        "SELECT oid, relkind FROM pg_class WHERE oid IN ({})",
        oid_list
    );

    let mut table_kinds = BTreeMap::new();
    for msg in simple_query(client, query).await? {
        if let tokio_postgres::SimpleQueryMessage::Row(row) = msg {
            let oid: u32 = row.get("oid").unwrap().parse().unwrap();
            if let Some(relkind) = row.get("relkind").and_then(|k| k.chars().next()) {
                table_kinds.insert(oid, relkind);
            }
        }
    }

    Ok(table_kinds)
}

/// The `ONLY` keyword if a snapshot query for a relation of this `pg_class.relkind` must exclude
/// the relation's descendants, and nothing otherwise.
fn only_keyword(relkind: Option<char>) -> Sql {
    // A plain `FROM` on an ordinary table also reads the tables that inherit from it, and the
    // replication stream attributes those rows to the children. A partitioned table holds no rows
    // of its own, so it must not get `ONLY`.
    //
    // `None` (table missing upstream) doesn't get here: the COPY skips exports that fail
    // `verify_schema`, and `collect_table_statistics` bails on the missing `pg_class` row first.
    match relkind {
        Some('r') => sql!("ONLY"),
        _ => sql!(""),
    }
}

/// Renders the snapshot dataflow. See the module documentation for more information.
pub(crate) fn render<'scope>(
    scope: Scope<'scope, MzOffset>,
    config: RawSourceCreationConfig,
    connection: PostgresSourceConnection,
    table_info: BTreeMap<u32, BTreeMap<usize, SourceOutputInfo>>,
    metrics: PgSnapshotMetrics,
) -> (
    Vec<StackedCollection<'scope, MzOffset, Result<SourceMessage, DataflowError>>>,
    StreamVec<'scope, MzOffset, SnapshotResult>,
    StreamVec<'scope, MzOffset, Infallible>,
    StreamVec<'scope, MzOffset, ReplicationError>,
    PressOnDropButton,
) {
    let op_name = format!("TableReader({})", config.id);
    let mut builder = AsyncOperatorBuilder::new(op_name, scope.clone());

    let (feedback_handle, feedback_data) = scope.feedback(Default::default());

    // One data output port per source export, in output index order. With concurrent
    // replication enabled each port is held at the minimum only while this operator still has
    // snapshot data to emit for that export. When disabled all ports are held until the
    // entire snapshot completes, so every export observes the same frontier.
    let export_count = config.source_exports.len();
    let mut raw_handles = Vec::with_capacity(export_count);
    let mut raw_streams = Vec::with_capacity(export_count);
    for _ in 0..export_count {
        let (handle, stream) = builder.new_output::<CapacityContainerBuilder<Vec<_>>>();
        raw_handles.push(handle);
        raw_streams.push(stream);
    }
    let (rewinds_handle, rewinds) = builder.new_output::<CapacityContainerBuilder<_>>();
    // This output is used to signal to the replication operator that the replication slot has been
    // created. With the current state of execution serialization there isn't a lot of benefit
    // of splitting the snapshot and replication phases into two operators.
    // TODO(petrosagg): merge the two operators in one (while still maintaining separation as
    // functions/modules)
    let (_, slot_ready) = builder.new_output::<CapacityContainerBuilder<_>>();
    let (snapshot_handle, snapshot) = builder.new_output::<CapacityContainerBuilder<_>>();
    let (definite_error_handle, definite_errors) =
        builder.new_output::<CapacityContainerBuilder<_>>();

    // This operator needs to broadcast data to itself in order to synchronize the transaction
    // snapshot. However, none of the feedback capabilities result in output messages and for the
    // feedback edge specifically having a default conncetion would result in a loop.
    let mut snapshot_input = builder.new_disconnected_input(feedback_data, Pipeline);

    // The export id must be sent to all workers, so we broadcast the feedback connection
    snapshot.broadcast().connect_loop(feedback_handle);

    let is_snapshot_leader = config.responsible_for("snapshot_leader");
    let slot_must_exist = super::slot_must_exist(&table_info);

    // A global view of all outputs that will be snapshot by all workers.
    let mut all_outputs = vec![];
    // Table info for tables that need snapshotting. All workers will snapshot all tables,
    // but each worker will handle a different ctid range within each table.
    let mut tables_to_snapshot = BTreeMap::new();
    // A collection of `SourceStatistics` to update for a given Oid. Same info exists in table_info,
    // but this avoids having to iterate + map each time the statistics are needed.
    let mut export_statistics = BTreeMap::new();
    for (table, outputs) in table_info.iter() {
        for (&output_index, output) in outputs {
            if *output.resume_upper != [MzOffset::minimum()] {
                // Already has been snapshotted.
                continue;
            }
            all_outputs.push(output_index);
            tables_to_snapshot
                .entry(*table)
                .or_insert_with(BTreeMap::new)
                .insert(output_index, output.clone());
            let statistics = config
                .statistics
                .get(&output.export_id)
                .expect("statistics are initialized")
                .clone();
            export_statistics.insert((*table, output_index), statistics);
        }
    }

    // Read at render time, matching the value the persist sink reads in the same dataflow build.
    // A read in the async body can observe an `UpdateConfiguration` sequenced after this dataflow's
    // creation and disagree with the sink because the `ConfigSet` is updated in place.
    // A nonzero lookahead is the switch, see `STORAGE_PERSIST_SINK_DESCRIPTION_LOOKAHEAD`.
    let concurrent_replication = !STORAGE_PERSIST_SINK_DESCRIPTION_LOOKAHEAD
        .get(config.config.config_set())
        .is_zero();

    let (button, transient_errors) = builder.build_fallible(move |caps| {
        let busy_signal = Arc::clone(&config.busy_signal);
        Box::pin(SignaledFuture::new(busy_signal, async move {
            let id = config.id;
            let worker_id = config.worker_id;
            let (data_cap_sets, caps) = caps.split_at_mut(export_count);
            let [
                rewind_cap_set,
                slot_ready_cap_set,
                snapshot_cap_set,
                definite_error_cap_set,
            ]: &mut [_; 4] = caps.try_into().unwrap();
            let mut raw_handles = SharedFuel::new(raw_handles);

            // This operator only ever emits snapshot data for the exports it snapshots. With
            // concurrent replication the ports of all other exports are closed up front, so
            // their frontiers are determined by the replication operator alone and they make
            // progress while the snapshot runs. Ports of snapshotted exports close one by one
            // as each export's copy finishes on this worker.
            if concurrent_replication {
                for (output_index, cap_set) in data_cap_sets.iter_mut().enumerate() {
                    if !all_outputs.contains(&output_index) {
                        *cap_set = CapabilitySet::new();
                    }
                }
            }

            let connection_config = connection
                .connection
                .config(
                    &config.config.connection_context.secrets_reader,
                    &config.config,
                    InTask::Yes,
                )
                .await?;

            let slot_creation_timeout =
                PG_SOURCE_REPLICATION_SLOT_CREATION_TIMEOUT.get(config.config.config_set());

            // The snapshot operator is responsible for creating the replication slot(s).
            // This first slot is the permanent slot that will be used for reading the replication
            // stream, created only if no export resumes from it. A temporary slot is created
            // further on to capture table snapshots.
            let replication_client = if is_snapshot_leader {
                tracing::info!(
                    %id,
                    "timely-{worker_id} (leader) initializing table reader \
                        with {} tables to snapshot",
                    tables_to_snapshot.len()
                );
                let client = connection_config
                    .connect_replication(&config.config.connection_context.ssh_tunnel_manager)
                    .await?;
                let main_slot = &connection.publication_details.slot;

                if !slot_must_exist {
                    tracing::info!(%id, "ensuring replication slot {main_slot} exists");
                    super::ensure_replication_slot(
                        &client,
                        main_slot,
                        connection.failover,
                        slot_creation_timeout,
                    )
                    .await?;
                }
                Some(client)
            } else {
                None
            };
            *slot_ready_cap_set = CapabilitySet::new();

            // Nothing needs to be snapshot.
            if all_outputs.is_empty() {
                trace!(%id, "no exports to snapshot");
                // Note we do not emit a `ProgressStatisticsUpdate::Snapshot` update here,
                // as we do not want to attempt to override the current value with 0. We
                // just leave it null.
                return Ok(());
            }

            // A worker *must* emit a count even if not responsible for snapshotting a table
            // as statistic summarization will return null if any worker hasn't set a value.
            // This will also reset snapshot stats for any exports not snapshotting.
            // If no workers need to snapshot, then avoid emitting these as they will clear
            // previous stats.
            for statistics in config.statistics.values() {
                statistics.set_snapshot_records_known(0);
                statistics.set_snapshot_records_staged(0);
            }

            // Collect table OIDs for block count estimation
            let table_oids: Vec<u32> = tables_to_snapshot.keys().copied().collect();

            // replication client is only set if this worker is the snapshot leader
            let client = match replication_client {
                Some(client) => 'leader: {
                    // The replication operator detects the same conditions before it reads the
                    // stream. With concurrent replication that happens during the copy, and a
                    // definite error found there cannot commit while this operator holds the
                    // exports at the minimum. The dataflow then restarts and repeats the copy for
                    // as long as the condition holds. Checking here first fails before any copy.
                    //
                    // Definite errors are broadcast in place of the snapshot info so that every
                    // worker returns and releases its capabilities. A worker left waiting for the
                    // snapshot info holds the exports at the minimum.
                    let metadata_client = connection_config
                        .connect(
                            "snapshot metadata",
                            &config.config.connection_context.ssh_tunnel_manager,
                        )
                        .await?;
                    let main_slot = &connection.publication_details.slot;
                    let slot_metadata = super::fetch_slot_metadata(
                        &metadata_client,
                        main_slot,
                        PG_FETCH_SLOT_RESUME_LSN_INTERVAL.get(config.config.config_set()),
                    )
                    .await;
                    let prerequisites = match slot_metadata {
                        Ok(slot_metadata) if slot_metadata.invalidated => {
                            Err(DefiniteError::InvalidReplicationSlot {
                                reason: slot_metadata.invalidation_reason,
                            })
                        }
                        Ok(_) => {
                            ensure_replication_prerequisites(
                                &metadata_client,
                                &client,
                                &connection,
                                config.config.config_set(),
                            )
                            .await?
                        }
                        Err(TransientError::MissingReplicationSlot) if slot_must_exist => {
                            Err(DefiniteError::ReplicationSlotMissing(main_slot.clone()))
                        }
                        Err(err) => Err(err)?,
                    };
                    if let Err(err) = prerequisites {
                        snapshot_handle.give(&snapshot_cap_set[0], Err(err));
                        break 'leader client;
                    }

                    let tmp_slot = format!("mzsnapshot_{}", uuid::Uuid::new_v4()).replace('-', "");
                    tracing::info!(
                        %id,
                        "timely-{worker_id} (leader) creating temporary replication slot {tmp_slot}"
                    );
                    let (snapshot_id, snapshot_lsn) =
                        export_snapshot(&client, &tmp_slot, true, slot_creation_timeout).await?;
                    tracing::info!(
                        %id,
                        "timely-{worker_id} (leader) exported snapshot {snapshot_id} \
                            @ {snapshot_lsn}"
                    );

                    // Check PostgreSQL version. Ctid range scans are only efficient on PG >= 14
                    // due to improvements in TID range scan support.
                    let pg_version = get_pg_major_version(&client).await?;

                    // Estimate block counts for all tables from pg_class statistics.
                    // This must be done by the leader and broadcasted to ensure all workers
                    // use the same estimates for ctid range partitioning.
                    //
                    // For PostgreSQL < 14, we set all block counts to 0 to fall back to
                    // single-worker-per-table mode, as ctid range scans are not well supported.
                    let table_block_counts = if pg_version >= 14 {
                        estimate_table_block_counts(&client, &table_oids).await?
                    } else {
                        trace!(
                            %id,
                            "timely-{worker_id} PostgreSQL version {pg_version} < 14, \
                             falling back to single-worker-per-table snapshot mode"
                        );
                        // Return all zeros to trigger fallback mode
                        table_oids.iter().map(|&oid| (oid, 0u64)).collect()
                    };

                    let table_kinds = fetch_table_kinds(&client, &table_oids).await?;

                    report_snapshot_size(
                        &client,
                        &tables_to_snapshot,
                        &table_kinds,
                        metrics,
                        &config,
                        &export_statistics,
                    )
                    .await?;

                    let upstream_info = {
                        // As part of retrieving the schema info, RLS policies are checked to ensure the
                        // snapshot can successfully read the tables. RLS policy errors are treated as
                        // transient, as the customer can simply add the BYPASSRLS to the PG account
                        // used by MZ.
                        match retrieve_schema_info(
                            &connection_config,
                            &config.config.connection_context,
                            &connection.publication,
                            &table_oids)
                            .await
                        {
                            // If the replication stream cannot be obtained in a definite way there is
                            // nothing else to do. These errors are not retractable.
                            Err(PostgresError::PublicationMissing(publication)) => {
                                let err = DefiniteError::PublicationDropped(publication);
                                snapshot_handle.give(&snapshot_cap_set[0], Err(err));
                                break 'leader client;
                            },
                            Err(e) => Err(TransientError::from(e))?,
                            Ok(i) => i,
                        }
                    };

                    let snapshot_info = SnapshotInfo {
                        snapshot_id,
                        snapshot_lsn,
                        upstream_info,
                        table_block_counts,
                        table_kinds,
                    };
                    trace!(
                        %id,
                        "timely-{worker_id} exporting snapshot info {snapshot_info:?}");
                    snapshot_handle.give(&snapshot_cap_set[0], Ok(snapshot_info));

                    client
                }
                None => {
                    // Only the snapshot leader needs a replication connection.
                    let task_name = format!("timely-{worker_id} PG snapshotter");
                    connection_config
                        .connect(
                            &task_name,
                            &config.config.connection_context.ssh_tunnel_manager,
                        )
                        .await?
                }
            };

            // Configure statement_timeout based on param. We want to be able to
            // override the server value here in case it's set too low,
            // respective to the size of the data we need to copy.
            super::set_timeout(
                &client,
                "statement_timeout",
                config
                    .config
                    .parameters
                    .pg_source_snapshot_statement_timeout,
            )
            .await?;

            // The leader's transaction idles until every worker finishes its COPY, and a server
            // timeout that ends its session in that window fails the final COMMIT.
            super::set_timeout(
                &client,
                "idle_in_transaction_session_timeout",
                config
                    .config
                    .parameters
                    .pg_source_snapshot_idle_in_transaction_session_timeout,
            )
            .await?;

            let snapshot_info = loop {
                match snapshot_input.next().await {
                    Some(AsyncEvent::Data(_, mut data)) => {
                        break data.pop().expect("snapshot sent above")
                    }
                    Some(AsyncEvent::Progress(_)) => continue,
                    None => panic!(
                        "feedback closed \
                    before sending snapshot info"
                    ),
                }
            };

            // The snapshot transaction starts after every output's schema was captured during
            // purification, so no output's initial LSN can exceed the snapshot LSN. A violation
            // means the upstream went back in time, which would leave the rewind range the
            // replication operator subtracts unable to reach the snapshot.
            let snapshot_info = snapshot_info.and_then(|info| {
                let invalid_lsn = tables_to_snapshot.values().flatten().find_map(|(_, output)| {
                    (output.initial_lsn > info.snapshot_lsn).then_some(
                        DefiniteError::InvalidSnapshotLsn {
                            initial_lsn: output.initial_lsn,
                            snapshot_lsn: info.snapshot_lsn,
                        },
                    )
                });
                invalid_lsn.map_or(Ok(info), Err)
            });
            let snapshot_info = match snapshot_info {
                Ok(info) => info,
                Err(err) => {
                    for (&oid, outputs) in tables_to_snapshot.iter() {
                        for &output_index in outputs.keys() {
                            if !config.responsible_for((oid, output_index)) {
                                continue;
                            }
                            // We pick `u64::MAX` as the LSN which will (in practice) never conflict
                            // any previously revealed portions of the TVC.
                            let update =
                                (Err(err.clone().into()), MzOffset::from(u64::MAX), Diff::ONE);
                            raw_handles
                                .give(output_index, &data_cap_sets[output_index][0], update)
                                .await;
                        }
                    }
                    if is_snapshot_leader {
                        definite_error_handle.give(
                            &definite_error_cap_set[0],
                            ReplicationError::Definite(Rc::new(err)),
                        );
                    }
                    return Ok(());
                }
            };
            let snapshot_lsn = snapshot_info.snapshot_lsn;

            // An export whose schema no longer matches the upstream is not copied. The
            // replication reader seals it in place of a rewind.
            let schema_errors: BTreeMap<usize, DefiniteError> = tables_to_snapshot
                .values()
                .flatten()
                .filter_map(|(&output_index, info)| {
                    let result = verify_schema(info.desc.oid, info, &snapshot_info.upstream_info);
                    result.err().map(|error| (output_index, error))
                })
                .collect();

            // Snapshot leader is already in identified transaction but all other workers need to enter it.
            if !is_snapshot_leader {
                let snapshot_id = &snapshot_info.snapshot_id;
                trace!(%id, "timely-{worker_id} using snapshot id {snapshot_id:?}");
                use_snapshot(&client, snapshot_id).await?;
            }

            // Since all workers snapshot all tables (each with different ctid ranges), we only
            // emit rewind requests from the worker responsible for each output to avoid
            // duplicates.
            let emit_rewinds = |rewind_cap_set: &mut CapabilitySet<MzOffset>| {
                for (&oid, outputs) in tables_to_snapshot.iter() {
                    for (output_index, info) in outputs {
                        if !config.responsible_for((oid, *output_index)) {
                            continue;
                        }
                        let output_index = *output_index;
                        let result = match schema_errors.get(&output_index) {
                            Some(error) => SnapshotResult::Seal {
                                output_index,
                                error: error.clone(),
                            },
                            None => SnapshotResult::Rewind(RewindRequest {
                                output_index,
                                snapshot_lsn,
                            }),
                        };
                        tracing::info!(
                            %id,
                            "timely-{worker_id} producing snapshot result {:?} for table {} output {output_index}",
                            &result,
                            info.desc.name
                        );
                        rewinds_handle.give(&rewind_cap_set[0], result);
                    }
                }
                *rewind_cap_set = CapabilitySet::new();
            };

            // The rewind requests are what unblock the replication operator. With concurrent
            // replication they are emitted now, before any data is copied, since the snapshot
            // LSN is already known. The replication operator then reads the replication stream
            // while the snapshot runs, staging its data in the dataflow until the snapshot
            // completes. Otherwise they are emitted after the snapshot, which keeps the two
            // phases serial and avoids that staging cost.
            if concurrent_replication {
                emit_rewinds(rewind_cap_set);
            }

            for (&output_index, info) in tables_to_snapshot.values().flatten() {
                if !schema_errors.contains_key(&output_index) {
                    snapshot_output(
                        &config,
                        &client,
                        &mut raw_handles,
                        &data_cap_sets[output_index][0],
                        output_index,
                        info,
                        &snapshot_info,
                    )
                    .await?;
                }
                // A transient error above returns with the capability still held, which keeps a
                // partially copied export from advancing.
                if concurrent_replication {
                    data_cap_sets[output_index] = CapabilitySet::new();
                }
            }

            if !concurrent_replication {
                emit_rewinds(rewind_cap_set);
            }

            // Failure scenario after we have produced the snapshot, but before a successful COMMIT
            fail::fail_point!("pg_snapshot_failure", |_| Err(
                TransientError::SyntheticError
            ));

            // The exporting worker should wait for all the other workers to commit before dropping
            // its client since this is what holds the exported transaction alive.
            if is_snapshot_leader {
                tracing::info!(
                    %id,
                    "timely-{worker_id} (leader) finished COPY, waiting for all workers to finish"
                );
                *snapshot_cap_set = CapabilitySet::new();
                while snapshot_input.next().await.is_some() {}
                tracing::info!(%id, "timely-{worker_id} (leader) committing COPY transaction");
                simple_query(&client, sql!("COMMIT")).await?;
            } else {
                tracing::info!(%id, "timely-{worker_id} committing COPY transaction");
                simple_query(&client, sql!("COMMIT")).await?;
                *snapshot_cap_set = CapabilitySet::new();
            }
            drop(client);
            Ok(())
        }))
    });

    // We now decode the COPY protocol and apply the cast expressions, with one decode operator
    // per export.
    let mut output_info = BTreeMap::new();
    for outputs in table_info.into_values() {
        for (output_index, info) in outputs {
            output_info.insert(output_index, info);
        }
    }
    let mut snapshot_updates = Vec::with_capacity(raw_streams.len());
    for (output_index, raw_stream) in raw_streams.into_iter().enumerate() {
        let info = output_info.get(&output_index).cloned();
        let mut text_row = Row::default();
        let mut final_row = Row::default();
        let mut datum_vec = DatumVec::new();
        let updates = raw_stream
            .unary(
                Pipeline,
                &format!("PgCastSnapshotRows({output_index})"),
                |_, _| {
                    move |input, output| {
                        input.for_each_stamp(|time, data| {
                            let mut session = output.session(&time);
                            for (event, time, diff) in data.flat_map(|data| data.drain(..)) {
                                let info = info
                                    .as_ref()
                                    .expect("only exports with output info receive data");
                                let event = event
                                    .as_ref()
                                    .map_err(|e: &DataflowError| e.clone())
                                    .and_then(|bytes| {
                                        decode_copy_row(bytes, info.casts.len(), &mut text_row)?;
                                        let datums = datum_vec.borrow_with(&text_row);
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
        snapshot_updates.push(updates);
    }

    let errors = definite_errors.concat(transient_errors.map(ReplicationError::from));

    (
        snapshot_updates,
        rewinds,
        slot_ready,
        errors,
        button.press_on_drop(),
    )
}

/// Copies this worker's share of the table of `info` to the data output `output_index` at
/// `cap`.
async fn snapshot_output(
    config: &RawSourceCreationConfig,
    client: &Client,
    raw_handles: &mut SharedFuel<
        MzOffset,
        CapacityContainerBuilder<Vec<(Result<Bytes, DataflowError>, MzOffset, Diff)>>,
    >,
    cap: &Capability<MzOffset>,
    output_index: usize,
    info: &SourceOutputInfo,
    snapshot_info: &SnapshotInfo,
) -> Result<(), TransientError> {
    let id = config.id;
    let worker_id = config.worker_id;
    let oid = info.desc.oid;
    let snapshot_lsn = snapshot_info.snapshot_lsn;
    let statistics = &config.statistics[&info.export_id];

    pg_snapshot_failpoint_pause(&info.desc.name).await;

    // Calculate this worker's ctid range based on estimated blocks.
    // When estimated_blocks is 0 (PG < 14 or empty table), fall back to
    // single-worker mode using responsible_for to pick the worker.
    let block_count = snapshot_info
        .table_block_counts
        .get(&oid)
        .copied()
        .unwrap_or(0);
    let Some(ctid_range) = worker_ctid_range(config, block_count, oid) else {
        // This worker has no work for this table (more workers than blocks)
        trace!(
            %id,
            "timely-{worker_id} no ctid range assigned for table {:?}({oid})",
            info.desc.name
        );
        return Ok(());
    };

    trace!(
        %id,
        "timely-{worker_id} snapshotting table {:?}({oid}) output {output_index} \
         @ {snapshot_lsn} with ctid range {:?}",
        info.desc.name,
        ctid_range
    );

    let namespace = Sql::ident(&info.desc.namespace);
    let table = Sql::ident(&info.desc.name);
    let column_list = Sql::join(info.desc.columns.iter().map(|c| Sql::ident(&c.name)), ",");

    let ctid_filter = match ctid_range.end_block {
        Some(end) => sql!(
            "WHERE ctid >= '({},0)'::tid AND ctid < '({},0)'::tid",
            ctid_range.start_block,
            end
        ),
        None => sql!("WHERE ctid >= '({},0)'::tid", ctid_range.start_block),
    };
    let only = only_keyword(snapshot_info.table_kinds.get(&oid).copied());
    let query = sql!(
        "COPY (SELECT {} FROM {} {}.{} {}) TO STDOUT (FORMAT TEXT, DELIMITER '\t')",
        column_list,
        only,
        namespace,
        table,
        ctid_filter
    );
    let mut stream = pin!(client.copy_out_simple(query.as_str()).await?);

    let mut snapshot_staged = 0;
    while let Some(bytes) = stream.try_next().await? {
        let update = (Ok(bytes), MzOffset::minimum(), Diff::ONE);
        raw_handles.give(output_index, cap, update).await;
        snapshot_staged += 1;
        if snapshot_staged % 1000 == 0 {
            statistics.set_snapshot_records_staged(snapshot_staged);
        }
    }
    // final update for snapshot_staged, using the staged
    // values as the total is an estimate
    statistics.set_snapshot_records_staged(snapshot_staged);
    Ok(())
}

/// Test-only pause point, run before any data of `table` is emitted. Configuring the failpoint as
/// `pg_snapshot_pause=return(<table name>)` holds the snapshot of that table until the failpoint
/// is deactivated. `return(<table name>:<millis>)` holds it for that long instead, so the snapshot
/// completes in the same dataflow incarnation. Tables are snapshotted in OID order, so tables
/// ordered before the paused one complete their snapshots.
async fn pg_snapshot_failpoint_pause(table: &str) {
    let held_since = std::time::Instant::now();
    loop {
        let held = fail::eval("pg_snapshot_pause", |payload| {
            let (paused_table, millis) = payload
                .as_deref()
                .map(|p| p.split_once(':').unwrap_or((p, "")))
                .unwrap_or_default();
            paused_table == table
                && millis.parse::<u64>().map_or(true, |millis| {
                    held_since.elapsed() < Duration::from_millis(millis)
                })
        });
        match held {
            Some(true) => tokio::time::sleep(Duration::from_millis(100)).await,
            _ => break,
        }
    }
}

/// Starts a read-only transaction on the SQL session of `client` at a consistent LSN point by
/// creating a replication slot. Returns a snapshot identifier that can be imported in
/// other SQL session and the LSN of the consistent point.
async fn export_snapshot(
    client: &Client,
    slot: &str,
    temporary: bool,
    timeout: Duration,
) -> Result<(String, MzOffset), TransientError> {
    match export_snapshot_inner(client, slot, temporary, timeout).await {
        Ok(ok) => Ok(ok),
        Err(err) => {
            // We don't want to leave the client inside a failed tx
            simple_query(client, sql!("ROLLBACK;")).await?;
            Err(err)
        }
    }
}

async fn export_snapshot_inner(
    client: &Client,
    slot: &str,
    temporary: bool,
    timeout: Duration,
) -> Result<(String, MzOffset), TransientError> {
    simple_query(
        client,
        sql!("BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ;"),
    )
    .await?;

    let query = if temporary {
        sql!(
            "CREATE_REPLICATION_SLOT {} TEMPORARY LOGICAL \"pgoutput\" USE_SNAPSHOT",
            Sql::ident(slot)
        )
    } else {
        sql!(
            "CREATE_REPLICATION_SLOT {} LOGICAL \"pgoutput\" USE_SNAPSHOT",
            Sql::ident(slot)
        )
    };
    let row = super::create_replication_slot(client, slot, query, timeout)
        .await?
        .expect("CREATE_REPLICATION_SLOT returns one row");

    // When creating a replication slot postgres returns the LSN of its consistent point, which is
    // the LSN that must be passed to `START_REPLICATION` to cleanly transition from the snapshot
    // phase to the replication phase. `START_REPLICATION` includes all transactions that commit at
    // LSNs *greater than or equal* to the passed LSN. Therefore the snapshot phase must happen at
    // the greatest LSN that is not beyond the consistent point. That LSN is `consistent_point - 1`
    let consistent_point: PgLsn = row.get("consistent_point").unwrap().parse().unwrap();
    let consistent_point = u64::from(consistent_point)
        .checked_sub(1)
        .expect("consistent point is always non-zero");

    let row = simple_query_opt(client, sql!("SELECT pg_export_snapshot();"))
        .await?
        .unwrap();
    let snapshot = row.get("pg_export_snapshot").unwrap().to_owned();

    Ok((snapshot, MzOffset::from(consistent_point)))
}

/// Starts a read-only transaction on the SQL session of `client` at a the consistent LSN point of
/// `snapshot`.
async fn use_snapshot(client: &Client, snapshot: &str) -> Result<(), TransientError> {
    simple_query(
        client,
        sql!("BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ;"),
    )
    .await?;
    let query = sql!("SET TRANSACTION SNAPSHOT {};", Sql::literal(snapshot));
    simple_query(client, query).await?;
    Ok(())
}

/// Decodes a row of `col_len` columns obtained from a text encoded COPY query into `row`.
fn decode_copy_row(data: &[u8], col_len: usize, row: &mut Row) -> Result<(), DefiniteError> {
    let mut packer = row.packer();
    let row_parser = mz_pgcopy::CopyTextFormatParser::new(data, b'\t', "\\N");
    let mut column_iter = row_parser.iter_raw_truncating(col_len);
    for _ in 0..col_len {
        let value = match column_iter.next() {
            Some(Ok(value)) => value,
            Some(Err(_)) => return Err(DefiniteError::InvalidCopyInput),
            None => return Err(DefiniteError::MissingColumn),
        };
        let datum = value.map(super::decode_utf8_text).transpose()?;
        packer.push(datum.unwrap_or(Datum::Null));
    }
    Ok(())
}

/// Record the sizes of the tables being snapshotted in `PgSnapshotMetrics` and emit snapshot statistics for each export.
async fn report_snapshot_size(
    client: &Client,
    tables_to_snapshot: &BTreeMap<u32, BTreeMap<usize, SourceOutputInfo>>,
    table_kinds: &BTreeMap<u32, char>,
    metrics: PgSnapshotMetrics,
    config: &RawSourceCreationConfig,
    export_statistics: &BTreeMap<(u32, usize), SourceStatistics>,
) -> Result<(), anyhow::Error> {
    // TODO(guswynn): delete unused configs
    let snapshot_config = config.config.parameters.pg_snapshot_config;

    for (&oid, outputs) in tables_to_snapshot {
        // Use the first output's desc to make the table name since it is the same for all outputs
        let Some((_, info)) = outputs.first_key_value() else {
            continue;
        };
        let table = sql!(
            "{}.{}",
            Sql::ident(&info.desc.namespace),
            Sql::ident(&info.desc.name)
        )
        .into_string();
        let stats = collect_table_statistics(
            client,
            snapshot_config,
            &info.desc.namespace,
            &info.desc.name,
            info.desc.oid,
            table_kinds.get(&oid).copied(),
        )
        .await?;
        metrics.record_table_count_latency(table, stats.count_latency);
        for &output_index in outputs.keys() {
            export_statistics[&(oid, output_index)].set_snapshot_records_known(stats.count);
            export_statistics[&(oid, output_index)].set_snapshot_records_staged(0);
        }
    }
    Ok(())
}

#[derive(Default)]
struct TableStatistics {
    count: u64,
    count_latency: f64,
}

async fn collect_table_statistics(
    client: &Client,
    config: PgSourceSnapshotConfig,
    schema: &str,
    table: &str,
    oid: u32,
    relkind: Option<char>,
) -> Result<TableStatistics, anyhow::Error> {
    use mz_ore::metrics::MetricsFutureExt;
    let mut stats = TableStatistics::default();

    let estimate_query = sql!(
        "SELECT reltuples::bigint AS estimate_count FROM pg_class WHERE oid = {}",
        Sql::literal(&oid.to_string())
    );
    let estimate_row = simple_query_opt(client, estimate_query)
        .wall_time()
        .set_at(&mut stats.count_latency)
        .await?;
    stats.count = match estimate_row {
        Some(row) => row.get("estimate_count").unwrap().parse().unwrap_or(0),
        None => bail!("failed to get estimate count for {schema}.{table}"),
    };

    // If the estimate is low enough we can attempt to get an exact count. Note that not yet
    // vacuumed tables will report zero rows here and there is a possibility that they are very
    // large. We accept this risk and we offer the feature flag as an escape hatch if it becomes
    // problematic.
    if config.collect_strict_count && stats.count < 1_000_000 {
        let count_query = sql!(
            "SELECT count(*) as count from {} {}.{}",
            only_keyword(relkind),
            Sql::ident(schema),
            Sql::ident(table)
        );
        let count_row = simple_query_opt(client, count_query)
            .wall_time()
            .set_at(&mut stats.count_latency)
            .await?;
        stats.count = match count_row {
            Some(row) => row.get("count").unwrap().parse().unwrap(),
            None => bail!("failed to get count for {schema}.{table}"),
        }
    }

    Ok(stats)
}

/// Validates that there are no blocking RLS polcicies on the tables and retrieves table schemas
/// for the given publication.
async fn retrieve_schema_info(
    connection_config: &Config,
    connection_context: &ConnectionContext,
    publication: &str,
    table_oids: &[Oid],
) -> Result<BTreeMap<u32, PostgresTableDesc>, PostgresError> {
    let schema_client = connection_config
        .connect(
            "snapshot schema info",
            &connection_context.ssh_tunnel_manager,
        )
        .await?;
    mz_postgres_util::validate_no_rls_policies(&schema_client, table_oids).await?;
    mz_postgres_util::publication_info(&schema_client, publication, Some(table_oids)).await
}
