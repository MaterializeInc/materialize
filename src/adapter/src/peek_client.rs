// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

use differential_dataflow::consolidation::consolidate;
use itertools::Itertools;
use mz_compute_client::controller::PeekNotification;
use mz_compute_client::controller::error::{CollectionMissing, InstanceMissing};
use mz_compute_client::controller::instance_client::InstanceClient;
use mz_compute_client::controller::instance_client::{AcquireReadHoldsError, InstanceShutDown};
use mz_compute_client::controller::peek_lifecycle::PeekLifecycle;
use mz_compute_client::protocol::command::PeekTarget;
use mz_compute_client::protocol::response::PeekResponse;
use mz_compute_types::ComputeInstanceId;
use mz_expr::row::RowCollection;
use mz_expr::{RowSetFinishing, RowSetFinishingIncremental};
use mz_ore::cast::CastFrom;
use mz_ore::soft_panic_or_log;
use mz_persist_client::{PersistClient, Schemas};
use mz_persist_types::codec_impls::UnitSchema;
use mz_repr::GlobalId;
use mz_repr::Timestamp;
use mz_repr::global_id::TransientIdGen;
use mz_repr::{IntoRowIterator, RelationDesc};
use mz_sql::ast::{Raw, Statement};
use mz_sql::optimizer_metrics::OptimizerMetrics;
use mz_sql::plan::Params;
use mz_sql::session::hint::ApplicationNameHint;
use mz_sql::session::metadata::SessionMetadata;
use mz_sql::session::user::User;
use mz_sql_parser::ast::{CopyRelation, CopyStatement, SubscribeStatement};
use mz_storage_types::sources::{SourceData, Timeline};
use mz_timestamp_oracle::TimestampOracle;
use prometheus::Histogram;
use qcell::QCell;
use thiserror::Error;
use timely::progress::Antichain;
use tokio::sync::{Semaphore, oneshot};
use uuid::Uuid;

use crate::catalog::{Catalog, CatalogState};
use crate::command::{CatalogSnapshot, Command, ExecuteResponse};
use crate::coord::appends::GroupCommitNotifier;
use crate::coord::catalog_serving;
use crate::coord::peek::{FastPathPlan, PeekResponseUnary};
use crate::coord::timestamp_selection::TimestampDetermination;
use crate::coord::{Coordinator, ExecuteContextExtra, ExecuteContextGuard, Message};
use crate::metrics::Metrics;
use crate::peek_registry::{ConnectionPeeks, RegisterError, RegisteredPeek};
use crate::session::{LifecycleTimestamps, Session};
use crate::statement_logging::{
    PreparedStatementLoggingInfo, StatementLog, StatementLoggingFrontend, StatementLoggingId,
    WatchSetCreation,
};
use crate::{
    AdapterError, AdapterNotice, Client, CollectionIdBundle, ReadHolds, metrics, statement_logging,
};

/// Storage collections trait alias we need to consult for since/frontiers.
pub type StorageCollectionsHandle =
    Arc<dyn mz_storage_client::storage_collections::StorageCollections + Send + Sync>;

/// Clients needed for peek sequencing in the Adapter Frontend.
#[derive(Debug, Clone)]
pub struct PeekClient {
    /// The peek partition of the connection this client serves.
    connection_peeks: Arc<ConnectionPeeks>,
    coordinator_client: CoordinatorClient,
    /// Cache of the latest catalog snapshot. Serves
    /// [`PeekClient::catalog_snapshot`] without a Coordinator round-trip
    /// while the catalog's transient revision is unchanged.
    ///
    /// Holds a `Weak` so that an idle session does not keep a superseded
    /// catalog version alive.
    catalog_cache: Weak<Catalog>,
    /// Channels to talk to each compute Instance task directly. Lazily populated.
    /// Note that these are never cleaned up. In theory, this could lead to a very slow memory leak
    /// if a long-running user session keeps peeking on clusters that are being created and dropped
    /// in a hot loop. Hopefully this won't occur any time soon.
    compute_instances: BTreeMap<ComputeInstanceId, InstanceClient>,
    /// Handle to storage collections for reading frontiers and policies.
    pub storage_collections: StorageCollectionsHandle,
    /// A generator for transient `GlobalId`s, shared with Coordinator.
    pub transient_id_gen: Arc<TransientIdGen>,
    pub optimizer_metrics: OptimizerMetrics,
    /// Per-timeline oracles from the coordinator. Lazily populated.
    oracles: BTreeMap<Timeline, Arc<dyn TimestampOracle<Timestamp> + Send + Sync>>,
    persist_client: PersistClient,
    /// Statement logging state for frontend peek sequencing.
    pub statement_logging_frontend: StatementLoggingFrontend,
    /// Semaphore for limiting concurrent OCC (optimistic concurrency control) write operations.
    pub occ_write_semaphore: Arc<Semaphore>,
    /// Requests a group commit. Used to advance the write timeline when we
    /// need the oracle to move but have nothing to write ourselves.
    pub(crate) group_commit_notifier: GroupCommitNotifier,
    /// Whether the coordinator is in read-only mode. Mutations must be rejected.
    pub read_only: bool,
}

/// A command sender that does not make background work keep the coordinator alive.
#[derive(Debug, Clone)]
pub(crate) enum CoordinatorClient {
    Session(Client),
    Background {
        tx: tokio::sync::mpsc::UnboundedSender<Message>,
        metrics: Metrics,
    },
}

impl CoordinatorClient {
    /// Sends a command, dropping it if the coordinator is gone.
    ///
    /// A session cannot outrun the coordinator: it holds a `Client`, and the
    /// coordinator's loop only exits once every client is dropped, so a failed
    /// send there is a real bug. Background work holds no client on purpose, so
    /// losing the race with shutdown is normal and must not crash the process.
    /// Dropping the command closes its response channel, which the caller handles
    /// as an error.
    pub(crate) fn send(&self, command: Command) {
        if self.try_send(command) {
            return;
        }
        match self {
            CoordinatorClient::Session(_) => panic!("coordinator unexpectedly gone"),
            CoordinatorClient::Background { .. } => {
                tracing::debug!("dropping background command, coordinator is gone")
            }
        }
    }

    pub(crate) fn try_send(&self, command: Command) -> bool {
        match self {
            CoordinatorClient::Session(client) => client.try_send(command),
            CoordinatorClient::Background { tx, .. } => tx
                .send(Message::Command(
                    mz_ore::tracing::OpenTelemetryContext::obtain(),
                    command,
                ))
                .is_ok(),
        }
    }

    pub(crate) fn metrics(&self) -> &Metrics {
        match self {
            CoordinatorClient::Session(client) => client.metrics(),
            CoordinatorClient::Background { metrics, .. } => metrics,
        }
    }
}

impl PeekClient {
    pub(crate) fn connection_peeks(&self) -> &Arc<ConnectionPeeks> {
        &self.connection_peeks
    }

    /// Registers a peek with the connection's partition and creates its
    /// lifecycle.
    ///
    /// The lifecycle takes over the statement's end of execution from `logging`
    /// on every path, including the errors this returns.
    pub(crate) async fn register_peek(
        &mut self,
        cluster_id: ComputeInstanceId,
        depends_on: BTreeSet<GlobalId>,
        mut catalog: Arc<Catalog>,
        cancellation_epoch: u64,
        logging: &mut ExecutionLogging,
        is_fast_path: bool,
        user: &User,
    ) -> Result<PeekHandle, AdapterError> {
        let connection = Arc::clone(&self.connection_peeks);
        let uuid = Uuid::new_v4();
        let retired = Arc::clone(&connection);
        let logging = logging.hand_off();
        let lifecycle = Arc::new(PeekLifecycle::new(move |notification| {
            retired.remove(&uuid);
            if let Some(logging) = logging {
                let reason = match notification {
                    PeekNotification::Success { rows, result_size } => {
                        statement_logging::StatementEndedExecutionReason::Success {
                            result_size: Some(result_size),
                            rows_returned: Some(rows),
                            execution_strategy: Some(if is_fast_path {
                                statement_logging::StatementExecutionStrategy::FastPath
                            } else {
                                statement_logging::StatementExecutionStrategy::Standard
                            }),
                        }
                    }
                    PeekNotification::Error(error) => {
                        statement_logging::StatementEndedExecutionReason::Errored { error }
                    }
                    PeekNotification::Canceled => {
                        statement_logging::StatementEndedExecutionReason::Canceled
                    }
                };
                logging.retire(reason);
            }
        }));
        let peek = PeekHandle { uuid, lifecycle };
        let class = catalog_serving::peek_workload(catalog.state(), depends_on.iter().copied());
        loop {
            match connection.register(
                uuid,
                RegisteredPeek {
                    cluster_id,
                    depends_on: depends_on.clone(),
                    lifecycle: Arc::downgrade(&peek.lifecycle),
                },
                cancellation_epoch,
                || catalog.transient_revision_is_current(),
                |size| {
                    catalog.try_get_cluster(cluster_id).map_or(true, |cluster| {
                        catalog.state().size_allows_cluster_workload(
                            cluster,
                            size,
                            class,
                            Some(user),
                        )
                    })
                },
            ) {
                Ok(()) => return Ok(peek),
                Err(RegisterError::Canceled) => {
                    peek.lifecycle.cancel(PeekResponse::Canceled);
                    return Err(AdapterError::Canceled);
                }
                // A size still being admitted may never join the cluster, for
                // example when its DDL fails or is a no-op. The coordinator
                // answers the snapshot only after that DDL finishes, and the
                // refreshed catalog then decides.
                Err(RegisterError::CatalogChanged | RegisterError::AdmissionPending) => {
                    // Not `catalog_snapshot`, for the reason `background_peek`
                    // gives: a background client may race the coordinator's
                    // shutdown.
                    let refreshed = self
                        .call_coordinator(|tx| Command::CatalogSnapshot { tx })
                        .await;
                    catalog = match refreshed {
                        Ok(CatalogSnapshot { catalog }) => catalog,
                        Err(error) => {
                            peek.lifecycle
                                .complete(PeekNotification::Error(error.to_string()));
                            return Err(error);
                        }
                    };
                    self.catalog_cache = Arc::downgrade(&catalog);
                    let error = if catalog.try_get_cluster(cluster_id).is_none() {
                        Some(AdapterError::ConcurrentDependencyDrop {
                            dependency_kind: "cluster",
                            dependency_id: cluster_id.to_string(),
                        })
                    } else {
                        depends_on.iter().find_map(|id| {
                            catalog.try_get_entry_by_global_id(id).is_none().then(|| {
                                AdapterError::ConcurrentDependencyDrop {
                                    dependency_kind: "collection",
                                    dependency_id: id.to_string(),
                                }
                            })
                        })
                    };
                    // Sequencing checked the workload against the stale
                    // catalog, and a replica admitted since then does not
                    // count this peek. Registration succeeds only against the
                    // catalog checked here.
                    let error = error.or_else(|| {
                        let cluster = catalog.get_cluster(cluster_id);
                        catalog
                            .state()
                            .ensure_cluster_allows_workload(
                                cluster,
                                catalog_serving::peek_workload(
                                    catalog.state(),
                                    depends_on.iter().copied(),
                                ),
                                Some(user),
                                || "run SELECT".to_string(),
                            )
                            .err()
                    });
                    if let Some(error) = error {
                        peek.lifecycle
                            .complete(PeekNotification::Error(error.to_string()));
                        return Err(error);
                    }
                }
            }
        }
    }

    /// Creates a PeekClient.
    ///
    /// `catalog` seeds the catalog snapshot cache, so that the session's
    /// first statements don't need a `Command::CatalogSnapshot` round-trip.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        coordinator_client: CoordinatorClient,
        connection_peeks: Arc<ConnectionPeeks>,
        catalog: &Arc<Catalog>,
        storage_collections: StorageCollectionsHandle,
        transient_id_gen: Arc<TransientIdGen>,
        optimizer_metrics: OptimizerMetrics,
        persist_client: PersistClient,
        statement_logging_frontend: StatementLoggingFrontend,
        occ_write_semaphore: Arc<Semaphore>,
        group_commit_notifier: GroupCommitNotifier,
        read_only: bool,
    ) -> Self {
        Self {
            connection_peeks,
            coordinator_client,
            catalog_cache: Arc::downgrade(catalog),
            compute_instances: Default::default(), // lazily populated
            storage_collections,
            transient_id_gen,
            optimizer_metrics,
            statement_logging_frontend,
            oracles: Default::default(), // lazily populated
            persist_client,
            occ_write_semaphore,
            group_commit_notifier,
            read_only,
        }
    }

    pub async fn ensure_compute_instance_client(
        &mut self,
        compute_instance: ComputeInstanceId,
    ) -> Result<InstanceClient, CollectionLookupError> {
        if !self.compute_instances.contains_key(&compute_instance) {
            let client = self
                .call_coordinator(|tx| Command::GetComputeInstanceClient {
                    instance_id: compute_instance,
                    tx,
                })
                .await
                .map_err(|_| CollectionLookupError::InstanceShutDown)??;
            self.compute_instances.insert(compute_instance, client);
        }
        Ok(self
            .compute_instances
            .get(&compute_instance)
            .expect("ensured above")
            .clone())
    }

    pub async fn ensure_oracle(
        &mut self,
        timeline: Timeline,
    ) -> Result<&mut Arc<dyn TimestampOracle<Timestamp> + Send + Sync>, AdapterError> {
        if !self.oracles.contains_key(&timeline) {
            let oracle = self
                .call_coordinator(|tx| Command::GetOracle {
                    timeline: timeline.clone(),
                    tx,
                })
                .await??;
            self.oracles.insert(timeline.clone(), oracle);
        }
        Ok(self.oracles.get_mut(&timeline).expect("ensured above"))
    }

    /// Fetch a snapshot of the catalog.
    ///
    /// Serves from the session-side cache when the catalog's transient
    /// revision is unchanged since the cached snapshot was taken (see
    /// [`Catalog::transient_revision_is_current`]). An unchanged revision
    /// means the cached snapshot is identical to what a fresh fetch would
    /// return. Otherwise falls back to a `Command::CatalogSnapshot`
    /// round-trip and re-populates the cache.
    ///
    /// Cache misses record the round-trip time in the adapter metrics,
    /// labeled by `context`. Hits and misses are counted in
    /// `catalog_snapshot_cache`.
    pub async fn catalog_snapshot(&mut self, context: &str) -> Arc<Catalog> {
        // NOTE: The upgrade can fail even when the revision is unchanged: any
        // in-place mutation of the Coordinator's catalog (including
        // revision-preserving ones) moves it to a new allocation, and the
        // cached allocation is freed once its last user drops. We then fall
        // through to a refetch.
        let cached = self
            .catalog_cache
            .upgrade()
            .filter(|catalog| catalog.transient_revision_is_current());
        if let Some(catalog) = cached {
            self.coordinator_client
                .metrics()
                .catalog_snapshot_cache
                .with_label_values(&[context, "hit"])
                .inc();
            return catalog;
        }

        // The cache is empty, stale, or its allocation is gone: do the
        // round-trip.
        let start = std::time::Instant::now();
        // Session clients keep the coordinator loop alive. A dropped response
        // here therefore indicates an internal lifecycle bug, unlike a
        // background compute lookup racing coordinator shutdown.
        let CatalogSnapshot { catalog } = self
            .call_coordinator(|tx| Command::CatalogSnapshot { tx })
            .await
            .expect("coordinator unexpectedly dropped catalog snapshot response");
        let metrics = self.coordinator_client.metrics();
        metrics
            .catalog_snapshot_seconds
            .with_label_values(&[context])
            .observe(start.elapsed().as_secs_f64());
        metrics
            .catalog_snapshot_cache
            .with_label_values(&[context, "miss"])
            .inc();
        self.catalog_cache = Arc::downgrade(&catalog);
        catalog
    }

    /// Calls the coordinator and returns an error if it drops the response.
    pub(crate) async fn call_coordinator<T, F>(&self, f: F) -> Result<T, AdapterError>
    where
        F: FnOnce(oneshot::Sender<T>) -> Command,
    {
        let (tx, rx) = oneshot::channel();
        self.coordinator_client.send(f(tx));
        Ok(rx.await?)
    }

    /// Adds the `emit_timestamp_notice` notice to `session`: the explanation of
    /// `determination`, the timestamp of a statement that reads `id_bundle`.
    ///
    /// Skips the notice if a collection in `id_bundle` was dropped since the
    /// timestamp was determined: the statement does not depend on the notice,
    /// so it goes on without it.
    pub(crate) async fn add_timestamp_notice(
        &self,
        session: &Session,
        cluster_id: ComputeInstanceId,
        id_bundle: CollectionIdBundle,
        determination: TimestampDetermination,
    ) -> Result<(), AdapterError> {
        // Test-only synchronization point: parks the statement before the
        // coordinator looks up the frontiers of `id_bundle`, so a test can drop
        // one of its collections in between.
        fail::fail_point!("timestamp_notice_before_dispatch");
        let request = self.call_coordinator(|tx| Command::ExplainTimestamp {
            conn_id: session.conn_id().clone(),
            session_wall_time: session.pcx().wall_time,
            cluster_id,
            id_bundle,
            determination,
            tx,
        });
        match request.await? {
            Ok(explanation) => session.add_notice(AdapterNotice::QueryTimestamp { explanation }),
            Err(AdapterError::ConcurrentDependencyDrop { .. }) => {}
            Err(e) => return Err(e),
        }
        Ok(())
    }

    /// The client for sending commands to the coordinator.
    pub(crate) fn coordinator_client(&self) -> &CoordinatorClient {
        &self.coordinator_client
    }

    /// Acquire read holds on the given compute/storage collections, and
    /// determine the smallest common valid write frontier among the specified collections.
    ///
    /// Similar to `Coordinator::acquire_read_holds` and `TimestampProvider::least_valid_write`
    /// combined.
    ///
    /// Note: Unlike the Coordinator/StorageController's `least_valid_write` that treats sinks
    /// specially when fetching storage frontiers (see `mz_storage_controller::collections_frontiers`),
    /// we intentionally do not special‑case sinks here because peeks never read from sinks.
    /// Therefore, using `StorageCollections::collections_frontiers` is sufficient.
    ///
    /// Note: self is taken &mut because of the lazy fetching in `get_compute_instance_client`.
    pub async fn acquire_read_holds_and_least_valid_write(
        &mut self,
        id_bundle: &CollectionIdBundle,
    ) -> Result<(ReadHolds, Antichain<Timestamp>), CollectionLookupError> {
        let mut read_holds = ReadHolds::new();
        let mut upper = Antichain::new();

        if !id_bundle.storage_ids.is_empty() {
            let desired_storage: Vec<_> = id_bundle.storage_ids.iter().copied().collect();
            let storage_read_holds = self
                .storage_collections
                .acquire_read_holds(desired_storage)?;
            read_holds.storage_holds = storage_read_holds
                .into_iter()
                .map(|hold| (hold.id(), hold))
                .collect();

            let storage_ids: Vec<_> = id_bundle.storage_ids.iter().copied().collect();
            for f in self
                .storage_collections
                .collections_frontiers(storage_ids)?
            {
                upper.extend(f.write_frontier);
            }
        }

        for (&instance_id, collection_ids) in &id_bundle.compute_ids {
            let client = self.ensure_compute_instance_client(instance_id).await?;

            for (id, read_hold, write_frontier) in client
                .acquire_read_holds_and_collection_write_frontiers(
                    collection_ids.iter().copied().collect(),
                )
                .await?
            {
                let prev = read_holds
                    .compute_holds
                    .insert((instance_id, id), read_hold);
                assert!(
                    prev.is_none(),
                    "duplicate compute ID in id_bundle {id_bundle:?}"
                );

                upper.extend(write_frontier);
            }
        }

        Ok((read_holds, upper))
    }

    /// Implement a fast-path peek plan.
    /// The slow-path counterpart is `Coordinator::implement_slow_path_peek`.
    ///
    /// Note: self is taken &mut because of the lazy fetching in `get_compute_instance_client`.
    ///
    /// Note: `input_read_holds` has holds for all inputs. For fast-path peeks, this includes the
    /// peek target. For slow-path peeks (to be implemented later), we'll need to additionally call
    /// into the Controller to acquire a hold on the peek target after we create the dataflow.
    ///
    /// Constant peeks leave retirement with the caller. Streaming peeks transfer
    /// it to a frontend lifecycle shared with compute and cancellation.
    pub(crate) async fn implement_fast_path_peek_plan(
        &mut self,
        fast_path: FastPathPlan,
        timestamp: Timestamp,
        finishing: mz_expr::RowSetFinishing,
        compute_instance: ComputeInstanceId,
        target_replica: Option<mz_cluster_client::ReplicaId>,
        intermediate_result_type: mz_repr::SqlRelationType,
        max_result_size: u64,
        max_returned_query_size: Option<u64>,
        row_set_finishing_seconds: Histogram,
        input_read_holds: ReadHolds,
        peek_stash_read_batch_size_bytes: usize,
        peek_stash_read_memory_budget_bytes: usize,
        conn_id: mz_adapter_types::connection::ConnectionId,
        depends_on: std::collections::BTreeSet<mz_repr::GlobalId>,
        watch_set: Option<WatchSetCreation>,
        logging: &mut ExecutionLogging,
        catalog: Arc<Catalog>,
        cancellation_epoch: u64,
        user: &User,
    ) -> Result<crate::ExecuteResponse, AdapterError> {
        // If the dataflow optimizes to a constant expression, we can immediately return the result.
        if let FastPathPlan::Constant(rows_res, _) = fast_path {
            // For constant queries with statement logging, immediately log that
            // dependencies are "ready" (trivially, because there are none).
            if let Some(ref ws) = watch_set {
                self.log_lifecycle_event(
                    ws.logging_id,
                    statement_logging::StatementLifecycleEvent::StorageDependenciesFinished,
                );
                self.log_lifecycle_event(
                    ws.logging_id,
                    statement_logging::StatementLifecycleEvent::ComputeDependenciesFinished,
                );
            }

            let mut rows = match rows_res {
                Ok(rows) => rows,
                Err(e) => return Err(e.into()),
            };
            consolidate(&mut rows);

            let mut results = Vec::new();
            for (row, count) in rows {
                let count = match u64::try_from(count.into_inner()) {
                    Ok(u) => usize::cast_from(u),
                    Err(_) => {
                        return Err(AdapterError::Unstructured(anyhow::anyhow!(
                            "Negative multiplicity in constant result: {}",
                            count
                        )));
                    }
                };
                match std::num::NonZeroUsize::new(count) {
                    Some(nzu) => {
                        results.push((row, nzu));
                    }
                    None => {
                        // No need to retain 0 diffs.
                    }
                };
            }
            let row_collection = RowCollection::new(results, &finishing.order_by);
            return match finishing.finish(
                row_collection,
                max_result_size,
                max_returned_query_size,
                &row_set_finishing_seconds,
            ) {
                Ok((rows, _bytes)) => Ok(Coordinator::send_immediate_rows(rows)),
                // TODO(peek-seq): make this a structured error.
                Err(e) => Err(AdapterError::ResultSize(e)),
            };
        }

        let (peek_target, target_read_hold, literal_constraints, mfp, strategy) = match fast_path {
            FastPathPlan::PeekExisting(_coll_id, idx_id, literal_constraints, mfp) => {
                let peek_target = PeekTarget::Index { id: idx_id };
                let target_read_hold = input_read_holds
                    .compute_holds
                    .get(&(compute_instance, idx_id))
                    .expect("missing compute read hold on PeekExisting peek target")
                    .clone();
                let strategy = statement_logging::StatementExecutionStrategy::FastPath;
                (
                    peek_target,
                    target_read_hold,
                    literal_constraints,
                    mfp,
                    strategy,
                )
            }
            FastPathPlan::PeekPersist(coll_id, literal_constraint, mfp) => {
                let literal_constraints = literal_constraint.map(|r| vec![r]);
                let metadata = self
                    .storage_collections
                    .collection_metadata(coll_id)
                    .map_err(AdapterError::concurrent_dependency_drop_from_collection_missing)?
                    .clone();
                let peek_target = PeekTarget::Persist {
                    id: coll_id,
                    metadata,
                };
                let target_read_hold = input_read_holds
                    .storage_holds
                    .get(&coll_id)
                    .expect("missing storage read hold on PeekPersist peek target")
                    .clone();
                let strategy = statement_logging::StatementExecutionStrategy::PersistFastPath;
                (
                    peek_target,
                    target_read_hold,
                    literal_constraints,
                    mfp,
                    strategy,
                )
            }
            FastPathPlan::Constant(..) => {
                // FastPathPlan::Constant handled above.
                unreachable!()
            }
        };

        let (rows_tx, rows_rx) = oneshot::channel();

        // At this stage we don't know column names for the result because we
        // only know the peek's result type as a bare SqlRelationType.
        let cols = (0..intermediate_result_type.arity()).map(|i| format!("peek_{i}"));
        let result_desc = RelationDesc::new(intermediate_result_type.clone(), cols);

        let client = self
            .ensure_compute_instance_client(compute_instance)
            .await
            .map_err(|error| {
                AdapterError::concurrent_dependency_drop_from_collection_lookup_error(
                    error,
                    compute_instance,
                )
            })?;

        if let Some(watch_set) = watch_set {
            self.call_coordinator(|tx| Command::InstallPeekWatchSets {
                conn_id: conn_id.clone(),
                watch_set,
                tx,
            })
            .await??;
        }
        let peek = self
            .register_peek(
                compute_instance,
                depends_on,
                catalog,
                cancellation_epoch,
                logging,
                true,
                user,
            )
            .await?;

        // Test-only synchronization point: parks a peek between registration
        // and issue, so a test can land a concurrent DROP CLUSTER in this
        // window. Used by
        // workflow_test_drop_cluster_during_registered_peeks_fast_path.
        fail::fail_point!("peek_after_register_before_issue");

        let finishing_for_instance = finishing.clone();
        let peek_result = client
            .peek(
                peek_target,
                literal_constraints,
                peek.uuid,
                timestamp,
                result_desc,
                finishing_for_instance,
                mfp,
                target_read_hold,
                target_replica,
                rows_tx,
                Some(Arc::clone(&peek.lifecycle)),
            )
            .await;

        if let Err(err) = peek_result {
            let err = AdapterError::concurrent_dependency_drop_from_instance_peek_error(
                err,
                compute_instance,
            );
            peek.lifecycle
                .complete(PeekNotification::Error(err.to_string()));
            return Err(err);
        }

        let peek_response_stream = create_peek_response_stream(
            rows_rx,
            finishing,
            max_result_size,
            max_returned_query_size,
            row_set_finishing_seconds,
            self.persist_client.clone(),
            peek_stash_read_batch_size_bytes,
            peek_stash_read_memory_budget_bytes,
        );

        Ok(crate::ExecuteResponse::SendingRowsStreaming {
            rows: Box::pin(peek.guard_stream(peek_response_stream)),
            instance_id: compute_instance,
            strategy,
        })
    }

    /// Begins a new statement execution log entry, sampling permitting.
    ///
    /// Only [`ExecutionLogging::take_over`] may call this: an entry that exists
    /// without the session task owning its end would stay unfinished forever.
    fn begin_statement_logging(
        &self,
        session: &mut Session,
        params: &Params,
        logging: &Arc<QCell<PreparedStatementLoggingInfo>>,
        catalog: &Catalog,
        lifecycle_timestamps: Option<LifecycleTimestamps>,
    ) -> StatementLoggingGuard {
        let id = self.statement_logging_frontend.begin_statement_execution(
            session,
            params,
            logging,
            catalog.system_config(),
            lifecycle_timestamps,
        );

        StatementLoggingGuard {
            id,
            log: Arc::clone(&self.statement_logging_frontend.log),
            now: self.statement_logging_frontend.now.clone(),
        }
    }

    /// Log cluster selection for a statement.
    pub(crate) fn log_set_cluster(
        &self,
        id: StatementLoggingId,
        cluster_id: mz_controller_types::ClusterId,
        cluster_name: String,
    ) {
        self.statement_logging_frontend
            .log
            .set_execution_cluster(id, cluster_id, cluster_name);
    }

    /// Log timestamp determination for a statement.
    pub(crate) fn log_set_timestamp(&self, id: StatementLoggingId, timestamp: mz_repr::Timestamp) {
        self.statement_logging_frontend
            .log
            .set_execution_timestamp(id, timestamp);
    }

    /// Log transient index ID for a statement.
    pub(crate) fn log_set_transient_index_id(
        &self,
        id: StatementLoggingId,
        transient_index_id: mz_repr::GlobalId,
    ) {
        self.statement_logging_frontend
            .log
            .set_execution_transient_index(id, transient_index_id);
    }

    /// Returns the watch set that reports when the dependencies of a logged
    /// statement have caught up to its timestamp. Returns `None` if they
    /// already have, after recording that.
    pub(crate) fn dependency_watch_set(
        &self,
        id: StatementLoggingId,
        catalog_state: &CatalogState,
        input_id_bundle: &CollectionIdBundle,
        determination: &TimestampDetermination,
    ) -> Option<WatchSetCreation> {
        // The determination's upper is not beyond any input's write frontier.
        // Once every input is complete at the timestamp, the statement no
        // longer waits for anything, whatever the frontiers of the
        // collections that those inputs are derived from.
        //
        // NOTE: `respond_immediately` is true for every read without a
        // timestamp. Such a read still waits for its inputs' frontiers to
        // become empty, which is what comparing against the maximum timestamp
        // checks.
        let timestamp = determination.timestamp_context.timestamp_or_default();
        if !determination.upper.less_equal(&timestamp) {
            use statement_logging::StatementLifecycleEvent::*;
            self.log_lifecycle_event(id, StorageDependenciesFinished);
            self.log_lifecycle_event(id, ComputeDependenciesFinished);
            return None;
        }
        Some(WatchSetCreation::new(
            id,
            catalog_state,
            input_id_bundle,
            timestamp,
        ))
    }

    /// Log a statement lifecycle event.
    pub(crate) fn log_lifecycle_event(
        &self,
        id: StatementLoggingId,
        event: statement_logging::StatementLifecycleEvent,
    ) {
        let when = (self.statement_logging_frontend.now)();
        self.statement_logging_frontend
            .log
            .record_lifecycle_event(id, &event, when);
    }
}

/// Owns cleanup while sequencing and while the returned response is in flight.
#[derive(Debug)]
pub struct PeekHandle {
    pub(crate) uuid: Uuid,
    pub(crate) lifecycle: Arc<PeekLifecycle>,
}

/// Dropping read-only sequencing is safe. An unrelated coordinator-owned
/// side effect must instead produce its definitive result once dispatched.
pub(crate) struct PeekCancelSafety(AtomicBool);

impl PeekCancelSafety {
    pub(crate) fn new() -> Self {
        Self(AtomicBool::new(true))
    }

    pub(crate) fn delegate_side_effect(&self) {
        self.0.store(false, Ordering::Relaxed);
    }

    pub(crate) fn can_abort(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

impl PeekHandle {
    pub(crate) fn guard_stream<S>(
        self,
        stream: S,
    ) -> impl futures::Stream<Item = crate::PeekResponseUnary> + Send + Sync
    where
        S: futures::Stream<Item = crate::PeekResponseUnary> + Send + Sync,
    {
        async_stream::stream! {
            let peek = self;
            futures::pin_mut!(stream);
            while let Some(response) = futures::StreamExt::next(&mut stream).await {
                // Instance shutdown can close the response channel without a
                // controller notification. Finishing errors after a normal
                // completion cannot change the already-retired outcome.
                if let crate::PeekResponseUnary::Error(error) = &response {
                    peek.lifecycle.complete(PeekNotification::Error(error.to_string()));
                }
                yield response;
            }
        }
    }
}

impl Drop for PeekHandle {
    fn drop(&mut self) {
        self.lifecycle.cancel(PeekResponse::Canceled);
    }
}

/// RAII guard owning a frontend statement-logging lifecycle.
///
/// Unless logging responsibility is handed off via
/// [`defuse`](StatementLoggingGuard::defuse), the guard ensures that every
/// statement whose beginning was logged also has its end logged, even on early-return, panic, or mid-flight
/// drop of the enclosing future: if the guard is dropped without being defused,
/// it emits `StatementEndedExecutionReason::Aborted`.
///
/// When the guard is `defuse`d, some other component (e.g. the protocol layer,
/// for subscribe responses) takes over and logs the end itself.
///
/// For non-sampled statements the guard still exists but carries no id, and
/// retirement / drop are no-ops.
#[must_use = "StatementLoggingGuard must be explicitly retired or handed off; \
              otherwise `Drop` will log the statement as Aborted"]
struct StatementLoggingGuard {
    /// `None` if the statement was not sampled for logging.
    id: Option<StatementLoggingId>,
    log: Arc<StatementLog>,
    now: mz_ore::now::NowFn,
}

impl StatementLoggingGuard {
    /// Arms a guard for the obligation the coordinator armed for `outer`, the
    /// statement whose execution the one we are about to run serves.
    fn adopt(outer: ExecuteContextGuard, peek_client: &PeekClient) -> Self {
        Self {
            id: outer.defuse().retire(),
            log: Arc::clone(&peek_client.statement_logging_frontend.log),
            now: peek_client.statement_logging_frontend.now.clone(),
        }
    }

    /// Returns the logging id, if this statement is being logged.
    fn id(&self) -> Option<StatementLoggingId> {
        self.id
    }

    /// Retires the guard with an explicit end-execution reason.
    /// A no-op if the guard was defused or the statement is not sampled.
    fn retire(mut self, reason: statement_logging::StatementEndedExecutionReason) {
        self.emit(reason);
    }

    /// Turns the obligation back into its transferable form, disarming this
    /// guard.
    fn release(mut self) -> ExecuteContextExtra {
        ExecuteContextExtra::new(self.id.take())
    }

    /// Hands off logging responsibility without emitting an end-execution
    /// event. Call this at the point where another component takes over
    /// end-of-execution logging. Afterwards the guard is inert.
    fn defuse(&mut self) {
        self.id = None;
    }

    fn emit(&mut self, reason: statement_logging::StatementEndedExecutionReason) {
        let Some(id) = self.id.take() else {
            return;
        };
        let ended_at = (self.now)();
        self.log.end_execution(id, reason, ended_at);
    }
}

impl Drop for StatementLoggingGuard {
    fn drop(&mut self) {
        // `emit` is a no-op if the guard was already retired or defused (i.e.
        // `id` is `None`).
        self.emit(statement_logging::StatementEndedExecutionReason::Aborted);
    }
}

/// The session task's slot for the end-of-execution obligation of the statement
/// it is running. One slot is held for the whole `SessionClient::execute` call
/// and the session task retires it at exactly one site.
///
/// An empty slot means no log entry exists for this execution, so a fallback to
/// the coordinator lets it begin its own. An occupied slot means the session
/// task owes an end event: [`Self::retire`] pays it, [`Self::release`] transfers
/// it to the coordinator, [`Self::hand_off`] transfers it to a peek lifecycle.
/// [`Self::id`] returning `None` covers both "not sampled" and "the end is
/// logged elsewhere", which want identical treatment everywhere.
pub(crate) struct ExecutionLogging {
    guard: Option<StatementLoggingGuard>,
    /// Whether [`Self::hand_off`] moved the guard out. A log entry exists then,
    /// although `guard` is empty.
    handed_off: bool,
    /// Whether the coordinator must not run this statement, because the session
    /// task has already counted it in the metrics `Coordinator::handle_execute`
    /// maintains. Handing it over afterwards would count it twice.
    coordinator_must_not_run: bool,
}

/// Which statement the session task is taking the log entry over for.
pub(crate) enum TakeOver {
    /// The statement that will run here, so the coordinator must not run it.
    StatementToRun,
    /// A SQL `EXECUTE` that unrolls into an inner statement, for a session task
    /// that will go on to run that inner statement.
    ///
    /// The entry stays armed, so a failure to unroll is recorded against the
    /// `EXECUTE`. Only the `EXECUTE` itself is counted here. The inner
    /// statement is a statement in its own right and is counted wherever it
    /// ends up running, exactly as the coordinator does when it re-dispatches a
    /// `Plan::Execute`, which is why the slot stays releasable.
    UnrolledExecute,
}

impl ExecutionLogging {
    /// Adopts the end-of-execution obligation of an outer statement (a FETCH or
    /// an EXECUTE running its inner statement), or starts out empty when there
    /// is no outer statement.
    pub(crate) fn adopt(outer: Option<ExecuteContextGuard>, peek_client: &PeekClient) -> Self {
        Self {
            guard: outer.map(|outer| StatementLoggingGuard::adopt(outer, peek_client)),
            handed_off: false,
            coordinator_must_not_run: false,
        }
    }

    /// Returns the logging id, if an end event is owed and the statement is
    /// being logged.
    pub(crate) fn id(&self) -> Option<StatementLoggingId> {
        self.guard.as_ref().and_then(|guard| guard.id())
    }

    /// Records that the session task, not the coordinator, is executing `stmt`.
    /// Bumps the counters `Coordinator::handle_execute` would have bumped and
    /// makes sure a log entry exists, inheriting the adopted one if there is
    /// one. `stmt` is `None` for an empty portal, which is logged but not
    /// counted.
    ///
    /// For [`TakeOver::StatementToRun`], every exit after this call must produce
    /// an outcome for the statement: the coordinator will not see it.
    pub(crate) fn take_over(
        &mut self,
        peek_client: &PeekClient,
        session: &mut Session,
        stmt: Option<&Statement<Raw>>,
        params: &Params,
        logging: &Arc<QCell<PreparedStatementLoggingInfo>>,
        catalog: &Catalog,
        lifecycle_timestamps: Option<LifecycleTimestamps>,
        taking_over: TakeOver,
    ) -> Option<StatementLoggingId> {
        self.begin_or_inherit(
            peek_client,
            session,
            params,
            logging,
            catalog,
            lifecycle_timestamps,
        );
        count_statement(session, stmt);
        if matches!(taking_over, TakeOver::StatementToRun) {
            self.coordinator_must_not_run = true;
        }
        self.id()
    }

    /// Makes sure a log entry exists for this execution, keeping an adopted one
    /// if there is one.
    fn begin_or_inherit(
        &mut self,
        peek_client: &PeekClient,
        session: &mut Session,
        params: &Params,
        logging: &Arc<QCell<PreparedStatementLoggingInfo>>,
        catalog: &Catalog,
        lifecycle_timestamps: Option<LifecycleTimestamps>,
    ) {
        if self.guard.is_none() {
            self.guard = Some(peek_client.begin_statement_logging(
                session,
                params,
                logging,
                catalog,
                lifecycle_timestamps,
            ));
        }
    }

    /// Hands the obligation to the coordinator, which retires it once the
    /// statement it dispatches finishes. `None` tells the coordinator to begin
    /// its own entry, `Some` with no id inside tells it that an entry already
    /// exists or that sampling declined.
    #[must_use]
    pub(crate) fn release(&mut self) -> Option<ExecuteContextExtra> {
        if self.coordinator_must_not_run {
            soft_panic_or_log!(
                "statement handed to the coordinator after the session task took it over: \
                 its per-statement metrics are counted twice"
            );
        }
        if self.handed_off {
            return Some(ExecuteContextExtra::new(None));
        }
        self.guard.take().map(|guard| guard.release())
    }

    /// Emits the end event for `result`, if we still owe one.
    pub(crate) fn retire(self, result: &Result<ExecuteResponse, AdapterError>) {
        let Some(guard) = self.guard else {
            return;
        };
        // A defused or released slot owes no end event. Bail before mapping
        // `result` to an end reason, which soft-panics for the responses whose
        // end is logged elsewhere.
        if guard.id().is_none() {
            return;
        }
        guard.retire(end_reason(result));
    }

    /// Leaves the slot inert, for dispatch sites that hand the end of execution
    /// to the protocol layer (subscribes).
    pub(crate) fn defuse(&mut self) {
        if let Some(guard) = self.guard.as_mut() {
            guard.defuse();
        }
    }

    /// Moves the end-of-execution obligation into the returned guard, for a
    /// peek whose lifecycle logs the end. Afterwards the slot behaves as after
    /// [`Self::defuse`]. Returns `None` if no log entry exists.
    fn hand_off(&mut self) -> Option<StatementLoggingGuard> {
        let guard = self.guard.take();
        self.handed_off = guard.is_some();
        guard
    }
}

/// Maps an execution outcome to the reason to record for it.
///
/// The responses whose end is logged elsewhere are filtered out first: their
/// `StatementEndedExecutionReason` conversion panics, and this runs for every
/// statement the session task executes, so that panic would take down the
/// connection.
fn end_reason(
    result: &Result<ExecuteResponse, AdapterError>,
) -> statement_logging::StatementEndedExecutionReason {
    if let Ok(response) = result {
        if terminates_elsewhere(response) {
            soft_panic_or_log!(
                "frontend-sequenced statement still owed an end event while returning {:?}",
                crate::command::ExecuteResponseKind::from(response)
            );
            return statement_logging::StatementEndedExecutionReason::Aborted;
        }
    }
    result.into()
}

/// Bumps `query_total`, as `Coordinator::handle_execute` does for the statements
/// it sequences, `subscribe_outputs` for a subscribe, and `as_of_queries` for an
/// `AS OF` query.
///
/// `stmt` is `None` for an empty portal, which is logged but not counted. The
/// coordinator skips it the same way.
fn count_statement(session: &Session, stmt: Option<&Statement<Raw>>) {
    let Some(stmt) = stmt else {
        return;
    };
    let session_type = metrics::session_type_label_value(session.user());
    session
        .metrics()
        .query_total(&[session_type, metrics::statement_type_label_value(stmt)])
        .inc();
    if let Statement::Subscribe(SubscribeStatement { output, .. })
    | Statement::Copy(CopyStatement {
        relation: CopyRelation::Subscribe(SubscribeStatement { output, .. }),
        ..
    }) = stmt
    {
        session
            .metrics()
            .subscribe_outputs(&[session_type, metrics::subscribe_output_label_value(output)])
            .inc();
    }
    let application_name = ApplicationNameHint::from_str(session.application_name());
    if let Some(labels) = metrics::as_of_query_label_values(session_type, application_name, stmt) {
        session.metrics().as_of_queries(&labels).inc();
    }
}

/// Whether someone else logs the end of execution for `response`: the
/// peek lifecycle, the protocol layer for a subscribe, a
/// FETCH or a COPY FROM. The dispatch sites that produce these defuse the slot,
/// so an armed slot alongside one of them means a dispatch site did not.
fn terminates_elsewhere(response: &ExecuteResponse) -> bool {
    match response {
        ExecuteResponse::SendingRowsStreaming { .. }
        | ExecuteResponse::Subscribing { .. }
        | ExecuteResponse::Fetch { .. }
        | ExecuteResponse::CopyFrom { .. } => true,
        // COPY TO STDOUT of an immediate result terminates here. Anything else
        // it can wrap does not.
        ExecuteResponse::CopyTo { resp, .. } => {
            !matches!(**resp, ExecuteResponse::SendingRowsImmediate { .. })
        }
        _ => false,
    }
}

/// Errors arising during collection lookup in peek client operations.
#[derive(Error, Debug)]
pub enum CollectionLookupError {
    /// The specified compute instance does not exist.
    #[error("instance does not exist: {0}")]
    InstanceMissing(ComputeInstanceId),
    /// The specified compute instance has shut down.
    #[error("the instance has shut down")]
    InstanceShutDown,
    /// The compute collection does not exist.
    #[error("collection does not exist: {0}")]
    CollectionMissing(GlobalId),
}

impl From<InstanceMissing> for CollectionLookupError {
    fn from(error: InstanceMissing) -> Self {
        Self::InstanceMissing(error.0)
    }
}

impl From<InstanceShutDown> for CollectionLookupError {
    fn from(_error: InstanceShutDown) -> Self {
        Self::InstanceShutDown
    }
}

impl From<CollectionMissing> for CollectionLookupError {
    fn from(error: CollectionMissing) -> Self {
        Self::CollectionMissing(error.0)
    }
}

impl From<AcquireReadHoldsError> for CollectionLookupError {
    fn from(error: AcquireReadHoldsError) -> Self {
        match error {
            AcquireReadHoldsError::CollectionMissing(id) => Self::CollectionMissing(id),
            AcquireReadHoldsError::InstanceShutDown => Self::InstanceShutDown,
        }
    }
}

/// Creates an async stream that processes peek responses and yields rows.
#[mz_ore::instrument(level = "debug")]
pub(crate) fn create_peek_response_stream(
    rows_rx: tokio::sync::oneshot::Receiver<PeekResponse>,
    finishing: RowSetFinishing,
    max_result_size: u64,
    max_returned_query_size: Option<u64>,
    duration_histogram: prometheus::Histogram,
    mut persist_client: mz_persist_client::PersistClient,
    peek_stash_read_batch_size_bytes: usize,
    peek_stash_read_memory_budget_bytes: usize,
) -> impl futures::Stream<Item = PeekResponseUnary> {
    async_stream::stream!({
        let result = rows_rx.await;

        let rows = match result {
            Ok(rows) => rows,
            Err(e) => {
                yield PeekResponseUnary::Error(AdapterError::Unstructured(anyhow::anyhow!(e)));
                return;
            }
        };

        match rows {
            PeekResponse::Rows(rows) => {
                let rows = RowCollection::merge_sorted(&rows, &finishing.order_by);
                match finishing.finish(
                    rows,
                    max_result_size,
                    max_returned_query_size,
                    &duration_histogram,
                ) {
                    Ok((rows, _size_bytes)) => yield PeekResponseUnary::Rows(Box::new(rows)),
                    Err(e) => {
                        yield PeekResponseUnary::Error(AdapterError::Unstructured(
                            anyhow::Error::msg(e),
                        ))
                    }
                }
            }
            PeekResponse::Stashed(response) => {
                let response = *response;

                let shard_id = response.shard_id;

                let mut batches = Vec::new();
                for proto_batch in response.batches.into_iter() {
                    let batch =
                        persist_client.batch_from_transmittable_batch(&shard_id, proto_batch);

                    batches.push(batch);
                }
                tracing::trace!(?batches, "stashed peek response");

                let as_of = Antichain::from_elem(mz_repr::Timestamp::default());
                let read_schemas: Schemas<SourceData, ()> = Schemas {
                    id: None,
                    key: Arc::new(response.relation_desc.clone()),
                    val: Arc::new(UnitSchema),
                };

                let mut row_cursor = persist_client
                    .read_batches_consolidated::<_, _, _, i64>(
                        response.shard_id,
                        as_of,
                        read_schemas,
                        batches,
                        |_stats| true,
                        peek_stash_read_memory_budget_bytes,
                    )
                    .await
                    .expect("invalid usage");

                // NOTE: Using the cursor creates Futures that are not Sync,
                // while `ExecuteResponse::SendingRowsStreaming` needs a Sync
                // stream, so a spawned task drives them. The task has the
                // additional benefit that we get to delete batches once we're
                // done.
                //
                // Batch deletion is best-effort, though, and there are
                // multiple known ways in which they can leak, among them:
                //
                // - ProtoBatch is lost in flight
                // - ProtoBatch is lost because when combining PeekResponse
                // from workers a cancellation or error "overrides" other
                // results, meaning we drop them
                // - This task here is not run to completion before it can
                // delete all batches
                //
                // This is semi-ok, because persist needs a reaper of leaked
                // batches already, and so we piggy-back on that, even if it
                // might not exist as of today.
                let (tx, mut rx) = tokio::sync::mpsc::channel(1);
                mz_ore::task::spawn(|| "read_peek_batches", async move {
                    // We always send our inline rows first. Ordering
                    // doesn't matter because we can only be in this case
                    // when there is no ORDER BY.
                    //
                    // We _could_ write these out as a Batch, and include it
                    // in the batches we read via the Consolidator. If we
                    // wanted to get a consistent ordering. That's not
                    // needed for correctness! But might be nice for more
                    // aesthetic reasons.
                    for rows in response.inline_rows {
                        let result = tx.send(rows).await;
                        if result.is_err() {
                            tracing::debug!("receiver went away");
                        }
                    }

                    let mut current_batch = Vec::new();
                    let mut current_batch_size: usize = 0;

                    'outer: while let Some(rows) = row_cursor.next().await {
                        for ((source_data, _val), _ts, diff) in rows {
                            let row = source_data
                                .0
                                .expect("we are not sending errors on this code path");

                            let diff = usize::try_from(diff)
                                .expect("peek responses cannot have negative diffs");

                            if diff > 0 {
                                let diff = NonZeroUsize::new(diff).expect("checked to be non-zero");
                                current_batch_size =
                                    current_batch_size.saturating_add(row.byte_len());
                                current_batch.push((row, diff));
                            }

                            if current_batch_size > peek_stash_read_batch_size_bytes {
                                // We're re-encoding the rows as a RowCollection
                                // here, for which we pay in CPU time. We're in a
                                // slow path already, since we're returning a big
                                // stashed result so this is worth the convenience
                                // of that for now.
                                let result = tx
                                    .send(RowCollection::new(
                                        current_batch.drain(..).collect_vec(),
                                        &[],
                                    ))
                                    .await;
                                if result.is_err() {
                                    tracing::debug!("receiver went away");
                                    // Don't return but break so we fall out to the
                                    // batch delete logic below.
                                    break 'outer;
                                }

                                current_batch_size = 0;
                            }
                        }
                    }

                    if current_batch.len() > 0 {
                        let result = tx.send(RowCollection::new(current_batch, &[])).await;
                        if result.is_err() {
                            tracing::debug!("receiver went away");
                        }
                    }

                    let batches = row_cursor.into_lease();
                    tracing::trace!(?response.shard_id, "cleaning up batches of peek result");
                    for batch in batches {
                        batch.delete().await;
                    }
                });

                assert!(
                    finishing.is_streamable(response.relation_desc.arity()),
                    "can only get stashed responses when the finishing is streamable"
                );

                tracing::trace!("query result is streamable!");

                assert!(finishing.is_streamable(response.relation_desc.arity()));
                let mut incremental_finishing = RowSetFinishingIncremental::new(
                    finishing.offset,
                    finishing.limit,
                    finishing.project,
                    max_returned_query_size,
                );

                let mut got_zero_rows = true;
                while let Some(rows) = rx.recv().await {
                    got_zero_rows = false;

                    let result_rows = incremental_finishing.finish_incremental(
                        rows,
                        max_result_size,
                        &duration_histogram,
                    );

                    match result_rows {
                        Ok(result_rows) => yield PeekResponseUnary::Rows(Box::new(result_rows)),
                        Err(e) => {
                            yield PeekResponseUnary::Error(AdapterError::Unstructured(
                                anyhow::Error::msg(e),
                            ))
                        }
                    }
                }

                // Even when there's zero rows, clients still expect an
                // empty PeekResponse.
                if got_zero_rows {
                    let row_iter = vec![].into_row_iter();
                    yield PeekResponseUnary::Rows(Box::new(row_iter));
                }
            }
            PeekResponse::Canceled => {
                yield PeekResponseUnary::Canceled;
            }
            PeekResponse::Error(e) => {
                yield PeekResponseUnary::Error(e.into());
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use futures::{FutureExt, StreamExt};
    use mz_compute_client::controller::PeekNotification;
    use mz_compute_client::controller::peek_lifecycle::PeekLifecycle;
    use uuid::Uuid;

    use super::{PeekCancelSafety, PeekHandle};

    fn owned_peek() -> (PeekHandle, Arc<Mutex<Vec<PeekNotification>>>) {
        let outcomes = Arc::new(Mutex::new(Vec::new()));
        let retired = Arc::clone(&outcomes);
        let lifecycle = Arc::new(PeekLifecycle::new(move |outcome| {
            retired.lock().expect("test lock poisoned").push(outcome)
        }));
        (
            PeekHandle {
                uuid: Uuid::new_v4(),
                lifecycle,
            },
            outcomes,
        )
    }

    #[mz_ore::test]
    fn unpolled_response_drop_retires_peek() {
        let (peek, outcomes) = owned_peek();
        let stream = peek.guard_stream(futures::stream::pending());
        drop(stream);
        assert_eq!(
            *outcomes.lock().expect("test lock poisoned"),
            vec![PeekNotification::Canceled]
        );
    }

    #[mz_ore::test]
    fn pending_response_drop_retires_peek_once() {
        let (peek, outcomes) = owned_peek();
        let lifecycle = Arc::clone(&peek.lifecycle);
        let mut stream = Box::pin(peek.guard_stream(futures::stream::pending()));
        assert!(stream.next().now_or_never().is_none());
        drop(stream);
        lifecycle.complete(PeekNotification::Success {
            rows: 1,
            result_size: 8,
        });
        assert_eq!(
            *outcomes.lock().expect("test lock poisoned"),
            vec![PeekNotification::Canceled]
        );
    }

    #[mz_ore::test(tokio::test)]
    async fn closed_instance_response_retires_error_before_stream_drop() {
        let (peek, outcomes) = owned_peek();
        let error = crate::AdapterError::Internal("instance stopped".into());
        let message = error.to_string();
        let mut stream =
            Box::pin(
                peek.guard_stream(futures::stream::iter([crate::PeekResponseUnary::Error(
                    error,
                )])),
            );
        assert!(matches!(
            stream.next().await,
            Some(crate::PeekResponseUnary::Error(_))
        ));
        drop(stream);
        assert_eq!(
            *outcomes.lock().expect("test lock poisoned"),
            vec![PeekNotification::Error(message)]
        );
    }

    #[mz_ore::test(tokio::test)]
    async fn finishing_error_does_not_overwrite_controller_retirement() {
        let (peek, outcomes) = owned_peek();
        let success = PeekNotification::Success {
            rows: 1,
            result_size: 8,
        };
        peek.lifecycle.complete(success.clone());
        let mut stream =
            Box::pin(
                peek.guard_stream(futures::stream::iter([crate::PeekResponseUnary::Error(
                    crate::AdapterError::ResultSize("too large".into()),
                )])),
            );
        assert!(stream.next().await.is_some());
        drop(stream);
        assert_eq!(*outcomes.lock().expect("test lock poisoned"), vec![success]);
    }

    #[mz_ore::test]
    fn dispatched_non_peek_side_effect_must_not_be_aborted() {
        let safety = PeekCancelSafety::new();
        assert!(safety.can_abort());
        safety.delegate_side_effect();
        assert!(!safety.can_abort());
    }
}
