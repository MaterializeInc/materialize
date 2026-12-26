// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Support for checking whether clusters/collections are caught up during a 0dt
//! deployment.
//!
//! During a zero-downtime upgrade the new `environmentd` boots read-only and
//! reports "ready to promote" once its clusters have caught up with the leader
//! generation. A task spawned by [`Coordinator::spawn_caught_up_check_task`]
//! runs that check on an interval (see
//! [`WITH_0DT_DEPLOYMENT_CAUGHT_UP_CHECK_INTERVAL`]). We call one such run a
//! "tick", and the term is used throughout this module.
//!
//! Each tick the task reads the leader's Persist collections, then asks the
//! coordinator to capture local state and issue hydration requests. The task
//! awaits the replies, classifies the clusters and applies the stability gate.
//! None of those waits run on the coordinator loop.
//!
//! A point-in-time caught-up check is not enough on its own: a crash- or
//! OOM-looping replica can momentarily look hydrated and caught-up, and cutting
//! over right then drops us straight into a crashing replica. On top of the
//! per-tick caught-up classification we therefore run a stability gate. A
//! caught-up cluster is ready only once every replica is `Online` and every
//! non-exempt replica has had its non-ignored collections hydrated for a
//! configurable period, capped for young replicas by [`observe_stability`].
//!
//! Each replica reports its hydration times in its
//! `mz_compute_hydration_times_per_worker` introspection log. The log lives in
//! the replica process. It survives environmentd restarts, because a restarted
//! environmentd reconciles with the same replica processes and they keep
//! compatible dataflows, so a DDL-triggered restart does not restart the
//! period. A dataflow that changed rehydrates and restarts it. The log dies
//! with the process, so a restarted replica must hydrate again and establish
//! a new observation period, subject to the young-replica cap.
//!
//! Hydration times come from the replica's clock, while the period is measured
//! against environmentd's. A replica clock that runs ahead only lengthens the
//! wait, but one that runs behind shortens the period by the skew. We rely on
//! hosts keeping their clocks in sync.
//!
//! A replica without introspection logging cannot report hydration times. It
//! only has to be `Online`. Leader-relative exemptions are defined by
//! [`LeaderHydration::replica_has_unhydrated_collection`].

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use differential_dataflow::lattice::Lattice as _;
use futures::{StreamExt, future};
use itertools::Itertools;
use mz_adapter_types::dyncfgs::{
    ENABLE_0DT_CAUGHT_UP_REPLICA_STATUS_CHECK, ENABLE_0DT_CAUGHT_UP_STABILITY_CHECK,
    WITH_0DT_CAUGHT_UP_CHECK_ALLOWED_LAG, WITH_0DT_CAUGHT_UP_CHECK_CUTOFF,
    WITH_0DT_CAUGHT_UP_CHECK_STABILITY_PERIOD, WITH_0DT_DEPLOYMENT_CAUGHT_UP_CHECK_INTERVAL,
};
use mz_catalog::builtin::{
    MZ_CATALOG_SERVER_CLUSTER, MZ_CLUSTER_REPLICA_FRONTIERS, MZ_CLUSTER_REPLICA_STATUS_HISTORY,
    MZ_COMPUTE_HYDRATION_TIMES,
};
use mz_catalog::memory::objects::Cluster;
use mz_compute_client::controller::CollectionReadiness;
use mz_compute_client::controller::error::CollectionMissing;
use mz_compute_client::logging::{ComputeLog, LogVariant};
use mz_controller::clusters::ClusterStatus;
use mz_controller_types::{ClusterId, ReplicaId};
use mz_orchestrator::OfflineReason;
use mz_ore::channel::trigger::Trigger;
use mz_ore::now::EpochMillis;
use mz_ore::task;
use mz_repr::{GlobalId, Row, Timestamp};
use mz_storage_client::storage_collections::StorageCollections;
use timely::progress::{Antichain, Timestamp as _};
use tokio::sync::oneshot;

use crate::PeekClient;
use crate::catalog::Catalog;
use crate::command::{CatalogSnapshot, Command};
use crate::coord::{ClusterReplicaStatuses, Coordinator, Message};

/// How long the stability gate waits for an internal query.
///
/// Timeout drops the query without canceling its peek. See
/// [`PeekClient::background_peek`] for the lifetime of retained resources.
const STABILITY_QUERY_TIMEOUT: Duration = Duration::from_secs(5);

/// Returns a query for when a replica last finished hydrating an export.
///
/// It returns no row if the replica has reported no non-transient export.
/// Otherwise its one row says whether the export is in `ignored`, which holds
/// only when every reported export is, and its hydration time: NULL if some
/// export not in `ignored` is not hydrated on some worker, else the latest
/// time one of them hydrated.
///
/// NOTE: This must stay a fast-path peek, an index scan plus a finishing, so
/// that it does not install a dataflow on every replica on every tick.
/// Aggregates would make it a slow-path peek.
fn hydration_query(ignored: &BTreeSet<GlobalId>) -> String {
    let is_ignored = if ignored.is_empty() {
        "false".to_string()
    } else {
        let ids = ignored.iter().map(|id| format!("'{id}'")).join(", ");
        format!("export_id IN ({ids})")
    };
    format!(
        "SELECT {is_ignored} AS ignored, hydrated_at \
        FROM mz_introspection.mz_compute_hydration_times_per_worker \
        WHERE export_id NOT LIKE 't%' \
        ORDER BY ignored, hydrated_at DESC NULLS FIRST LIMIT 1"
    )
}

/// Context needed to check whether clusters/collections are caught up.
#[derive(Debug)]
pub struct CaughtUpCheckContext {
    /// A trigger that signals that all clusters/collections have been caught
    /// up.
    pub trigger: Trigger,
    /// Collections to exclude from the caught up check, such as collections that can't advance
    /// their write frontier in read-only mode during a 0dt upgrade.
    pub exclude_collections: BTreeSet<GlobalId>,
}

/// Requests local controller state without waiting for external reads.
#[derive(Debug)]
pub struct CaughtUpCheckRequest {
    exclude_collections: Arc<BTreeSet<GlobalId>>,
    tx: oneshot::Sender<CaughtUpCheck>,
}

/// Inputs owned by one background check.
#[derive(Debug)]
struct CaughtUpCheck {
    catalog: Arc<Catalog>,
    now: EpochMillis,
    clusters: BTreeMap<ClusterId, Result<ClusterSnapshot, anyhow::Error>>,
}

struct LeaderSnapshot {
    frontiers: BTreeMap<GlobalId, Antichain<Timestamp>>,
    /// The leader's clock: the upper of `mz_cluster_replica_frontiers`, the collection that
    /// `frontiers` is read from.
    ///
    /// The leader advances that upper to its wall clock every second, even when it has nothing to
    /// write. A read-only process never advances it (see the storage controller's
    /// `collection_mgmt`). So while the leader is down, this stays at the leader's last second.
    ///
    /// NOTE: the newest of `frontiers` is no substitute: a collection such as a `REFRESH` MV holds
    /// its frontier at its next refresh, which can be far ahead of the leader's clock.
    clock: Timestamp,
    hydration: LeaderHydration,
    unhydrated_collections: BTreeSet<GlobalId>,
    problematic_replicas: BTreeSet<ReplicaId>,
}

#[derive(Debug)]
struct ClusterSnapshot {
    replicas: BTreeMap<ReplicaId, ReplicaTarget>,
    ignored_compute_collections: BTreeSet<GlobalId>,
    collections: Vec<(GlobalId, Antichain<Timestamp>, CollectionType)>,
    compute_hydration: oneshot::Receiver<BTreeMap<GlobalId, Result<bool, CollectionMissing>>>,
}

#[derive(Debug)]
enum CollectionType {
    Storage { hydrated: bool },
    Compute,
}

/// The cluster classification and stability inputs for one tick.
#[derive(Debug)]
struct CaughtUpSnapshot {
    now: EpochMillis,
    /// Whether every cluster is caught up or ignored.
    all_caught_up: bool,
    stability_check_enabled: bool,
    stability_period_ms: u64,
    /// Every caught-up cluster. Empty when the stability check is disabled.
    caught_up_clusters: BTreeMap<ClusterId, CaughtUpCluster>,
}

/// A caught-up cluster, as the stability gate needs to know it.
#[derive(Debug)]
struct CaughtUpCluster {
    /// Compute collections the classification ignored, which therefore need not
    /// hydrate.
    ignored_compute_collections: BTreeSet<GlobalId>,
    replicas: BTreeMap<ReplicaId, ReplicaTarget>,
}

/// What the coordinator knows about a replica of a caught-up cluster, and so
/// whether the stability gate has to ask it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplicaTarget {
    /// See [`ReplicaHealth::NotOnline`].
    NotOnline,
    /// See [`ReplicaHealth::Exempt`].
    Exempt,
    /// The replica is `Online` and has to report its hydration times.
    Ask,
}

/// How a cluster relates to the 0dt caught-up check on a given tick.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ClusterCaughtUpStatus {
    /// Hydrated and within lag, apart from `ignored_compute_collections`.
    /// Subject to the stability gate.
    CaughtUp {
        /// Compute collections the classification ignored, see
        /// [`CaughtUpCluster::ignored_compute_collections`].
        ignored_compute_collections: BTreeSet<GlobalId>,
    },
    /// Excluded by the existing checks (no replicas, or hopelessly behind with
    /// only crash/OOM-looping replicas). Does not block readiness and is not
    /// health-gated, so we keep ignoring clusters that are already unhealthy in
    /// the leader environment.
    Ignored,
    /// Not yet caught up. Blocks readiness.
    NotCaughtUp,
}

/// What the stability gate knows about one replica on a given tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplicaHealth {
    /// The replica is not currently `Online`.
    NotOnline,
    /// The replica is `Online`, but has not hydrated everything it hosts, or
    /// did not answer the hydration query.
    NotHydrated,
    /// The replica has been healthy since this wall-clock time.
    HealthySince(EpochMillis),
    /// The replica is `Online` and exempt from the hydration stability check.
    Exempt,
}

/// Why a caught-up cluster is being held back by the stability gate on a given
/// tick. Recorded so we can log the cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StabilityBlocker {
    /// Not all replicas are currently `Online`.
    NotOnline,
    /// Some replica has not hydrated everything it hosts.
    NotHydrated,
    /// Every replica is healthy, but not yet for the required period.
    WithinPeriod,
}

/// Outcome of folding a cluster's replica health.
#[derive(Debug, Clone, Copy)]
struct StabilityObservation {
    /// How long the cluster has been stable, in milliseconds. `None` when some
    /// replica has no evidence of health.
    stable_for_ms: Option<u64>,
    /// Why the cluster is held back. `None` once it is ready.
    blocked_by: Option<StabilityBlocker>,
}

/// Folds the health of a cluster's replicas into the gate's verdict.
///
/// Each replica waits for the configured period, capped at its creation age
/// when it hydrated. Missing or invalid creation evidence retains the full
/// period. Replica clocks running behind shorten the wait by their skew.
fn observe_stability(
    replicas: &[(ReplicaHealth, Option<EpochMillis>)],
    now: EpochMillis,
    period_ms: u64,
) -> StabilityObservation {
    let blocked = |blocker| StabilityObservation {
        stable_for_ms: None,
        blocked_by: Some(blocker),
    };
    if replicas.is_empty()
        || replicas
            .iter()
            .any(|(health, _)| *health == ReplicaHealth::NotOnline)
    {
        return blocked(StabilityBlocker::NotOnline);
    }
    let mut stable_since = EpochMillis::MIN;
    let mut within_period = false;
    for (health, created_at) in replicas {
        match health {
            ReplicaHealth::HealthySince(since) => {
                stable_since = stable_since.max(*since);
                // Freeze the age at hydration. Using its current age makes
                // the required period grow as quickly as the observed period.
                let required = match created_at {
                    Some(created) if created <= since && *since <= now => {
                        period_ms.min(since - created)
                    }
                    _ => period_ms,
                };
                within_period |= now.saturating_sub(*since) < required;
            }
            ReplicaHealth::Exempt => {}
            ReplicaHealth::NotOnline | ReplicaHealth::NotHydrated => {
                return blocked(StabilityBlocker::NotHydrated);
            }
        }
    }
    let stable_for_ms = now.saturating_sub(stable_since.min(now));
    StabilityObservation {
        stable_for_ms: Some(stable_for_ms),
        blocked_by: within_period.then_some(StabilityBlocker::WithinPeriod),
    }
}

/// The part of the caught-up check that runs in its own task: it asks replicas
/// for their hydration times and applies the stability gate.
struct StabilityGate {
    client: PeekClient,
    replica_created_at: BTreeMap<ReplicaId, EpochMillis>,
}

impl StabilityGate {
    /// Returns whether `snapshot` shows every cluster ready for promotion.
    async fn ready(&mut self, snapshot: CaughtUpSnapshot) -> bool {
        fail::fail_point!("0dt_caught_up_check", |_| false);
        let CaughtUpSnapshot {
            now,
            all_caught_up,
            stability_check_enabled,
            stability_period_ms,
            caught_up_clusters,
        } = snapshot;
        // Disabling the stability check is a fleet-wide break-glass that makes
        // caught-up clusters ready without waiting on replica health. While
        // some cluster is not caught up, readiness is blocked anyway, so no
        // replica needs to be asked.
        if !all_caught_up || !stability_check_enabled {
            tracing::info!(all_ready = %all_caught_up, "checked caught-up status of clusters");
            return all_caught_up;
        }

        // Missing evidence keeps the full period. Retry until every queried
        // user replica has a creation time, since catalog views may hydrate late.
        if caught_up_clusters.values().any(|cluster| {
            cluster.replicas.iter().any(|(id, target)| {
                id.is_user()
                    && *target == ReplicaTarget::Ask
                    && !self.replica_created_at.contains_key(id)
            })
        }) {
            self.load_replica_creation_times().await;
        }
        let answers = self.ask_replicas(&caught_up_clusters).await;

        let mut all_ready = true;
        for (cluster_id, cluster) in caught_up_clusters {
            let health: BTreeMap<_, _> = cluster
                .replicas
                .iter()
                .map(|(replica_id, target)| {
                    let replica_health = match target {
                        ReplicaTarget::NotOnline => ReplicaHealth::NotOnline,
                        ReplicaTarget::Exempt => ReplicaHealth::Exempt,
                        ReplicaTarget::Ask => answers
                            .get(replica_id)
                            .copied()
                            .unwrap_or(ReplicaHealth::NotHydrated),
                    };
                    (*replica_id, replica_health)
                })
                .collect();

            let replica_health = health
                .iter()
                .map(|(id, health)| (*health, self.replica_created_at.get(id).copied()))
                .collect_vec();
            let observation = observe_stability(&replica_health, now, stability_period_ms);
            if let Some(reason) = observation.blocked_by {
                all_ready = false;
                tracing::debug!(
                    %cluster_id,
                    ?reason,
                    replicas = ?health,
                    stable_for_ms = ?observation.stable_for_ms,
                    required_period_ms = stability_period_ms,
                    "cluster is caught up but not yet stable for the required period"
                );
            }
        }

        tracing::info!(%all_ready, "checked caught-up status of clusters");
        all_ready
    }

    async fn load_replica_creation_times(&mut self) {
        let query = async {
            let CatalogSnapshot { catalog } = self
                .client
                .call_coordinator(|tx| Command::CatalogSnapshot { tx })
                .await?;
            let cluster = catalog.resolve_builtin_cluster(&MZ_CATALOG_SERVER_CLUSTER);
            let replica = cluster.replicas().next().ok_or_else(|| {
                crate::AdapterError::Internal("catalog server has no replicas".into())
            })?;
            let (cluster_id, replica_id) = (cluster.id, replica.replica_id);
            drop(catalog);
            self.client.background_peek(
                "SELECT replica_id, created_at FROM mz_internal.mz_cluster_replica_history WHERE dropped_at IS NULL",
                cluster_id, replica_id,
            ).await
        };
        match tokio::time::timeout(STABILITY_QUERY_TIMEOUT, query).await {
            Ok(Ok(rows)) => {
                for row in rows {
                    let mut values = row.iter();
                    let id = values.next().expect("replica_id");
                    let created = values.next().expect("created_at");
                    if id.is_null() || created.is_null() {
                        continue;
                    }
                    if let (Ok(id), Ok(created)) = (
                        id.unwrap_str().parse::<ReplicaId>(),
                        u64::try_from(created.unwrap_timestamptz().timestamp_millis()),
                    ) {
                        self.replica_created_at.insert(id, created);
                    }
                }
            }
            Ok(Err(error)) => {
                tracing::warn!(%error, "replica creation query failed; retaining full stability period")
            }
            Err(_) => {
                tracing::warn!("replica creation query timed out; retaining full stability period")
            }
        }
    }

    /// Asks every [`ReplicaTarget::Ask`] replica, concurrently, when it last
    /// finished hydrating an export.
    async fn ask_replicas(
        &self,
        clusters: &BTreeMap<ClusterId, CaughtUpCluster>,
    ) -> BTreeMap<ReplicaId, ReplicaHealth> {
        let queries = clusters.iter().flat_map(|(&cluster_id, cluster)| {
            let sql = hydration_query(&cluster.ignored_compute_collections);
            cluster
                .replicas
                .iter()
                .filter(|(_, target)| **target == ReplicaTarget::Ask)
                .map(move |(&replica_id, _)| {
                    let mut client = self.client.clone();
                    let sql = sql.clone();
                    async move {
                        let query = client.background_peek(&sql, cluster_id, replica_id);
                        let answer = tokio::time::timeout(STABILITY_QUERY_TIMEOUT, query).await;
                        let health = match answer {
                            Ok(Ok(rows)) => replica_health(&rows),
                            Ok(Err(error)) => {
                                tracing::warn!(
                                    %cluster_id, %replica_id, %error, "hydration query failed"
                                );
                                ReplicaHealth::NotHydrated
                            }
                            Err(_elapsed) => {
                                tracing::warn!(%cluster_id, %replica_id, "hydration query timed out");
                                ReplicaHealth::NotHydrated
                            }
                        };
                        (replica_id, health)
                    }
                })
        });
        future::join_all(queries).await.into_iter().collect()
    }
}

/// Interprets the rows of a [`hydration_query`].
fn replica_health(rows: &[Row]) -> ReplicaHealth {
    let Some(row) = rows.first() else {
        // The replica has not reported its exports yet.
        return ReplicaHealth::NotHydrated;
    };
    let mut datums = row.iter();
    let ignored = datums.next().expect("ignored column");
    let hydrated_at = datums.next().expect("hydrated_at column");
    if ignored.unwrap_bool() {
        // The classification ignored every export the replica hosts, so no
        // hydration is left to wait for.
        return ReplicaHealth::Exempt;
    }
    if hydrated_at.is_null() {
        return ReplicaHealth::NotHydrated;
    }
    let millis = hydrated_at.unwrap_timestamptz().timestamp_millis();
    // A time before the epoch is nonsense, and must not read as stable for
    // decades.
    u64::try_from(millis).map_or(ReplicaHealth::NotHydrated, ReplicaHealth::HealthySince)
}

impl Coordinator {
    /// Spawns the task that checks, on an interval, whether all
    /// clusters/collections are caught up, and fires the trigger of
    /// `self.caught_up_check` once they are.
    ///
    /// A no-op when there is no caught-up check, i.e. outside read-only mode.
    pub(crate) fn spawn_caught_up_check_task(&mut self) {
        let Some(CaughtUpCheckContext {
            trigger,
            exclude_collections,
        }) = self.caught_up_check.take()
        else {
            return;
        };
        let exclude_collections = Arc::new(exclude_collections);
        let period = WITH_0DT_DEPLOYMENT_CAUGHT_UP_CHECK_INTERVAL
            .get(self.catalog().system_config().dyncfgs());
        let internal_cmd_tx = self.internal_cmd_tx.clone();
        let mut catalog = self.owned_catalog();
        let storage_collections = Arc::clone(&self.controller.storage_collections);
        let mut gate = StabilityGate {
            client: self.background_peek_client(&self.owned_catalog()),
            replica_created_at: BTreeMap::new(),
        };

        task::spawn(|| "caught_up_check", async move {
            let mut delay = None;
            loop {
                // Leave a full idle period between attempts, including retries.
                // An interval would immediately retry a check that outlasted its period.
                if let Some(delay) = delay {
                    tokio::time::sleep(delay).await;
                }
                delay = Some(period);
                // Sample the leader before local frontiers and hydration. Slow
                // Persist reads must not age local evidence or create artificial lag.
                let leader = match LeaderSnapshot::read(&catalog, &*storage_collections).await {
                    Ok(leader) => leader,
                    Err(error) => {
                        tracing::warn!(%error, "cannot read leader caught-up state");
                        continue;
                    }
                };
                let leader_revision = catalog.transient_revision();
                let (tx, rx) = oneshot::channel();
                let request = CaughtUpCheckRequest {
                    exclude_collections: Arc::clone(&exclude_collections),
                    tx,
                };
                // A failed send or a dropped reply means the coordinator is
                // gone.
                //
                // NOTE: Returning drops `trigger`, which fires it, so a
                // coordinator shutdown reads as caught up.
                if internal_cmd_tx
                    .send(Message::CaughtUpCheck(request))
                    .is_err()
                {
                    return;
                }
                let Ok(check) = rx.await else {
                    return;
                };
                catalog = Arc::clone(&check.catalog);
                // Read-only mode rejects catalog transactions and handles leader DDL
                // by restarting via `check_ddl_changes`. Both revision checks guard
                // against stale evidence if catalog changes are ever applied in place.
                if catalog.transient_revision() != leader_revision {
                    continue;
                }
                let snapshot = check.run(leader).await;
                if gate.ready(snapshot).await && catalog.transient_revision_is_current() {
                    trigger.fire();
                    return;
                }
            }
        });
    }

    /// Captures local state and issues hydration requests without awaiting them.
    pub(crate) fn handle_caught_up_check_request(&self, request: CaughtUpCheckRequest) {
        let CaughtUpCheckRequest {
            exclude_collections,
            tx,
        } = request;
        let clusters = self
            .catalog()
            .clusters()
            .filter(|cluster| cluster.replicas().next().is_some())
            .map(|cluster| {
                (
                    cluster.id,
                    self.caught_up_cluster_snapshot(cluster, &exclude_collections),
                )
            })
            .collect();
        let _ = tx.send(CaughtUpCheck {
            catalog: self.owned_catalog(),
            now: self.now(),
            clusters,
        });
    }

    fn caught_up_cluster_snapshot(
        &self,
        cluster: &Cluster,
        exclude_collections: &BTreeSet<GlobalId>,
    ) -> Result<ClusterSnapshot, anyhow::Error> {
        let has_hydration_log = cluster
            .log_indexes
            .contains_key(&LogVariant::Compute(ComputeLog::HydrationTime));
        let replicas = cluster
            .replicas()
            .map(|replica| {
                let online = self
                    .cluster_replica_statuses
                    .try_get_cluster_replica_statuses(cluster.id, replica.replica_id)
                    .is_some_and(|processes| {
                        !processes.is_empty()
                            && ClusterReplicaStatuses::cluster_replica_status(processes)
                                == ClusterStatus::Online
                    });
                let target = if !online {
                    ReplicaTarget::NotOnline
                } else if !has_hydration_log || !replica.config.compute.logging.enabled() {
                    ReplicaTarget::Exempt
                } else {
                    ReplicaTarget::Ask
                };
                (replica.replica_id, target)
            })
            .collect();
        let mut collections = Vec::new();
        for id in self
            .controller
            .storage
            .active_ingestion_exports(cluster.id)
            .copied()
            .filter(|id| !id.is_transient() && !exclude_collections.contains(id))
        {
            let (_, frontier) = self.controller.storage.collection_frontiers(id)?;
            let hydrated = self.controller.storage.collection_hydrated(id)?;
            collections.push((id, frontier, CollectionType::Storage { hydrated }));
        }
        let mut ignored_compute_collections = BTreeSet::new();
        let mut compute_ids = Vec::new();
        for id in self.controller.compute.collection_ids(cluster.id)? {
            if exclude_collections.contains(&id) {
                ignored_compute_collections.insert(id);
            } else if !id.is_transient() {
                let frontier = self
                    .controller
                    .compute
                    .collection_frontiers(id, Some(cluster.id))?
                    .write_frontier
                    .to_owned();
                collections.push((id, frontier, CollectionType::Compute));
                compute_ids.push(id);
            }
        }
        let compute_hydration = self
            .controller
            .compute
            .collections_hydrated(cluster.id, compute_ids)?;
        Ok(ClusterSnapshot {
            replicas,
            ignored_compute_collections,
            collections,
            compute_hydration,
        })
    }
}

impl LeaderSnapshot {
    async fn read(
        catalog: &Catalog,
        storage_collections: &(dyn StorageCollections + Send + Sync),
    ) -> Result<Self, anyhow::Error> {
        fail::fail_point!("0dt_caught_up_read");
        let replica_frontier_item_id =
            catalog.resolve_builtin_storage_collection(&MZ_CLUSTER_REPLICA_FRONTIERS);
        let replica_frontier_gid = catalog
            .get_entry(&replica_frontier_item_id)
            .latest_global_id();

        // `snapshot_latest` requires that the collection consolidates to a
        // set. `mz_cluster_replica_frontiers` is a controller-managed builtin
        // written with ±1 diffs, so it satisfies that invariant.
        //
        // NOTE: these are the leader's frontiers only because we read the leader's shard.
        // `validate_migration_steps` forbids migrating `mz_cluster_replica_frontiers` for this
        // reason, so a declared migration can't reach here. A test forcing replacement across all
        // builtins bypasses that guard, hands us a shard we write ourselves, and the lag check
        // below then compares this deployment against itself.
        let live_frontiers = storage_collections
            .snapshot_latest(replica_frontier_gid)
            .await
            .context("cannot read mz_cluster_replica_frontiers")?;
        let clock = storage_collections
            .collection_frontiers(replica_frontier_gid)
            .context("cannot read the upper of mz_cluster_replica_frontiers")?
            .write_frontier
            .into_option()
            .context("mz_cluster_replica_frontiers has an empty upper")?;

        let live_frontiers = live_frontiers
            .into_iter()
            .map(|row| {
                let mut iter = row.into_iter();

                let id: GlobalId = iter
                    .next()
                    .expect("missing object id")
                    .unwrap_str()
                    .parse()
                    .expect("cannot parse id");
                let replica_id = iter
                    .next()
                    .expect("missing replica id")
                    .unwrap_str()
                    .to_string();
                let maybe_upper_ts = iter.next().expect("missing upper_ts");
                // The timestamp has a total order, so there can be at
                // most one entry in the upper frontier, which is this
                // timestamp here. And NULL encodes the empty upper
                // frontier.
                let upper_frontier = if maybe_upper_ts.is_null() {
                    Antichain::new()
                } else {
                    let upper_ts = maybe_upper_ts.unwrap_mz_timestamp();
                    Antichain::from_elem(upper_ts)
                };

                (id, replica_id, upper_frontier)
            })
            .collect_vec();

        let leader_hydration = {
            let item_id = catalog.resolve_builtin_storage_collection(&MZ_COMPUTE_HYDRATION_TIMES);
            let id = catalog.get_entry(&item_id).latest_global_id();
            match storage_collections.snapshot_latest(id).await {
                Ok(rows) => LeaderHydration::from_rows(rows),
                Err(error) => {
                    tracing::warn!(%error, "cannot read leader hydration; requiring local hydration");
                    LeaderHydration::default()
                }
            }
        };
        let leader_unhydrated_collections =
            leader_hydration.collections_unhydrated_on_all_hosting_replicas(&live_frontiers);

        let live_collection_frontiers: BTreeMap<_, _> = live_frontiers
            .into_iter()
            .map(|(oid, _replica_id, upper_ts)| (oid, upper_ts))
            .into_grouping_map()
            .fold(
                Antichain::from_elem(Timestamp::minimum()),
                |mut acc, _key, upper| {
                    acc.join_assign(&upper);
                    acc
                },
            )
            .into_iter()
            .collect();

        let problematic_replicas = if ENABLE_0DT_CAUGHT_UP_REPLICA_STATUS_CHECK
            .get(catalog.system_config().dyncfgs())
        {
            Self::analyze_replica_looping(catalog, storage_collections, (catalog.config().now)())
                .await?
        } else {
            BTreeSet::new()
        };
        Ok(Self {
            frontiers: live_collection_frontiers,
            clock,
            hydration: leader_hydration,
            unhydrated_collections: leader_unhydrated_collections,
            problematic_replicas,
        })
    }
}

impl CaughtUpCheck {
    async fn run(mut self, leader: LeaderSnapshot) -> CaughtUpSnapshot {
        let LeaderSnapshot {
            frontiers,
            clock,
            hydration,
            unhydrated_collections,
            problematic_replicas,
        } = leader;
        tracing::debug!(?frontiers, "checking re-hydration status");
        let allowed_lag =
            WITH_0DT_CAUGHT_UP_CHECK_ALLOWED_LAG.get(self.catalog.system_config().dyncfgs());
        let allowed_lag = u64::try_from(allowed_lag.as_millis()).unwrap_or(u64::MAX);

        let cutoff = WITH_0DT_CAUGHT_UP_CHECK_CUTOFF.get(self.catalog.system_config().dyncfgs());
        let cutoff = u64::try_from(cutoff.as_millis()).unwrap_or(u64::MAX);

        let now = self.now;

        let stability_check_enabled =
            ENABLE_0DT_CAUGHT_UP_STABILITY_CHECK.get(self.catalog.system_config().dyncfgs());
        let stability_period =
            WITH_0DT_CAUGHT_UP_CHECK_STABILITY_PERIOD.get(self.catalog.system_config().dyncfgs());
        // Cap rather than panic on an absurdly large configured duration. A
        // period of u64::MAX milliseconds means "effectively never auto-ready",
        // which is the safe, conservative outcome: we won't cut over on our own,
        // and an operator can still force it via skip-catchup.
        let stability_period_ms = u64::try_from(stability_period.as_millis()).unwrap_or(u64::MAX);

        let classification = self
            .classify_clusters(
                allowed_lag.into(),
                cutoff.into(),
                now.into(),
                clock,
                &frontiers,
                &unhydrated_collections,
                &problematic_replicas,
            )
            .await;

        let all_caught_up = classification
            .values()
            .all(|status| *status != ClusterCaughtUpStatus::NotCaughtUp);
        let caught_up_clusters = if stability_check_enabled {
            classification
                .into_iter()
                .filter_map(|(cluster_id, status)| match status {
                    ClusterCaughtUpStatus::CaughtUp {
                        ignored_compute_collections,
                    } => Some((
                        cluster_id,
                        CaughtUpCluster {
                            replicas: self.replica_targets(
                                cluster_id,
                                &hydration,
                                &ignored_compute_collections,
                            ),
                            ignored_compute_collections,
                        },
                    )),
                    _ => None,
                })
                .collect()
        } else {
            BTreeMap::new()
        };

        CaughtUpSnapshot {
            now,
            all_caught_up,
            stability_check_enabled,
            stability_period_ms,
            caught_up_clusters,
        }
    }

    /// Classifies the replicas of a cluster for the stability gate.
    fn replica_targets(
        &self,
        cluster_id: ClusterId,
        leader: &LeaderHydration,
        ignored: &BTreeSet<GlobalId>,
    ) -> BTreeMap<ReplicaId, ReplicaTarget> {
        let cluster = self.clusters[&cluster_id]
            .as_ref()
            .expect("classified cluster");
        cluster
            .replicas
            .iter()
            .map(|(&id, &target)| {
                let target = if target == ReplicaTarget::Ask
                    && leader.replica_has_unhydrated_collection(id, ignored)
                {
                    ReplicaTarget::Exempt
                } else {
                    target
                };
                (id, target)
            })
            .collect()
    }

    /// Classifies every cluster for the caught-up check.
    ///
    /// Informally, a cluster is considered caught-up if it is at least as healthy as its
    /// counterpart in the leader environment. To determine that, we use the following rules:
    ///
    ///  (1) A cluster is caught-up if all non-transient, non-excluded collections installed on it
    ///      are either caught-up or ignored.
    ///  (2) A collection is caught-up when it is (a) hydrated (waived for compute collections
    ///      returned by [`LeaderHydration::collections_unhydrated_on_all_hosting_replicas`]),
    ///      and (b) its write frontier is within
    ///      `allowed_lag` of the "live" frontier, the collection's frontier reported by the leader
    ///      environment. For a collection without one, `leader_clock` stands in (see
    ///      `LeaderSnapshot::clock`). User collections without one skip (b) once `leader_clock`
    ///      itself is more than `allowed_lag` behind `now`, as when the leader is down.
    ///  (3) A collection is ignored if its "live" frontier is behind `now` by more than `cutoff`.
    ///      Such a collection is unhealthy in the leader environment, so we don't care about its
    ///      health in the read-only environment either.
    ///  (4) On a cluster that is crash-looping, all collections are ignored.
    ///
    /// A cluster that is caught-up only because it has no replicas, or because it is hopelessly
    /// behind with only crash/OOM-looping replicas (rule 4), is reported as
    /// [`ClusterCaughtUpStatus::Ignored`] rather than [`ClusterCaughtUpStatus::CaughtUp`]. The
    /// caller does not health-gate ignored clusters, so we keep ignoring clusters that are already
    /// unhealthy in the leader environment.
    async fn classify_clusters(
        &mut self,
        allowed_lag: Timestamp,
        cutoff: Timestamp,
        now: Timestamp,
        leader_clock: Timestamp,
        live_frontiers: &BTreeMap<GlobalId, Antichain<Timestamp>>,
        leader_unhydrated_collections: &BTreeSet<GlobalId>,
        problematic_replicas: &BTreeSet<ReplicaId>,
    ) -> BTreeMap<ClusterId, ClusterCaughtUpStatus> {
        let mut result = BTreeMap::new();
        for (&cluster_id, cluster) in &mut self.clusters {
            let status = match cluster {
                Ok(cluster) => {
                    Self::collections_caught_up(
                        cluster_id,
                        cluster,
                        allowed_lag.clone(),
                        cutoff.clone(),
                        now.clone(),
                        leader_clock,
                        live_frontiers,
                        leader_unhydrated_collections,
                        problematic_replicas,
                    )
                    .await
                }
                Err(error) => Err(anyhow::anyhow!("{error:#}")),
            }
            .unwrap_or_else(|e| {
                tracing::error!(
                    "unexpected error while checking if cluster {} caught up: {e:#}",
                    cluster_id
                );
                ClusterCaughtUpStatus::NotCaughtUp
            });

            if status == ClusterCaughtUpStatus::NotCaughtUp {
                // We log all non-caught-up clusters instead of breaking out early.
                tracing::info!("cluster {} is not caught up", cluster_id);
            }

            result.insert(cluster_id, status);
        }

        result
    }

    /// Classifies the given cluster for the caught-up check.
    ///
    /// See [`Self::classify_clusters`] for details.
    async fn collections_caught_up(
        cluster_id: ClusterId,
        cluster: &mut ClusterSnapshot,
        allowed_lag: Timestamp,
        cutoff: Timestamp,
        now: Timestamp,
        leader_clock: Timestamp,
        live_frontiers: &BTreeMap<GlobalId, Antichain<Timestamp>>,
        leader_unhydrated_collections: &BTreeSet<GlobalId>,
        problematic_replicas: &BTreeSet<ReplicaId>,
    ) -> Result<ClusterCaughtUpStatus, anyhow::Error> {
        if cluster.replicas.is_empty() {
            return Ok(ClusterCaughtUpStatus::Ignored);
        }

        // Check if all replicas in this cluster are crash/OOM-looping. As long
        // as there is at least one healthy replica, the cluster is okay-ish.
        let cluster_has_only_problematic_replicas = cluster
            .replicas
            .keys()
            .all(|id| problematic_replicas.contains(id));
        // A cluster whose collections all exceed the cutoff must not wait on
        // its compute controller.
        let mut hydration = None;
        let mut all_caught_up = true;
        let mut ignored_compute_collections = cluster.ignored_compute_collections.clone();

        for (id, write_frontier, collection_type) in &cluster.collections {
            let id = *id;
            if let Some(live_write_frontier) = live_frontiers.get(&id) {
                // We can't do comparisons and subtractions, so we bump up the live
                // write frontier by the cutoff, and then compare that against
                // `now`.
                let live_write_frontier_plus_cutoff =
                    live_write_frontier.iter().map(|t| t.saturating_add(cutoff));
                let live_write_frontier_plus_cutoff =
                    Antichain::from_iter(live_write_frontier_plus_cutoff);

                let beyond_all_hope = live_write_frontier_plus_cutoff.less_equal(&now);

                if beyond_all_hope && cluster_has_only_problematic_replicas {
                    tracing::info!(
                        ?live_write_frontier,
                        ?cutoff,
                        ?now,
                        "live write frontier of collection {id} is too far behind 'now'"
                    );
                    tracing::info!(
                        "ALL replicas of cluster {} are crash/OOM-looping and it has at least one \
                     collection that is too far behind 'now'; ignoring cluster for caught-up \
                     checks",
                        cluster_id
                    );
                    return Ok(ClusterCaughtUpStatus::Ignored);
                } else if beyond_all_hope {
                    tracing::info!(
                        ?live_write_frontier,
                        ?cutoff,
                        ?now,
                        "live write frontier of collection {id} is too far behind 'now'; \
                     ignoring for caught-up checks"
                    );
                    if matches!(collection_type, CollectionType::Compute) {
                        ignored_compute_collections.insert(id);
                    }
                    continue;
                }
            }
            let collection_hydrated = match collection_type {
                CollectionType::Compute => {
                    if hydration.is_none() {
                        hydration = Some((&mut cluster.compute_hydration).await?);
                    }
                    *hydration.as_ref().expect("hydration received")[&id]
                        .as_ref()
                        .map_err(|_| CollectionMissing(id))?
                }
                CollectionType::Storage { hydrated } => *hydrated,
            };
            let live_write_frontier = match live_frontiers.get(&id) {
                Some(frontier) => frontier,
                None if id.is_user() && leader_clock.saturating_add(allowed_lag) < now => {
                    // The leader can stop between committing DDL and reporting the first
                    // frontier. Only the leader can advance shared shards, so a hydrated
                    // user collection can be stuck behind its clock, even at zero.
                    //
                    // NOTE: A restarting leader also has no user frontiers until it has
                    // recreated its dataflows, but its clock is current.
                    tracing::info!(
                        ?write_frontier,
                        ?collection_hydrated,
                        "user collection {id} not in live frontiers"
                    );
                    all_caught_up &= collection_hydrated;
                    continue;
                }
                None => {
                    // No live frontier to compare against, either because the collection didn't
                    // exist on the leader or because the leader hosts it as something
                    // `mz_cluster_replica_frontiers` doesn't track. A table→MV conversion is the
                    // latter: it keeps the table's `GlobalId`, still a table on the leader, so the
                    // new MV lands here instead of the strong path below.
                    //
                    // Require hydration, not just a write frontier past the minimum. A fresh MV's
                    // sink reaches frontier 1 after one batch, which would otherwise look caught
                    // up mid-hydration and bring back the cut-over spike this gate prevents.
                    // Also require the frontier to be within the allowed lag, the bound the
                    // live-frontier path applies, with `leader_clock` standing in for the missing
                    // live frontier. Hydration is one-shot: a collection that hydrated and then
                    // stalled would otherwise satisfy this branch forever. We don't compare
                    // against `now`: a collection fed by inputs that only the leader advances,
                    // such as the catalog shard, would then lag forever while the leader is down.
                    //
                    // NOTE: there is deliberately no `cutoff` escape hatch here. A frontier frozen
                    // at the minimum is exactly what this gate must catch, so a collection stuck
                    // here blocks promotion until `with_0dt_deployment_max_wait` elapses.
                    let readiness = CollectionReadiness::classify(
                        collection_hydrated,
                        write_frontier,
                        Some((&Antichain::from_elem(leader_clock), allowed_lag)),
                    );

                    tracing::info!(
                        ?write_frontier,
                        ?readiness,
                        ?allowed_lag,
                        ?leader_clock,
                        "collection {id} not in live frontiers"
                    );
                    if write_frontier.less_equal(&Timestamp::minimum())
                        || readiness != CollectionReadiness::Ready
                    {
                        all_caught_up = false;
                    }
                    continue;
                }
            };

            let unhydrated_on_leader = matches!(collection_type, CollectionType::Compute)
                && leader_unhydrated_collections.contains(&id);
            let readiness = CollectionReadiness::classify(
                collection_hydrated || unhydrated_on_leader,
                write_frontier,
                Some((live_write_frontier, allowed_lag)),
            );

            // We don't expect collections to get hydrated, ingestions to be
            // started, etc. when they are already at the empty write frontier.
            if live_write_frontier.is_empty() || readiness == CollectionReadiness::Ready {
                // Carry hydration waivers into the per-replica stability check.
                if (readiness != CollectionReadiness::Ready || !collection_hydrated)
                    && matches!(collection_type, CollectionType::Compute)
                {
                    ignored_compute_collections.insert(id);
                }
                // This is a bit spammy, but log caught-up collections while we
                // investigate why environments are cutting over but then a lot
                // of compute collections are _not_ in fact hydrated on
                // clusters.
                tracing::debug!(
                    %id,
                    ?readiness,
                    ?write_frontier,
                    ?live_write_frontier,
                    ?allowed_lag,
                    %cluster_id,
                    "collection is caught up");
            } else {
                // We are not within the allowed lag, or not hydrated!
                //
                // We continue with our loop instead of breaking out early, so
                // that we log all non-caught-up replicas.
                tracing::info!(
                    %id,
                    ?readiness,
                    ?write_frontier,
                    ?live_write_frontier,
                    ?allowed_lag,
                    %cluster_id,
                    "collection is not caught up"
                );
                all_caught_up = false;
            }
        }

        Ok(if all_caught_up {
            ClusterCaughtUpStatus::CaughtUp {
                ignored_compute_collections,
            }
        } else {
            ClusterCaughtUpStatus::NotCaughtUp
        })
    }
}

impl LeaderSnapshot {
    /// Analyzes replica status history to detect replicas that are
    /// crash-looping or OOM-looping.
    ///
    /// A replica is considered problematic if it has multiple OOM kills in a
    /// short-ish window.
    async fn analyze_replica_looping(
        catalog: &Catalog,
        storage_collections: &(dyn StorageCollections + Send + Sync),
        now: EpochMillis,
    ) -> Result<BTreeSet<ReplicaId>, anyhow::Error> {
        // Look back 1 day for patterns.
        let lookback_window: u64 = Duration::from_secs(24 * 60 * 60)
            .as_millis()
            .try_into()
            .expect("fits into u64");
        let min_timestamp = now.saturating_sub(lookback_window);
        let min_timestamp_dt = mz_ore::now::to_datetime(min_timestamp);

        // Get the replica status collection GlobalId
        let replica_status_item_id =
            catalog.resolve_builtin_storage_collection(&MZ_CLUSTER_REPLICA_STATUS_HISTORY);
        let replica_status_gid = catalog
            .get_entry(&replica_status_item_id)
            .latest_global_id();

        // Acquire a read hold to determine the as_of timestamp for snapshot_and_stream
        let read_holds = storage_collections
            .acquire_read_holds(vec![replica_status_gid])
            .context("cannot acquire read hold for mz_cluster_replica_status_history")?;
        let read_hold = if let Some(read_hold) = read_holds.into_iter().next() {
            read_hold
        } else {
            anyhow::bail!("mz_cluster_replica_status_history is not readable");
        };

        let as_of = read_hold
            .since()
            .iter()
            .next()
            .cloned()
            .context("mz_cluster_replica_status_history is closed")?;

        let mut replica_statuses_stream = storage_collections
            .snapshot_and_stream(replica_status_gid, as_of)
            .await
            .context("cannot read mz_cluster_replica_status_history")?;

        let mut replica_problem_counts: BTreeMap<ReplicaId, u32> = BTreeMap::new();

        while let Some((source_data, _ts, diff)) = replica_statuses_stream.next().await {
            // Only process inserts (positive diffs)
            if diff <= 0 {
                continue;
            }

            // Extract the Row from SourceData
            let row = match source_data.0 {
                Ok(row) => row,
                Err(err) => {
                    // This builtin collection shouldn't have errors, so we at
                    // least log an error so that tests or sentry will notice.
                    tracing::error!(
                        collection = MZ_CLUSTER_REPLICA_STATUS_HISTORY.name,
                        ?err,
                        "unexpected error in builtin collection"
                    );
                    continue;
                }
            };

            let mut iter = row.into_iter();

            let replica_id: ReplicaId = iter
                .next()
                .expect("missing replica_id")
                .unwrap_str()
                .parse()
                .expect("must parse as replica ID");
            let _process_id = iter.next().expect("missing process_id").unwrap_uint64();
            let status = iter
                .next()
                .expect("missing status")
                .unwrap_str()
                .to_string();
            let reason_datum = iter.next().expect("missing reason");
            let reason = if reason_datum.is_null() {
                None
            } else {
                Some(reason_datum.unwrap_str().to_string())
            };
            let occurred_at = iter
                .next()
                .expect("missing occurred_at")
                .unwrap_timestamptz();

            // Only consider events within the time window and that are problematic
            if occurred_at.naive_utc() >= min_timestamp_dt.naive_utc() {
                if Self::is_problematic_status(&status, reason.as_deref()) {
                    *replica_problem_counts.entry(replica_id).or_insert(0) += 1;
                }
            }
        }

        // Filter to replicas with 3 or more problematic events.
        let result = replica_problem_counts
            .into_iter()
            .filter_map(|(replica_id, count)| {
                if count >= 3 {
                    tracing::info!(
                        "Detected problematic cluster replica {}: {} problematic events in last {:?}",
                        replica_id,
                        count,
                        Duration::from_millis(lookback_window)
                    );
                    Some(replica_id)
                } else {
                    None
                }
            })
            .collect();

        // Explicitly keep the read hold alive until this point.
        drop(read_hold);

        Ok(result)
    }

    /// Determines if a replica status indicates a problematic state that could
    /// indicate looping.
    fn is_problematic_status(_status: &str, reason: Option<&str>) -> bool {
        // For now, we only look at the reason, but we could change/expand this
        // if/when needed.
        if let Some(reason) = reason {
            return reason == OfflineReason::OomKilled.to_string();
        }

        false
    }
}

/// The leader's hydration reports, read from its `mz_compute_hydration_times`.
#[derive(Debug, Default)]
struct LeaderHydration {
    hydrated_on_any_replica: BTreeSet<GlobalId>,
    /// (Collection ID, replica ID) pairs explicitly reported as unhydrated.
    unhydrated_replica_collections: BTreeSet<(GlobalId, String)>,
}

impl LeaderHydration {
    fn from_rows(rows: Vec<Row>) -> Self {
        let mut leader = Self::default();
        for row in rows {
            let mut values = row.iter();
            let replica = values
                .next()
                .expect("missing replica_id")
                .unwrap_str()
                .to_owned();
            let id: GlobalId = values
                .next()
                .expect("missing object_id")
                .unwrap_str()
                .parse()
                .expect("valid object ID");
            if values.next().expect("missing time_ns").is_null() {
                leader.unhydrated_replica_collections.insert((id, replica));
            } else {
                leader.hydrated_on_any_replica.insert(id);
            }
        }
        leader
    }

    /// Returns the collections that every frontier-hosting leader replica
    /// explicitly reports unhydrated.
    ///
    /// Missing reports or frontiers grant no waiver. A hydrated report from any
    /// replica vetoes the waiver, even if that replica has no frontier report.
    fn collections_unhydrated_on_all_hosting_replicas(
        &self,
        frontiers: &[(GlobalId, String, Antichain<Timestamp>)],
    ) -> BTreeSet<GlobalId> {
        let mut collections = BTreeMap::new();
        for (id, replica, _) in frontiers {
            let all_unhydrated = collections.entry(*id).or_insert(true);
            *all_unhydrated &= !self.hydrated_on_any_replica.contains(id)
                && self
                    .unhydrated_replica_collections
                    .contains(&(*id, replica.clone()));
        }
        collections
            .into_iter()
            .filter_map(|(id, unhydrated)| unhydrated.then_some(id))
            .collect()
    }

    /// Returns whether leader replica `replica_id` explicitly reports at least
    /// one collection outside `ignored` as unhydrated.
    ///
    /// The leader snapshot has per-collection reports, not a separate replica
    /// hydration signal. The gate uses these as a proxy: a replica is fully
    /// hydrated only when all its non-ignored collections are hydrated. One
    /// unhydrated collection therefore waives the incoming replica's stability
    /// wait, since the leader lacks a fully hydrated counterpart. Missing
    /// reports grant no exemption.
    fn replica_has_unhydrated_collection(
        &self,
        replica_id: ReplicaId,
        ignored: &BTreeSet<GlobalId>,
    ) -> bool {
        let replica_id = replica_id.to_string();
        self.unhydrated_replica_collections
            .iter()
            .any(|(id, replica)| *replica == replica_id && !ignored.contains(id))
    }
}

#[cfg(test)]
mod tests {
    use mz_dyncfg::ConfigUpdates;
    use mz_repr::Datum;
    use mz_repr::adt::timestamp::CheckedTimestamp;

    use super::*;

    use ReplicaHealth::{Exempt, HealthySince, NotHydrated, NotOnline};

    #[mz_ore::test(tokio::test)]
    async fn classification_waits_for_hydration_and_rejects_lost_responses() {
        use futures::poll;
        use std::task::Poll;

        for response in [
            Some(Ok(true)),
            Some(Err(CollectionMissing(GlobalId::User(1)))),
            None,
        ] {
            let id = GlobalId::User(1);
            let (tx, rx) = oneshot::channel();
            let mut cluster = ClusterSnapshot {
                replicas: BTreeMap::from([(ReplicaId::User(1), ReplicaTarget::Ask)]),
                ignored_compute_collections: BTreeSet::new(),
                collections: vec![(
                    id,
                    Antichain::from_elem(100.into()),
                    CollectionType::Compute,
                )],
                compute_hydration: rx,
            };
            let frontiers = BTreeMap::from([(id, Antichain::from_elem(100.into()))]);
            let empty = BTreeSet::new();
            let problematic = BTreeSet::new();
            let check = CaughtUpCheck::collections_caught_up(
                ClusterId::User(1),
                &mut cluster,
                0.into(),
                1000.into(),
                100.into(),
                100.into(),
                &frontiers,
                &empty,
                &problematic,
            );
            tokio::pin!(check);
            assert!(matches!(poll!(&mut check), Poll::Pending));
            let success = matches!(response, Some(Ok(true)));
            match response {
                Some(response) => tx
                    .send(BTreeMap::from([(id, response)]))
                    .expect("classification still holds the receiver"),
                None => drop(tx),
            }
            let result = check.await;
            if success {
                assert_eq!(
                    result.expect("hydration reply succeeds"),
                    ClusterCaughtUpStatus::CaughtUp {
                        ignored_compute_collections: BTreeSet::new(),
                    }
                );
            } else {
                assert!(
                    result.is_err(),
                    "missing hydration evidence must not authorize promotion"
                );
            }
        }
    }

    #[mz_ore::test(tokio::test)]
    async fn cutoff_exemptions_do_not_wait_for_hydration() {
        use futures::FutureExt;

        let id = GlobalId::User(1);
        let replica = ReplicaId::User(1);
        for problematic in [BTreeSet::new(), BTreeSet::from([replica])] {
            let (_tx, rx) = oneshot::channel();
            let mut cluster = ClusterSnapshot {
                replicas: BTreeMap::from([(replica, ReplicaTarget::Ask)]),
                ignored_compute_collections: BTreeSet::new(),
                collections: vec![(id, Antichain::from_elem(0.into()), CollectionType::Compute)],
                compute_hydration: rx,
            };
            let status = CaughtUpCheck::collections_caught_up(
                ClusterId::User(1),
                &mut cluster,
                0.into(),
                100.into(),
                100.into(),
                100.into(),
                &BTreeMap::from([(id, Antichain::from_elem(0.into()))]),
                &BTreeSet::new(),
                &problematic,
            )
            .now_or_never()
            .expect("ignored collections must not wait for hydration")
            .expect("ignored collections need no hydration evidence");
            let expected = if problematic.is_empty() {
                ClusterCaughtUpStatus::CaughtUp {
                    ignored_compute_collections: BTreeSet::from([id]),
                }
            } else {
                ClusterCaughtUpStatus::Ignored
            };
            assert_eq!(status, expected);
        }
    }

    #[mz_ore::test(tokio::test)]
    async fn only_user_collections_without_a_live_frontier_skip_the_lag_check() {
        use futures::FutureExt;

        let leader_clock = Timestamp::from(1_000);
        // With an allowed lag of 100, the leader still counts as running at 1_100.
        let running = Timestamp::from(1_100);
        let down = Timestamp::from(1_000_000);

        let builtin = GlobalId::System(1);
        let reported = GlobalId::User(1);
        let unreported = GlobalId::User(2);
        let live_frontiers = BTreeMap::from([(reported, Antichain::from_elem(leader_clock))]);
        for (now, id, write_frontier, hydrated, caught_up) in [
            (down, builtin, 950, true, true),
            (down, builtin, 500, true, false),
            (down, reported, 500, true, false),
            (down, unreported, 500, true, true),
            (down, unreported, 0, true, true),
            (down, unreported, 0, false, false),
            (running, unreported, 500, true, false),
        ] {
            let (_tx, rx) = oneshot::channel();
            let mut cluster = ClusterSnapshot {
                replicas: BTreeMap::from([(ReplicaId::System(1), ReplicaTarget::Ask)]),
                ignored_compute_collections: BTreeSet::new(),
                collections: vec![(
                    id,
                    Antichain::from_elem(write_frontier.into()),
                    CollectionType::Storage { hydrated },
                )],
                compute_hydration: rx,
            };
            let status = CaughtUpCheck::collections_caught_up(
                ClusterId::System(1),
                &mut cluster,
                100.into(),
                now,
                now,
                leader_clock,
                &live_frontiers,
                &BTreeSet::new(),
                &BTreeSet::new(),
            )
            .now_or_never()
            .expect("storage collections need no hydration reply")
            .expect("classification succeeds");
            assert_eq!(
                matches!(status, ClusterCaughtUpStatus::CaughtUp { .. }),
                caught_up,
                "{id} at {write_frontier}, hydrated={hydrated}, now={now}"
            );
        }
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)]
    async fn oversized_allowed_lag_and_cutoff_saturate() {
        Catalog::with_debug(|catalog| async move {
            let catalog = Arc::new(catalog);
            let id = GlobalId::User(1);
            let live = Timestamp::from(1_793_885_845_000);
            let now = 1_793_885_846_000;
            // The first duration fits a `u64` of milliseconds, the second does not.
            for duration in [Duration::from_millis(u64::MAX), Duration::MAX] {
                let mut updates = ConfigUpdates::default();
                updates.add(&WITH_0DT_CAUGHT_UP_CHECK_ALLOWED_LAG, duration);
                updates.add(&WITH_0DT_CAUGHT_UP_CHECK_CUTOFF, duration);
                updates.apply(catalog.system_config().dyncfgs());

                for (hydrated, write_frontier, caught_up, property) in [
                    (true, Timestamp::from(1), true, "accepts any lag"),
                    (false, live, false, "ignores no collection"),
                ] {
                    let (_tx, rx) = oneshot::channel();
                    let cluster = ClusterSnapshot {
                        replicas: BTreeMap::from([(ReplicaId::User(1), ReplicaTarget::Ask)]),
                        ignored_compute_collections: BTreeSet::new(),
                        collections: vec![(
                            id,
                            Antichain::from_elem(write_frontier),
                            CollectionType::Storage { hydrated },
                        )],
                        compute_hydration: rx,
                    };
                    let check = CaughtUpCheck {
                        catalog: Arc::clone(&catalog),
                        now,
                        clusters: BTreeMap::from([(ClusterId::User(1), Ok(cluster))]),
                    };
                    let leader = LeaderSnapshot {
                        frontiers: BTreeMap::from([(id, Antichain::from_elem(live))]),
                        clock: live,
                        hydration: LeaderHydration::default(),
                        unhydrated_collections: BTreeSet::new(),
                        problematic_replicas: BTreeSet::new(),
                    };
                    assert_eq!(
                        check.run(leader).await.all_caught_up,
                        caught_up,
                        "a configured {duration:?} {property}"
                    );
                }
            }
        })
        .await;
    }

    #[mz_ore::test]
    fn collection_hydration_waiver_requires_complete_leader_reports() {
        let frontier = |id, replica: &str| {
            (
                GlobalId::User(id),
                replica.to_owned(),
                Antichain::from_elem(Timestamp::from(100)),
            )
        };
        let row = |id: &str, replica: &str, time| {
            Row::pack_slice(&[Datum::String(replica), Datum::String(id), time])
        };
        let frontiers = vec![
            frontier(1, "u10"),
            frontier(1, "u11"),
            frontier(2, "u10"),
            frontier(2, "u11"),
            frontier(3, "u10"),
            frontier(3, "u11"),
            frontier(4, "u10"),
            frontier(5, "u10"),
        ];
        let rows = vec![
            row("u1", "u10", Datum::Null),
            row("u1", "u11", Datum::Null),
            row("u2", "u10", Datum::Null),
            row("u2", "u11", Datum::UInt64(7)),
            row("u3", "u10", Datum::Null), // u11 has not reported.
            row("u4", "u10", Datum::Null),
            row("u4", "u12", Datum::UInt64(9)),
            // u5 has no hydration reports. u6 has no frontier.
            row("u6", "u10", Datum::Null),
        ];
        assert_eq!(
            LeaderHydration::from_rows(rows)
                .collections_unhydrated_on_all_hosting_replicas(&frontiers),
            BTreeSet::from([GlobalId::User(1)])
        );
        assert!(
            LeaderHydration::default()
                .collections_unhydrated_on_all_hosting_replicas(&frontiers)
                .is_empty()
        );
    }

    #[mz_ore::test]
    fn replica_hydration_exemption_requires_an_unhydrated_collection_report() {
        let row = |id: &str, replica: &str, time| {
            Row::pack_slice(&[Datum::String(replica), Datum::String(id), time])
        };
        let leader = LeaderHydration::from_rows(vec![
            row("u1", "u10", Datum::UInt64(7)),
            row("u2", "u10", Datum::UInt64(7)),
            row("u1", "u11", Datum::UInt64(7)),
            row("u2", "u11", Datum::Null),
            row("u3", "u12", Datum::Null),
        ]);
        let none = BTreeSet::new();
        let replica = ReplicaId::User;
        assert!(
            !leader.replica_has_unhydrated_collection(replica(10), &none),
            "fully hydrated"
        );
        assert!(leader.replica_has_unhydrated_collection(replica(11), &none));
        assert!(
            !leader.replica_has_unhydrated_collection(
                replica(12),
                &BTreeSet::from([GlobalId::User(3)])
            ),
            "unhydrated only for an ignored collection"
        );
        assert!(
            !leader.replica_has_unhydrated_collection(replica(13), &none),
            "no reports"
        );
    }

    #[mz_ore::test]
    fn stable_since_latest_replica() {
        let period_ms = 1000;
        let replicas = [
            (HealthySince(100), None),
            (HealthySince(500), None),
            (Exempt, None),
        ];
        let observation = observe_stability(&replicas, 1499, period_ms);
        assert_eq!(observation.stable_for_ms, Some(999));
        assert_eq!(observation.blocked_by, Some(StabilityBlocker::WithinPeriod));
        assert_eq!(
            observe_stability(&replicas, 1500, period_ms).blocked_by,
            None
        );
    }

    #[mz_ore::test]
    fn every_replica_needs_evidence() {
        // `NotOnline` wins, because it is the more fundamental problem.
        for (replicas, blocker) in [
            (vec![], StabilityBlocker::NotOnline),
            (
                vec![HealthySince(0), NotOnline],
                StabilityBlocker::NotOnline,
            ),
            (vec![NotHydrated, NotOnline], StabilityBlocker::NotOnline),
            (
                vec![HealthySince(0), NotHydrated],
                StabilityBlocker::NotHydrated,
            ),
            (vec![Exempt, NotHydrated], StabilityBlocker::NotHydrated),
        ] {
            // Even a zero period requires evidence from every replica.
            let evidence = replicas.iter().map(|health| (*health, None)).collect_vec();
            let observation = observe_stability(&evidence, 10_000, 0);
            assert_eq!(observation.blocked_by, Some(blocker), "{replicas:?}");
            assert_eq!(observation.stable_for_ms, None, "{replicas:?}");
        }
    }

    #[mz_ore::test]
    fn replica_clock_ahead_is_clamped() {
        let observation = observe_stability(&[(HealthySince(2000), None)], 1000, 0);
        assert_eq!(observation.stable_for_ms, Some(0));
        assert_eq!(observation.blocked_by, None);
    }

    #[mz_ore::test]
    fn young_replica_has_a_fixed_deadline_until_it_rehydrates() {
        let evidence = [(HealthySince(1010), Some(1000))];
        assert_eq!(
            observe_stability(&evidence, 1019, 1000).blocked_by,
            Some(StabilityBlocker::WithinPeriod)
        );
        assert_eq!(observe_stability(&evidence, 1020, 1000).blocked_by, None);

        let restarted = [(HealthySince(1030), Some(1000))];
        assert_eq!(
            observe_stability(&restarted, 1059, 1000).blocked_by,
            Some(StabilityBlocker::WithinPeriod)
        );
        assert_eq!(observe_stability(&restarted, 1060, 1000).blocked_by, None);
    }

    #[mz_ore::test]
    fn age_cap_does_not_waive_other_replicas_or_missing_health() {
        let young = (HealthySince(1010), Some(1000));
        for other in [
            (HealthySince(1000), Some(0)),
            (HealthySince(1000), None),
            (HealthySince(1000), Some(1001)),
        ] {
            let replicas = [young, other];
            assert_eq!(
                observe_stability(&replicas, 1999, 1000).blocked_by,
                Some(StabilityBlocker::WithinPeriod)
            );
            assert_eq!(observe_stability(&replicas, 2000, 1000).blocked_by, None);
        }
        assert_eq!(
            observe_stability(&[young, (NotOnline, Some(1000))], 2000, 1000).blocked_by,
            Some(StabilityBlocker::NotOnline)
        );
        assert_eq!(
            observe_stability(&[young, (NotHydrated, Some(1000))], 2000, 1000).blocked_by,
            Some(StabilityBlocker::NotHydrated)
        );
        assert_eq!(
            observe_stability(&[(HealthySince(3000), Some(3001))], 2000, 1000).blocked_by,
            Some(StabilityBlocker::WithinPeriod)
        );
    }

    #[mz_ore::test]
    fn hydration_answer_fails_closed() {
        assert_eq!(
            replica_health(&answer(false, Some(1000))),
            HealthySince(1000)
        );
        assert_eq!(
            replica_health(&answer(false, Some(-1))),
            NotHydrated,
            "pre-epoch time"
        );
        assert_eq!(
            replica_health(&answer(false, None)),
            NotHydrated,
            "an export is not hydrated on some worker"
        );
        assert_eq!(replica_health(&[]), NotHydrated, "nothing reported yet");
    }

    #[mz_ore::test]
    fn replica_with_only_ignored_exports_is_exempt() {
        assert_eq!(replica_health(&answer(true, Some(1000))), Exempt);
        assert_eq!(replica_health(&answer(true, None)), Exempt);
    }

    fn answer(ignored: bool, hydrated_at: Option<i64>) -> Vec<Row> {
        let hydrated_at = hydrated_at.map_or(Datum::Null, |millis| {
            let time = chrono::DateTime::from_timestamp_millis(millis).expect("valid time");
            Datum::TimestampTz(CheckedTimestamp::from_timestamplike(time).expect("in range"))
        });
        vec![Row::pack_slice(&[Datum::from(ignored), hydrated_at])]
    }
}
