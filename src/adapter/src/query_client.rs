// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Adapter-owned read protection and query execution, independent of maintained lifecycle.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use differential_dataflow::lattice::Lattice;
use futures::future::{BoxFuture, FutureExt};
use mz_catalog::memory::objects::{CatalogItem, TableDataSource};
use mz_compute_client::protocol::command::Peek;
use mz_compute_client::protocol::response::{PeekError, PeekResponse};
use mz_compute_types::ComputeInstanceId;
use mz_controller_types::ReplicaId;
use mz_ore::tracing::OpenTelemetryContext;
use mz_persist_client::{Diagnostics, PersistClient};
use mz_persist_types::{PersistLocation, ShardId};
use mz_repr::{GlobalId, Timestamp};
use mz_sql::catalog::SessionCatalog;
use mz_storage_client::collection_reader::CollectionReader;
use mz_storage_types::StorageDiff;
use mz_storage_types::controller::{CollectionMetadata, TxnsCodecRow};
use mz_storage_types::sources::SourceData;
use mz_txn_wal::txn_read::TxnsRead;
use timely::PartialOrder;
use timely::progress::Antichain;
use tokio::sync::{OnceCell, oneshot, watch};
use uuid::Uuid;

use crate::catalog::{Catalog, CatalogState};
use crate::command::Command;
use crate::optimize::dataflows::ComputeInstanceSnapshot;
use crate::peek_client::CoordinatorClient;
use crate::{AdapterError, CollectionIdBundle, ReadHolds};

pub(crate) mod compute;
pub(crate) mod connections;
pub(crate) mod dataflows;
pub(crate) mod read_protection;
mod rtr;
mod storage;

use compute::{QueryError, ReplicaQueryClient};
use connections::QueryReplicaConnections;
use read_protection::ClientReadProtection;

#[derive(Debug)]
pub(crate) struct PreparedRead {
    pub(crate) bundle: CollectionIdBundle,
    pub(crate) frontiers: BTreeMap<GlobalId, Timestamp>,
    pub(crate) index_inputs: BTreeMap<GlobalId, BTreeSet<GlobalId>>,
    pub(crate) upper: Antichain<Timestamp>,
    pub(crate) read_ts: Option<Timestamp>,
}

impl PreparedRead {
    /// A definitive permission rejection is retryable only when publication
    /// overtook an observed floor. Repreparation must retain `read_ts`, and the
    /// caller must still validate its timestamp against the resulting holds.
    pub(crate) async fn retry_publication(
        &self,
        client: &QueryClient,
        catalog: &Catalog,
        error: &AdapterError,
    ) -> Result<Option<Self>, AdapterError> {
        let raced = matches!(error, AdapterError::Catalog(error) if matches!(
            &error.kind,
            mz_catalog::memory::error::ErrorKind::Durable(
                mz_catalog::durable::DurableCatalogError::InvalidReadProtection(_)
            )
        )) && self.frontiers.iter().any(|(id, frontier)| {
            catalog
                .state()
                .collection_compaction_bounds()
                .get(id)
                .is_some_and(|bound| !bound.less_equal(frontier))
        });
        if !raced
            || !catalog
                .state()
                .client_incarnations()
                .contains_key(&client.protection.incarnation())
        {
            return Ok(None);
        }
        let fresh = client
            .prepare_read(catalog, &self.bundle, |_| Ok(self.read_ts))
            .await?;
        // Cached grants or unrelated validation failures must not cause an
        // endless retry. A permission race changes acquisition requirements.
        Ok((fresh.frontiers != self.frontiers).then_some(fresh))
    }
}

#[derive(Debug)]
pub(crate) struct QueryClient {
    coordinator: CoordinatorClient,
    pub(crate) protection: ClientReadProtection,
    persist: PersistClient,
    persist_location: PersistLocation,
    txns_shard: ShardId,
    collection_reader: OnceCell<CollectionReader>,
    pub(crate) connections: Arc<QueryReplicaConnections>,
    pending_peeks: Arc<Mutex<BTreeMap<Uuid, watch::Sender<Option<PeekResponse>>>>>,
}

/// Registers cancellation before a peek is visible to adapter bookkeeping.
#[derive(Debug)]
pub(crate) struct QueryPeekRegistration {
    uuid: Uuid,
    pending: Arc<Mutex<BTreeMap<Uuid, watch::Sender<Option<PeekResponse>>>>>,
    canceled: watch::Receiver<Option<PeekResponse>>,
}

impl Drop for QueryPeekRegistration {
    fn drop(&mut self) {
        self.pending
            .lock()
            .expect("query peeks mutex poisoned")
            .remove(&self.uuid);
    }
}

impl QueryClient {
    pub(crate) fn new(
        protection: ClientReadProtection,
        coordinator: CoordinatorClient,
        persist: PersistClient,
        persist_location: PersistLocation,
        txns_shard: ShardId,
        connections: Arc<QueryReplicaConnections>,
    ) -> Self {
        Self {
            coordinator,
            protection,
            persist,
            persist_location,
            txns_shard,
            collection_reader: OnceCell::new(),
            connections,
            pending_peeks: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    pub(crate) fn replica_clients(
        &self,
        cluster: ComputeInstanceId,
        target: Option<ReplicaId>,
    ) -> Vec<ReplicaQueryClient> {
        self.connections.ready_clients(cluster, target)
    }

    /// Join actual output frontiers from hydrated, eligible replicas in this
    /// deployment. `None` means no such observation, not completed output.
    /// Since timestamps are totally ordered, the join preserves per-collection
    /// existential readiness without borrowing progress from an unhydrated replica.
    pub(crate) fn hydrated_output_frontier(
        &self,
        catalog: &Catalog,
        cluster: ComputeInstanceId,
        id: GlobalId,
        target: Option<ReplicaId>,
    ) -> Option<Antichain<Timestamp>> {
        catalog
            .try_get_cluster(cluster)?
            .replicas()
            .filter(|replica| {
                catalog
                    .state()
                    .replica_matches_target(cluster, replica.replica_id, target)
            })
            .flat_map(|replica| self.replica_clients(cluster, Some(replica.replica_id)))
            .filter_map(|client| {
                let observation = client.collection_frontiers(id).ok().flatten()?;
                (observation.hydrated == Some(true))
                    .then_some(observation.output_frontier)
                    .flatten()
            })
            .reduce(|mut frontier, output| {
                frontier.join_assign(&output);
                frontier
            })
    }

    /// Return requested indexes with a nonempty actual read frontier on at least
    /// one ready replica. This only inspects cached observations, without waiting
    /// for replicas or granting read protection.
    pub(crate) fn readable_indexes(
        &self,
        cluster: ComputeInstanceId,
        ids: &BTreeSet<GlobalId>,
    ) -> BTreeSet<GlobalId> {
        let replicas = self.replica_clients(cluster, None);
        ids.iter()
            .copied()
            .filter(|id| {
                replicas.iter().any(|replica| {
                    replica
                        .collection_frontiers(*id)
                        .ok()
                        .flatten()
                        .and_then(|frontiers| frontiers.read_frontier)
                        .is_some_and(|frontier| !frontier.is_empty())
                })
            })
            .collect()
    }

    /// Return indexes whose committed permission supports a maintained plan at
    /// `read_ts`, independently of installation. Replica-local logging indexes
    /// additionally require observed readability because their history is volatile.
    /// Callers must acquire read protection before relying on the selected paths.
    pub(crate) fn maintained_indexes_at(
        &self,
        catalog: &CatalogState,
        cluster: ComputeInstanceId,
        target: Option<ReplicaId>,
        read_ts: Timestamp,
    ) -> BTreeSet<GlobalId> {
        let replicas: Vec<_> = self
            .connections
            .ready_replicas()
            .into_iter()
            .filter(|((owner, replica), _)| {
                *owner == cluster && catalog.replica_matches_target(cluster, *replica, target)
            })
            .map(|(_, client)| client)
            .collect();
        catalog
            .get_entries()
            .filter_map(|(_, entry)| match entry.item() {
                CatalogItem::Index(index) if index.cluster_id == cluster => Some(index.global_id()),
                _ => None,
            })
            .filter(|id| {
                let bound = catalog.collection_compaction_bounds().get(id);
                let entry = catalog.get_entry_by_global_id(id);
                let CatalogItem::Index(index) = entry.item() else {
                    unreachable!("filtered index");
                };
                let volatile = catalog
                    .logical_collection_inputs([index.on])
                    .iter()
                    .any(|input| {
                        matches!(
                            catalog.get_entry_by_global_id(input).item(),
                            CatalogItem::Log(_)
                        )
                    });
                if !volatile {
                    return bound.is_some_and(|bound| bound.less_equal(&read_ts));
                }
                bound.is_none_or(|bound| bound.less_equal(&read_ts))
                    && !replicas.is_empty()
                    && replicas.iter().all(|replica| {
                        replica
                            .collection_frontiers(*id)
                            .ok()
                            .flatten()
                            .and_then(|frontiers| frontiers.read_frontier)
                            .is_some_and(|since| since.less_equal(&read_ts))
                    })
            })
            .collect()
    }

    /// Serving candidates are catalog declarations, independent of installation.
    pub(crate) fn instance_snapshot(
        &self,
        catalog: &Catalog,
        cluster: ComputeInstanceId,
    ) -> ComputeInstanceSnapshot {
        ComputeInstanceSnapshot::new_from_catalog(catalog, cluster)
    }

    /// Whether this replica has hydrated every expected collection and caught up
    /// to the hosting reference replicas within the optional output-lag allowance.
    /// Missing observations are not readiness.
    pub(crate) fn collections_ready_on_replica(
        &self,
        catalog: &Catalog,
        cluster: ComputeInstanceId,
        replica: ReplicaId,
        expected: &BTreeSet<GlobalId>,
        allowed_lag: Option<Timestamp>,
        reference: &BTreeSet<ReplicaId>,
    ) -> bool {
        use mz_compute_client::controller::CollectionReadiness;

        let references: Vec<_> = reference
            .iter()
            .map(|id| {
                let frontiers = self
                    .replica_clients(cluster, Some(*id))
                    .into_iter()
                    .next()
                    .and_then(|client| client.frontiers().ok());
                (*id, frontiers)
            })
            .collect();
        self.replica_clients(cluster, Some(replica))
            .iter()
            .any(|client| {
                client.frontiers().is_ok_and(|frontiers| {
                    let mut unobserved = BTreeSet::new();
                    let mut unhydrated = BTreeSet::new();
                    let mut lagging_ticks = BTreeMap::new();
                    let mut awaiting_completion = BTreeSet::new();
                    // Evaluate every expected export so the probe reports all
                    // reasons for waiting, rather than only the first blocker.
                    for id in expected {
                        let readiness = (|| {
                            let Some(target) = frontiers.get(id) else {
                                return None;
                            };
                            let mut reference_upper = Antichain::from_elem(Timestamp::MIN);
                            let mut has_reference = false;
                            if allowed_lag.is_some() {
                                for (replica_id, frontiers) in &references {
                                    if catalog.try_get_entry_by_global_id(id).is_some_and(|entry| {
                                        match entry.item() {
                                            CatalogItem::MaterializedView(mv) => {
                                                !catalog.state().replica_matches_target(
                                                    mv.cluster_id,
                                                    *replica_id,
                                                    mv.target_replica,
                                                )
                                            }
                                            _ => false,
                                        }
                                    }) {
                                        continue;
                                    }
                                    let Some(output) = frontiers
                                        .as_ref()
                                        .and_then(|frontiers| frontiers.get(id))
                                        .and_then(|frontiers| frontiers.output_frontier.as_ref())
                                    else {
                                        return None;
                                    };
                                    has_reference = true;
                                    reference_upper.join_assign(output);
                                }
                            }
                            let lag = allowed_lag.filter(|_| has_reference);
                            if lag.is_some() && target.output_frontier.is_none() {
                                return None;
                            }
                            Some(CollectionReadiness::classify(
                                target.hydrated == Some(true),
                                target.output_frontier.as_ref().unwrap_or(&reference_upper),
                                lag.map(|lag| (&reference_upper, lag)),
                            ))
                        })();
                        match readiness {
                            Some(CollectionReadiness::Ready) => {}
                            Some(CollectionReadiness::Unhydrated) => {
                                unhydrated.insert(*id);
                            }
                            Some(CollectionReadiness::Lagging { lag: Some(lag) }) => {
                                lagging_ticks.insert(*id, lag);
                            }
                            Some(CollectionReadiness::Lagging { lag: None }) => {
                                awaiting_completion.insert(*id);
                            }
                            None => {
                                unobserved.insert(*id);
                            }
                        }
                    }
                    let ready = unobserved.is_empty()
                        && unhydrated.is_empty()
                        && lagging_ticks.is_empty()
                        && awaiting_completion.is_empty();
                    if !ready {
                        tracing::info!(
                            ?cluster,
                            ?replica,
                            ?reference,
                            ?unobserved,
                            ?unhydrated,
                            ?lagging_ticks,
                            ?awaiting_completion,
                            ?allowed_lag,
                            "collections are not ready on target replica",
                        );
                    }
                    ready
                })
            })
    }

    /// Initializes the independent WAL reader on first use, after WAL bootstrap.
    /// Callers must await this off the coordinator loop, within their read timeout.
    pub(crate) async fn collection_reader(&self) -> &CollectionReader {
        self.collection_reader
            .get_or_init(|| async {
                let txns =
                    TxnsRead::start::<TxnsCodecRow>(self.persist.clone(), self.txns_shard).await;
                CollectionReader::new(self.persist.clone(), txns)
            })
            .await
    }

    pub(crate) fn collection_metadata(
        &self,
        catalog: &Catalog,
        id: GlobalId,
    ) -> Result<CollectionMetadata, AdapterError> {
        let entry = catalog
            .try_get_entry_by_global_id(&id)
            .ok_or_else(|| unavailable(id))?;
        let session = catalog.for_system_session();
        let collection = session
            .try_get_item_by_global_id(&id)
            .ok_or_else(|| unavailable(id))?;
        let relation_desc = if matches!(entry.item(), CatalogItem::Sink(_)) {
            mz_storage_types::sources::kafka::KAFKA_PROGRESS_DESC.clone()
        } else {
            collection
                .relation_desc()
                .ok_or_else(|| unavailable(id))?
                .into_owned()
        };
        let in_txns = matches!(entry.item(), CatalogItem::Table(table)
            if matches!(table.data_source, TableDataSource::TableWrites { .. }));
        Ok(CollectionMetadata {
            persist_location: self.persist_location.clone(),
            data_shard: catalog
                .state()
                .storage_metadata()
                .get_collection_shard(id)?,
            relation_desc,
            txns_shard: in_txns.then_some(self.txns_shard),
        })
    }

    /// Diagnostic observations only. Call off the coordinator, within the
    /// request's cancellation/deadline boundary, and only when requested.
    /// Missing observations are independent for read and write. In particular,
    /// protection grants and catalog permissions are not physical read frontiers.
    pub(crate) async fn explain_timestamp(
        &self,
        catalog: &Catalog,
        conn_id: &mz_adapter_types::connection::ConnectionId,
        session_wall_time: chrono::DateTime<chrono::Utc>,
        bundle: &CollectionIdBundle,
        determination: crate::coord::timestamp_selection::TimestampDetermination,
    ) -> crate::TimestampExplanation {
        use crate::coord::timestamp_selection::TimestampSource;

        let name = |id, kind| {
            let name = catalog
                .try_get_entry_by_global_id(&id)
                .map(|item| {
                    catalog
                        .resolve_full_name(item.name(), Some(conn_id))
                        .to_string()
                })
                .unwrap_or_else(|| id.to_string());
            format!("{name} ({id}, {kind})")
        };
        let mut sources = Vec::new();
        // This cache lasts only for this diagnostic request. Lazy table uppers
        // come from the WAL, but their physical sinces come from their data shards.
        let mut txns_upper = None;
        for id in &bundle.storage_ids {
            let (mut read_frontier, mut write_frontier) = (None, None);
            if let Ok(metadata) = self.collection_metadata(catalog, *id) {
                read_frontier = self
                    .persist
                    .recent_since::<SourceData, (), Timestamp, StorageDiff>(
                        metadata.data_shard,
                        diagnostics(*id),
                    )
                    .await
                    .ok()
                    .map(|f| f.elements().to_vec());
                write_frontier = if let Some(shard) = metadata.txns_shard {
                    if txns_upper.is_none() {
                        txns_upper = Some(
                            self.persist
                                .recent_upper::<SourceData, (), Timestamp, StorageDiff>(
                                    shard,
                                    diagnostics(*id),
                                )
                                .await
                                .ok()
                                .map(|f| f.elements().to_vec()),
                        );
                    }
                    txns_upper.as_ref().expect("observed WAL upper").clone()
                } else {
                    self.persist
                        .recent_upper::<SourceData, (), Timestamp, StorageDiff>(
                            metadata.data_shard,
                            diagnostics(*id),
                        )
                        .await
                        .ok()
                        .map(|f| f.elements().to_vec())
                };
            }
            sources.push(TimestampSource {
                name: name(*id, "storage"),
                read_frontier,
                write_frontier,
            });
        }
        for (cluster, ids) in &bundle.compute_ids {
            let replicas = self.replica_clients(*cluster, None);
            for id in ids {
                let mut since: Option<Antichain<Timestamp>> = None;
                for replica in &replicas {
                    if let Ok(Some(frontiers)) = replica.collection_frontiers(*id)
                        && let Some(frontier) = frontiers.read_frontier
                    {
                        since.get_or_insert_with(Antichain::new).extend(frontier);
                    }
                }
                sources.push(TimestampSource {
                    name: name(*id, "compute"),
                    read_frontier: since.map(|f| f.elements().to_vec()),
                    write_frontier: Self::observed_compute_frontier(&replicas, *id)
                        .map(|f| f.elements().to_vec()),
                });
            }
        }
        crate::TimestampExplanation {
            respond_immediately: determination.respond_immediately(),
            determination,
            sources,
            session_wall_time,
        }
    }

    /// Observes the bundle's write frontier without acquiring read protection.
    /// Storage uppers come from Persist, including the transaction WAL for lazy
    /// tables. Compute uppers use cached observations, taking the maximum across
    /// replicas for each index and then the meet across all bundle members.
    /// An index with no observed upper contributes MIN, not the empty frontier.
    pub(crate) async fn write_frontier(
        &self,
        catalog: &Catalog,
        bundle: &CollectionIdBundle,
    ) -> Result<Antichain<Timestamp>, AdapterError> {
        let mut upper = Antichain::new();
        let mut txns_upper = None;
        for id in &bundle.storage_ids {
            let metadata = self.collection_metadata(catalog, *id)?;
            let write = if let Some(shard) = metadata.txns_shard {
                // Lazy table shards may trail the transaction WAL. Its complete
                // prefix is the logical write frontier, not the data shard upper.
                if txns_upper.is_none() {
                    txns_upper = Some(
                        self.persist
                            .recent_upper::<SourceData, (), Timestamp, StorageDiff>(
                                shard,
                                diagnostics(*id),
                            )
                            .await
                            .map_err(|error| AdapterError::Unstructured(error.into()))?,
                    );
                }
                txns_upper
                    .as_ref()
                    .expect("fetched transaction upper")
                    .clone()
            } else {
                self.persist
                    .recent_upper::<SourceData, (), Timestamp, StorageDiff>(
                        metadata.data_shard,
                        diagnostics(*id),
                    )
                    .await
                    .map_err(|error| AdapterError::Unstructured(error.into()))?
            };
            upper.extend(write);
        }
        for (cluster, ids) in &bundle.compute_ids {
            let replicas = self.replica_clients(*cluster, None);
            for id in ids {
                let write = Self::observed_compute_frontier(&replicas, *id)
                    .unwrap_or_else(|| Antichain::from_elem(Timestamp::MIN));
                upper.extend(write);
            }
        }
        Ok(upper)
    }

    fn observed_compute_frontier(
        replicas: &[ReplicaQueryClient],
        id: GlobalId,
    ) -> Option<Antichain<Timestamp>> {
        let mut upper = None;
        for replica in replicas {
            if let Ok(Some(frontiers)) = replica.collection_frontiers(id)
                && let Some(frontier) = frontiers.write_frontier
                && upper
                    .as_ref()
                    .is_none_or(|current| PartialOrder::less_than(current, &frontier))
            {
                upper = Some(frontier);
            }
        }
        upper
    }

    /// Waits for an actual compute observation, optionally beyond a timestamp.
    /// Unknown installation is not an observation at MIN.
    pub(crate) async fn wait_for_compute_frontier(
        &self,
        cluster: ComputeInstanceId,
        id: GlobalId,
        after: Option<Timestamp>,
    ) -> Antichain<Timestamp> {
        use futures::StreamExt;
        loop {
            let mut topology = self.connections.changes();
            let replicas = self.replica_clients(cluster, None);
            let changes: Vec<_> = replicas
                .iter()
                .map(|replica| replica.frontier_changes())
                .collect();
            if let Some(upper) = Self::observed_compute_frontier(&replicas, id)
                && after.is_none_or(|timestamp| !upper.less_equal(&timestamp))
            {
                return upper;
            }
            let mut notifications: futures::stream::FuturesUnordered<_> = changes
                .into_iter()
                .map(|mut changed| async move {
                    let _ = changed.changed().await;
                })
                .collect();
            tokio::select! {
                _ = topology.changed() => {},
                _ = notifications.next(), if !notifications.is_empty() => {},
                _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {},
            }
        }
    }

    /// Waits for durable storage or observed compute progress, without read holds.
    pub(crate) async fn wait_for_progress(
        &self,
        catalog: &Catalog,
        bundle: &CollectionIdBundle,
        timestamp: Timestamp,
    ) -> Result<(), AdapterError> {
        let mut shards = BTreeSet::new();
        for id in &bundle.storage_ids {
            let metadata = self.collection_metadata(catalog, *id)?;
            shards.insert(metadata.txns_shard.unwrap_or(metadata.data_shard));
        }
        let mut waits: Vec<BoxFuture<'_, Result<(), AdapterError>>> = Vec::new();
        for shard in shards {
            waits.push(
                async move {
                    self.persist
                        .wait_for_upper_past::<SourceData, (), Timestamp, StorageDiff>(
                            shard,
                            &Antichain::from_elem(timestamp),
                            Diagnostics {
                                shard_name: shard.to_string(),
                                handle_purpose: "query progress".into(),
                            },
                        )
                        .await
                        .map_err(|error| AdapterError::Unstructured(error.into()))
                }
                .boxed(),
            );
        }
        for (cluster, ids) in &bundle.compute_ids {
            for id in ids {
                waits.push(
                    async move {
                        self.wait_for_compute_frontier(*cluster, *id, Some(timestamp))
                            .await;
                        Ok(())
                    }
                    .boxed(),
                );
            }
        }
        futures::future::try_join_all(waits).await?;
        Ok(())
    }

    /// Observes candidate frontiers. This method grants no protection.
    /// `timestamp` chooses a desired read time from the observed upper, or None
    /// to reuse an established window without a timestamp preference. Grants
    /// later than that time require fresh permission and storage frontier observations.
    /// The returned floor can exceed the desired time, so callers must validate
    /// timestamp constraints against the acquired holds before reading.
    #[tracing::instrument(level = "debug", skip_all, err(level = "debug"))]
    pub(crate) async fn prepare_read(
        &self,
        catalog: &Catalog,
        bundle: &CollectionIdBundle,
        timestamp: impl FnOnce(&Antichain<Timestamp>) -> Result<Option<Timestamp>, AdapterError>,
    ) -> Result<PreparedRead, AdapterError> {
        let upper = self.write_frontier(catalog, bundle).await?;
        let read_ts = timestamp(&upper)?;
        self.prepare_read_at_upper(catalog, bundle, upper, read_ts)
            .await
    }

    async fn prepare_read_at_upper(
        &self,
        catalog: &Catalog,
        bundle: &CollectionIdBundle,
        upper: Antichain<Timestamp>,
        read_ts: Option<Timestamp>,
    ) -> Result<PreparedRead, AdapterError> {
        let mut index_inputs = BTreeMap::new();
        let mut storage = bundle.storage_ids.clone();
        for (cluster, ids) in &bundle.compute_ids {
            for id in ids {
                let entry = catalog.try_get_entry_by_global_id(id).ok_or_else(|| {
                    tracing::debug!(%id, "read preparation target absent from catalog");
                    unavailable(*id)
                })?;
                let CatalogItem::Index(index) = entry.item() else {
                    tracing::debug!(%id, "read preparation compute target is not an index");
                    return Err(unavailable(*id));
                };
                if index.cluster_id != *cluster || catalog.try_get_cluster(*cluster).is_none() {
                    return Err(unavailable(*id));
                }
                let inputs: BTreeSet<_> = catalog
                    .state()
                    .logical_collection_inputs([index.on])
                    .into_iter()
                    .filter(|input| {
                        !matches!(
                            catalog.get_entry_by_global_id(input).item(),
                            CatalogItem::Log(_)
                        )
                    })
                    .collect();
                storage.extend(inputs.iter().copied());
                index_inputs.insert(*id, inputs);
            }
        }
        let mut frontiers = BTreeMap::new();
        for id in storage {
            let frontier = if let Some(granted) = self.protection.reusable_frontier(id, read_ts) {
                granted
            } else {
                let shard = catalog
                    .state()
                    .storage_metadata()
                    .get_collection_shard(id)?;
                let mut since = self
                    .persist
                    .recent_since::<SourceData, (), Timestamp, StorageDiff>(shard, diagnostics(id))
                    .await
                    .map_err(|error| AdapterError::Unstructured(error.into()))?;
                if let Some(bound) = catalog.state().collection_compaction_bounds().get(&id) {
                    use differential_dataflow::lattice::Lattice;
                    since.join_assign(bound);
                }
                since
                    .into_option()
                    .ok_or_else(|| {
                        tracing::debug!(%id, %shard, "read preparation storage frontier is empty");
                        unavailable(id)
                    })?
                    .max(read_ts.unwrap_or(Timestamp::MIN))
            };
            frontiers.insert(id, frontier);
        }
        for (cluster, ids) in &bundle.compute_ids {
            for id in ids {
                // Permission, not a replica's observed since, defines acquisition.
                // Execution separately checks whether its chosen imports are readable.
                let mut since =
                    if let Some(granted) = self.protection.reusable_frontier(*id, read_ts) {
                        granted
                    } else {
                        let floor = match catalog.state().collection_compaction_bounds().get(id) {
                            Some(bound) => *bound.as_option().ok_or_else(|| unavailable(*id))?,
                            // Logging traces initialize at MIN and are held there until
                            // first permission publication. They have no Persist inputs
                            // and promise no reconstruction across replica incarnations.
                            None if catalog
                                .get_cluster(*cluster)
                                .log_indexes
                                .values()
                                .any(|index| index == id) =>
                            {
                                Timestamp::MIN
                            }
                            None => return Err(unavailable(*id)),
                        };
                        floor.max(read_ts.unwrap_or(Timestamp::MIN))
                    };
                for input in &index_inputs[id] {
                    since = since.max(frontiers[input]);
                }
                frontiers.insert(*id, since);
            }
        }
        Ok(PreparedRead {
            bundle: bundle.clone(),
            frontiers,
            index_inputs,
            upper,
            read_ts,
        })
    }

    pub(crate) async fn acquire_read_holds_and_upper(
        &self,
        catalog: &Catalog,
        bundle: &CollectionIdBundle,
        timestamp: impl FnOnce(&Antichain<Timestamp>) -> Result<Option<Timestamp>, AdapterError>,
    ) -> Result<(ReadHolds, Antichain<Timestamp>), AdapterError> {
        let prepared = self.prepare_read(catalog, bundle, timestamp).await?;
        self.acquire_prepared_read(catalog, prepared).await
    }

    /// Acquires protection using an already observed durable upper. The caller
    /// owns timestamp selection and freshness, and must check the returned holds
    /// before reading. This avoids resampling progress for fixed-cut maintenance.
    pub(crate) async fn acquire_read_holds_at_upper(
        &self,
        catalog: &Catalog,
        bundle: &CollectionIdBundle,
        upper: Antichain<Timestamp>,
        read_ts: Timestamp,
    ) -> Result<ReadHolds, AdapterError> {
        let prepared = self
            .prepare_read_at_upper(catalog, bundle, upper, Some(read_ts))
            .await?;
        Ok(self.acquire_prepared_read(catalog, prepared).await?.0)
    }

    async fn acquire_prepared_read(
        &self,
        catalog: &Catalog,
        prepared: PreparedRead,
    ) -> Result<(ReadHolds, Antichain<Timestamp>), AdapterError> {
        // A planning snapshot can predate incarnation allocation, including a
        // frozen prewarming savepoint. Absence there requires the live writer's
        // validation, not permanent closure or reuse of cached protection.
        if catalog
            .state()
            .client_incarnations()
            .contains_key(&self.protection.incarnation())
            && let Some(holds) = self
                .protection
                .try_acquire(
                    &prepared.bundle,
                    &prepared.frontiers,
                    &prepared.index_inputs,
                )
                .map_err(|error| AdapterError::Unstructured(error.into()))?
        {
            return Ok((holds, prepared.upper));
        }
        // Misses use the adapter's catalog writer. The coordinator re-observes
        // after any pending publication rather than relying on this snapshot.
        let (tx, rx) = oneshot::channel();
        self.coordinator.send(Command::AcquireClientReadProtection {
            incarnation: self.protection.incarnation(),
            bundle: prepared.bundle.clone(),
            read_ts: prepared.read_ts,
            tx,
        });
        let (holds, _) = rx
            .await
            .map_err(|error| AdapterError::Unstructured(error.into()))??;
        // Keep the upper used to choose the acquisition target. Replica changes
        // during publication must not substitute a different timestamp preference.
        Ok((holds, prepared.upper))
    }

    pub(crate) async fn peek(
        &self,
        cluster: ComputeInstanceId,
        target: Option<ReplicaId>,
        peek: Peek,
        mut registration: QueryPeekRegistration,
    ) -> Result<(PeekResponse, OpenTelemetryContext), AdapterError> {
        use futures::StreamExt;
        assert_eq!(registration.uuid, peek.uuid);
        let execute = async {
            let clients = if let mz_compute_client::protocol::command::PeekTarget::Index { id } =
                &peek.target
            {
                self.readable_replicas(cluster, target, &BTreeSet::from([*id]), peek.timestamp)
                    .await?
            } else {
                self.connections.clients(cluster, target).await?
            };
            let mut responses: futures::stream::FuturesUnordered<_> = clients
                .into_iter()
                .map(|client| {
                    let peek = peek.clone();
                    async move { client.peek(peek).await }
                })
                .collect();
            let mut last_error = None;
            while let Some(response) = responses.next().await {
                match response {
                    Ok(response) => return Ok(response),
                    Err(error) => last_error = Some(error),
                }
            }
            Err(AdapterError::Unstructured(
                last_error.map(anyhow::Error::from).unwrap_or_else(|| {
                    anyhow::anyhow!("no query replica is connected for cluster {cluster}")
                }),
            ))
        };
        let canceled = async {
            loop {
                let response = registration.canceled.borrow_and_update().clone();
                if let Some(response) = response {
                    return response;
                }
                registration
                    .canceled
                    .changed()
                    .await
                    .expect("registration retains cancellation sender");
            }
        };
        tokio::select! {
            biased;
            response = canceled => Ok((response, OpenTelemetryContext::obtain())),
            result = execute => finish_peek(result, target),
        }
    }

    /// Creates and peeks transient exports on the same connections. Cancellation
    /// covers admission as well as execution, and dropping the group releases
    /// installed exports and pending creation holds without replaying either.
    pub(crate) async fn peek_dataflow(
        self: &Arc<Self>,
        catalog: Arc<Catalog>,
        cluster: ComputeInstanceId,
        target: Option<ReplicaId>,
        dataflow: mz_compute_types::dataflows::DataflowDescription<
            mz_compute_types::plan::LirRelationExpr,
        >,
        creation_holds: ReadHolds,
        peek: Peek,
        mut registration: QueryPeekRegistration,
    ) -> Result<(PeekResponse, OpenTelemetryContext), AdapterError> {
        use futures::StreamExt;
        assert_eq!(registration.uuid, peek.uuid);
        let execute = async {
            let dataflows = self
                .create_dataflow(catalog, cluster, target, dataflow, creation_holds)
                .await?;
            let mut changes = dataflows.client_changes();
            let mut issued = BTreeSet::new();
            let mut responses = futures::stream::FuturesUnordered::new();
            let mut closed = false;
            let mut last_error = None;
            loop {
                // Mark the watch before inspecting, so an ACK racing inspection
                // either appears in the snapshot or wakes the next iteration.
                changes.borrow_and_update();
                for (replica, client) in dataflows.acknowledged_clients() {
                    if issued.insert(replica) {
                        let peek = peek.clone();
                        responses.push(async move { client.peek(peek).await });
                    }
                }
                if closed && responses.is_empty() {
                    return Err(AdapterError::Unstructured(last_error.unwrap_or_else(
                        || anyhow::anyhow!("all query dataflow connections failed"),
                    )));
                }
                tokio::select! {
                    response = responses.next(), if !responses.is_empty() => {
                        match response.expect("nonempty responses") {
                            // Execution errors and cancellation are terminal too,
                            // matching the controller's first-response arbitration.
                            Ok(response) => return Ok(response),
                            // A local protocol rejection (such as UUID reuse) is
                            // not a connection loss. Its export owner can remain
                            // live indefinitely, so waiting for disconnect would hang.
                            Err(error @ compute::QueryError::Rejected(_)) => {
                                return Err(AdapterError::Unstructured(error.into()));
                            }
                            Err(error) => last_error = Some(anyhow::Error::from(error)),
                        }
                    }
                    result = changes.changed(), if !closed => {
                        closed = result.is_err();
                    }
                }
            }
        };
        let canceled = async {
            loop {
                let response = registration.canceled.borrow_and_update().clone();
                if let Some(response) = response {
                    return response;
                }
                registration
                    .canceled
                    .changed()
                    .await
                    .expect("registration retains cancellation sender");
            }
        };
        tokio::select! {
            biased;
            response = canceled => Ok((response, OpenTelemetryContext::obtain())),
            result = execute => finish_peek(result, target),
        }
    }

    pub(crate) fn register_peek(&self, uuid: Uuid) -> QueryPeekRegistration {
        let (tx, canceled) = watch::channel(None);
        let previous = self
            .pending_peeks
            .lock()
            .expect("query peeks mutex poisoned")
            .insert(uuid, tx);
        assert!(previous.is_none(), "peek UUID cannot be reused");
        QueryPeekRegistration {
            uuid,
            pending: Arc::clone(&self.pending_peeks),
            canceled,
        }
    }

    pub(crate) fn cancel_peek(&self, uuid: Uuid, response: PeekResponse) -> bool {
        if let Some(sender) = self
            .pending_peeks
            .lock()
            .expect("query peeks mutex poisoned")
            .get(&uuid)
        {
            sender.send_replace(Some(response));
            true
        } else {
            false
        }
    }

    /// Query traffic can overtake catalog application on a slow replica. Use
    /// observed readable imports, waiting for missing observations rather than
    /// letting that replica's missing-index error beat a ready sibling's result.
    pub(crate) async fn readable_replicas(
        &self,
        cluster: ComputeInstanceId,
        target: Option<ReplicaId>,
        inputs: &BTreeSet<GlobalId>,
        timestamp: Timestamp,
    ) -> Result<Vec<ReplicaQueryClient>, AdapterError> {
        use futures::StreamExt;
        loop {
            let mut topology = self.connections.changes();
            self.connections.clients(cluster, target).await?;
            let (desired, clients) = self.connections.ready_snapshot(cluster, target);
            if clients.is_empty() {
                continue;
            }
            let pending = desired > clients.len();
            let mut changes: Vec<_> = clients
                .iter()
                .map(|client| client.frontier_changes())
                .collect();
            for changes in &mut changes {
                changes.borrow_and_update();
            }
            let mut unknown = false;
            let mut ready = Vec::new();
            for client in clients {
                if !client.is_connected() {
                    unknown = true;
                    continue;
                }
                let mut readable = true;
                for id in inputs {
                    match client
                        .collection_frontiers(*id)
                        .ok()
                        .flatten()
                        .and_then(|f| f.read_frontier)
                    {
                        Some(since) => readable &= since.less_equal(&timestamp),
                        None => {
                            readable = false;
                            unknown = true;
                        }
                    }
                }
                if readable {
                    ready.push(client);
                }
            }
            if !ready.is_empty() {
                return Ok(ready);
            }
            if !unknown && !pending {
                return Err(AdapterError::CollectionUnreadable {
                    id: inputs
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(", "),
                });
            }
            let mut notifications: futures::stream::FuturesUnordered<_> = changes
                .iter_mut()
                .map(|changes| changes.changed())
                .collect();
            tokio::select! {
                _ = topology.changed() => {},
                _ = notifications.next() => {},
            }
        }
    }
}

fn diagnostics(id: GlobalId) -> Diagnostics {
    Diagnostics {
        shard_name: id.to_string(),
        handle_purpose: "query frontier observation".into(),
    }
}

fn unavailable(id: GlobalId) -> AdapterError {
    AdapterError::CollectionUnreadable { id: id.to_string() }
}

pub(crate) fn is_target_replica_failure(error: &AdapterError, target: Option<ReplicaId>) -> bool {
    target.is_some()
        && matches!(
            error,
            AdapterError::Unstructured(error)
                if matches!(error.downcast_ref::<QueryError>(), Some(QueryError::Disconnected(_)))
        )
}

fn finish_peek(
    result: Result<(PeekResponse, OpenTelemetryContext), AdapterError>,
    target: Option<ReplicaId>,
) -> Result<(PeekResponse, OpenTelemetryContext), AdapterError> {
    // Match controller peeks: losing the selected replica is a terminal execution
    // response, not a failure to plan or admit the query.
    match result {
        Err(error) if is_target_replica_failure(&error, target) => Ok((
            PeekResponse::Error(PeekError::unstructured(
                mz_compute_client::controller::error::ERROR_TARGET_REPLICA_FAILED,
            )),
            OpenTelemetryContext::obtain(),
        )),
        result => result,
    }
}
