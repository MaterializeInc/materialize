// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Adapter-owned writers for webhook and statement-history collections.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::FutureExt;
use futures::future::BoxFuture;
use mz_ore::now::NowFn;
use mz_persist_client::cfg::USE_CRITICAL_SINCE_SNAPSHOT;
use mz_persist_client::write::WriteHandle;
use mz_persist_client::{Diagnostics, PersistClient};
use mz_persist_types::codec_impls::UnitSchema;
use mz_repr::{Diff, GlobalId, Row, Timestamp};
use mz_storage_client::controller::{IntrospectionType, MonotonicAppender};
use mz_storage_client::statistics::{ControllerSourceStatistics, WebhookStatistics};
use mz_storage_types::StorageDiff;
use mz_storage_types::controller::CollectionMetadata;
use mz_storage_types::parameters::StorageParameters;
use mz_storage_types::sources::SourceData;
use timely::progress::Antichain;
use tokio::sync::watch;

use crate::StorageError;
use crate::collection_mgmt::CollectionManager;
use crate::statistics::{self, WebhookStatisticsState};

/// Appends request-side data and advances idle collection uppers while the adapter runs.
///
/// The adapter registers handles from committed metadata. Idle progress pauses
/// when no adapter owns a writer. Read-only writers neither append nor tick,
/// except for explicitly writable migrated system collections.
#[derive(derivative::Derivative)]
#[derivative(Debug)]
pub struct AdapterStorageWriter {
    collections: CollectionManager,
    history_ids: Mutex<BTreeMap<IntrospectionType, GlobalId>>,
    statistics: Arc<Mutex<WebhookStatisticsState>>,
    statistics_interval: watch::Sender<Duration>,
    #[derivative(Debug = "ignore")]
    statistics_tokens: Arc<Mutex<BTreeMap<GlobalId, Box<dyn Any + Send + Sync>>>>,
}

impl AdapterStorageWriter {
    /// Creates a writer with a fixed read-only mode and the supplied clock.
    pub fn new(read_only: bool, now: NowFn) -> Self {
        Self {
            collections: CollectionManager::new(read_only, now, None),
            history_ids: Mutex::new(BTreeMap::new()),
            statistics: Arc::new(Mutex::new(WebhookStatisticsState {
                source_statistics: BTreeMap::new(),
                webhook_statistics: BTreeMap::new(),
            })),
            statistics_interval: watch::channel(StorageParameters::default().statistics_interval).0,
            statistics_tokens: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    /// Registers a webhook collection for appends and automatic idle progress.
    pub fn register_webhook(
        &self,
        id: GlobalId,
        handle: WriteHandle<SourceData, (), Timestamp, StorageDiff>,
    ) {
        self.statistics
            .lock()
            .expect("poisoned")
            .webhook_statistics
            .entry(id)
            .or_default();
        self.collections
            .register_append_only_collection(id, handle, false, None);
    }

    /// Registers a statement-history collection. Migrated system shards may
    /// advance even when the adapter is read-only.
    pub fn register_history(
        &self,
        typ: IntrospectionType,
        id: GlobalId,
        handle: WriteHandle<SourceData, (), Timestamp, StorageDiff>,
        force_writable: bool,
    ) {
        assert!(typ.is_statement_history());
        assert!(!force_writable || id.is_system());
        let mut ids = self.history_ids.lock().expect("poisoned");
        assert!(
            ids.insert(typ, id).is_none(),
            "history type already registered"
        );
        // Statement histories have no bootstrap pruning or status deduplication.
        self.collections
            .register_append_only_collection(id, handle, force_writable, None);
    }

    /// Enqueues history updates with the shared append-only writer's batching.
    /// The adapter must be writable and the type must have been registered from
    /// committed collection metadata, otherwise this panics.
    pub fn append_history(&self, typ: IntrospectionType, updates: Vec<(Row, Diff)>) {
        let ids = self.history_ids.lock().expect("poisoned");
        let id = ids[&typ];
        self.collections
            .blind_write(id, updates.into_iter().map(Into::into).collect());
    }

    /// Returns an appender, or an identifier-missing error for an unregistered ID.
    pub fn monotonic_appender(&self, id: GlobalId) -> Result<MonotonicAppender, StorageError> {
        self.collections.monotonic_appender(id)
    }

    /// Removes the collection and returns a future that waits for its worker to stop.
    ///
    /// Await completion before releasing resources that require the writer to have
    /// stopped. Queued appends may be refused during shutdown.
    pub fn unregister(&self, id: GlobalId) -> BoxFuture<'static, ()> {
        self.history_ids
            .lock()
            .expect("poisoned")
            .retain(|_, gid| *gid != id);
        let mut statistics = self.statistics.lock().expect("poisoned");
        statistics.webhook_statistics.remove(&id);
        statistics.source_statistics.remove(&(id, None));
        self.statistics_tokens.lock().expect("poisoned").remove(&id);
        self.collections.unregister_collection(id)
    }

    /// Updates the batching duration for user collections, including registered ones.
    pub fn update_user_batch_duration(&self, duration: Duration) {
        self.collections.update_user_batch_duration(duration);
    }

    /// Applies adapter-local batching and statistics cadence.
    pub fn update_parameters(&self, parameters: &StorageParameters) {
        self.update_user_batch_duration(parameters.user_storage_managed_collections_batch_duration);
        self.statistics_interval.send_if_modified(|interval| {
            if *interval == parameters.statistics_interval {
                return false;
            }
            *interval = parameters.statistics_interval;
            true
        });
    }

    /// Returns request counters for a committed, registered webhook.
    pub fn statistics(&self, id: GlobalId) -> Result<Arc<WebhookStatistics>, StorageError> {
        self.statistics
            .lock()
            .expect("poisoned")
            .webhook_statistics
            .get(&id)
            .cloned()
            .ok_or(StorageError::IdentifierMissing(id))
    }

    /// Owns the webhook partition of the persisted source statistics relation.
    ///
    /// Call after registering the complete committed webhook inventory, even if
    /// empty. Restoration keeps only live IDs, so it cannot resurrect a concurrent
    /// drop. Replica statistics have a non-NULL replica ID and remain independently
    /// owned by lifecycle publication.
    pub async fn initialize_statistics(
        &self,
        persist: PersistClient,
        id: GlobalId,
        metadata: CollectionMetadata,
        retention: Duration,
        force_writable: bool,
    ) {
        assert!(
            metadata.txns_shard.is_none(),
            "statistics are not WAL tables"
        );
        self.statistics_tokens
            .lock()
            .expect("poisoned")
            .insert(id, Box::new(()));
        let desc = Arc::new(metadata.relation_desc);
        let shard = metadata.data_shard;
        let writer = persist
            .open_writer(
                shard,
                Arc::clone(&desc),
                Arc::new(UnitSchema),
                Diagnostics {
                    shard_name: id.to_string(),
                    handle_purpose: "webhook statistics".into(),
                },
            )
            .await
            .expect("statistics schema matches committed metadata");
        let read_handle = move || {
            let persist = persist.clone();
            let desc = Arc::clone(&desc);
            async move {
                persist
                    .open_leased_reader::<SourceData, (), Timestamp, StorageDiff>(
                        shard,
                        desc,
                        Arc::new(UnitSchema),
                        Diagnostics {
                            shard_name: id.to_string(),
                            handle_purpose: "webhook statistics recovery".into(),
                        },
                        USE_CRITICAL_SINCE_SNAPSHOT.get(persist.dyncfgs()),
                    )
                    .await
                    .expect("statistics schema matches committed metadata")
            }
            .boxed()
        };
        let initial_read = read_handle();
        let state = Arc::clone(&self.statistics);
        let tokens = Arc::clone(&self.statistics_tokens);
        let collections = self.collections.clone();
        let interval = *self.statistics_interval.borrow();
        let updates = self.statistics_interval.subscribe();
        // Webhook counters are shared across deployments, not replica observations.
        let row_scope = crate::collection_mgmt::RowScope::Deployment(None);
        let initialize = async move {
            let mut reader = initial_read.await;
            let upper = reader.shared_upper();
            let rows = match upper.as_option().and_then(|ts| ts.step_back()) {
                Some(as_of) => reader
                    .snapshot_and_fetch(Antichain::from_elem(as_of))
                    .await
                    .expect("statistics snapshot is readable"),
                None => Vec::new(),
            };
            reader.expire().await;
            {
                let mut state = state.lock().expect("poisoned");
                for ((row, ()), _, diff) in rows {
                    let row = row.0.expect("statistics contain no error rows");
                    if !row_scope.owns(&row) || !owns_statistics(&row) {
                        continue;
                    }
                    assert_eq!(diff, 1, "statistics have unit multiplicity");
                    let (source, replica, stats) = ControllerSourceStatistics::from_row(
                        row_scope.producer_row(&row).into_owned(),
                    );
                    assert!(replica.is_none());
                    if state.webhook_statistics.contains_key(&source) {
                        state.source_statistics.insert((source, None), stats);
                    }
                }
            }
            let scraper = statistics::spawn_prepared_statistics_scraper(
                id,
                collections,
                Arc::clone(&state),
                Vec::new(),
                interval,
                updates.clone(),
                retention,
            );
            let drain = statistics::spawn_webhook_statistics_scraper(state, interval, updates);
            tokens
                .lock()
                .expect("poisoned")
                .insert(id, Box::new((scraper, drain)));
        }
        .boxed();
        self.collections.register_differential_writer(
            id,
            writer,
            read_handle,
            force_writable,
            owns_statistics,
            row_scope,
            initialize,
        );
    }
}

impl Drop for AdapterStorageWriter {
    fn drop(&mut self) {
        // Preparation and scrapers hold manager clones. Explicitly unregister
        // tasks so dropping this owner also stops unfinished initialization.
        let statistics_ids = std::mem::take(&mut *self.statistics_tokens.lock().expect("poisoned"));
        let state = self.statistics.lock().expect("poisoned");
        let history_ids = self.history_ids.lock().expect("poisoned");
        for id in state
            .webhook_statistics
            .keys()
            .chain(statistics_ids.keys())
            .chain(history_ids.values())
        {
            drop(self.collections.unregister_collection(*id));
        }
    }
}

fn owns_statistics(row: &Row) -> bool {
    row.iter()
        .nth(1)
        .expect("statistics have a replica column")
        .is_null()
}
