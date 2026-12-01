// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Connection-partitioned tracking for frontend-owned peeks.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, Weak};

use mz_adapter_types::connection::ConnectionId;
use mz_compute_client::controller::peek_lifecycle::PeekLifecycle;
use mz_compute_client::protocol::response::{PeekError, PeekResponse};
use mz_controller_types::ClusterId;
use mz_repr::GlobalId;
use uuid::Uuid;

use crate::coord::peek::DroppedDependency;

/// The global index is used only for connection management and catalog teardown.
/// Ordinary registration and completion touch only their connection partition.
#[derive(Debug, Default)]
pub(crate) struct PeekRegistry {
    connections: Mutex<BTreeMap<ConnectionId, Arc<ConnectionPeeks>>>,
    admitting: Arc<AdmittingSizes>,
}

#[derive(Debug, Default)]
pub(crate) struct ConnectionPeeks {
    state: Mutex<ConnectionState>,
    admitting: Arc<AdmittingSizes>,
}

/// Replica sizes that admission allowed on a cluster but whose catalog change
/// has not committed yet, with the number of admissions holding each.
#[derive(Debug, Default)]
struct AdmittingSizes(Mutex<BTreeMap<(ClusterId, String), usize>>);

impl AdmittingSizes {
    fn sizes(&self, cluster_id: ClusterId) -> Vec<String> {
        self.0
            .lock()
            .expect("admitting sizes lock poisoned")
            .keys()
            .filter(|(cluster, _)| *cluster == cluster_id)
            .map(|(_, size)| size.clone())
            .collect()
    }
}

/// Keeps a size visible to peek registration until dropped. See
/// [`PeekRegistry::admit_size`].
#[must_use]
#[derive(Debug)]
pub(crate) struct AdmittingSize {
    admitting: Arc<AdmittingSizes>,
    key: (ClusterId, String),
}

impl Drop for AdmittingSize {
    fn drop(&mut self) {
        let mut sizes = self
            .admitting
            .0
            .lock()
            .expect("admitting sizes lock poisoned");
        let count = sizes.get_mut(&self.key).expect("admitted size is tracked");
        *count -= 1;
        if *count == 0 {
            sizes.remove(&self.key);
        }
    }
}

#[derive(Debug, Default)]
struct ConnectionState {
    closed: bool,
    cancellation_epoch: u64,
    peeks: BTreeMap<Uuid, RegisteredPeek>,
}

#[derive(Debug)]
pub(crate) struct RegisteredPeek {
    pub cluster_id: ClusterId,
    pub depends_on: BTreeSet<GlobalId>,
    pub lifecycle: Weak<PeekLifecycle>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RegisterError {
    CatalogChanged,
    Canceled,
    /// A replica size being admitted to the peek's cluster does not allow it.
    /// The caller must retry against a catalog snapshot that the coordinator
    /// takes after the admitting DDL finishes.
    AdmissionPending,
}

impl PeekRegistry {
    /// Returns the connection's partition, creating it if needed. It stays
    /// indexed until [`Self::close_connection`].
    pub(crate) fn connection(&self, id: ConnectionId) -> Arc<ConnectionPeeks> {
        Arc::clone(
            self.connections
                .lock()
                .expect("peek registry lock poisoned")
                .entry(id)
                .or_insert_with(|| {
                    Arc::new(ConnectionPeeks {
                        state: Mutex::default(),
                        admitting: Arc::clone(&self.admitting),
                    })
                }),
        )
    }

    /// Makes `size` visible to peek registration on `cluster_id` until the
    /// returned guard drops.
    ///
    /// Replica admission must take this before reading [`Self::cluster_peeks`]
    /// and hold it until the catalog change that adds the replica has committed
    /// or failed. Registration checks the size under the same connection lock
    /// that the scan takes, so each peek either appears in the scan or sees the
    /// size. Registration then retries once the DDL finishes, against a catalog
    /// that has the replica if the change committed.
    pub(crate) fn admit_size(&self, cluster_id: ClusterId, size: &str) -> AdmittingSize {
        let key = (cluster_id, size.to_string());
        *self
            .admitting
            .0
            .lock()
            .expect("admitting sizes lock poisoned")
            .entry(key.clone())
            .or_default() += 1;
        AdmittingSize {
            admitting: Arc::clone(&self.admitting),
            key,
        }
    }

    /// Cancels the connection's peeks and rejects its later registrations.
    /// Returns the number of peeks canceled.
    pub(crate) fn close_connection(&self, id: &ConnectionId) -> usize {
        let connection = self
            .connections
            .lock()
            .expect("peek registry lock poisoned")
            .remove(id);
        connection.map_or(0, |connection| connection.cancel_all(true))
    }

    /// Cancels the connection's peeks. Returns the number of peeks canceled.
    pub(crate) fn cancel_connection(&self, id: &ConnectionId) -> usize {
        let connection = self
            .connections
            .lock()
            .expect("peek registry lock poisoned")
            .get(id)
            .cloned();
        connection.map_or(0, |connection| connection.cancel_all(false))
    }

    /// Returns the connection and dependencies of each peek registered on
    /// `cluster_id`.
    pub(crate) fn cluster_peeks(
        &self,
        cluster_id: ClusterId,
    ) -> Vec<(ConnectionId, BTreeSet<GlobalId>)> {
        let connections: Vec<_> = self
            .connections
            .lock()
            .expect("peek registry lock poisoned")
            .iter()
            .map(|(id, connection)| (id.clone(), Arc::clone(connection)))
            .collect();
        let mut peeks = Vec::new();
        for (id, connection) in connections {
            let state = connection
                .state
                .lock()
                .expect("connection peek lock poisoned");
            peeks.extend(
                state
                    .peeks
                    .values()
                    .filter(|peek| peek.cluster_id == cluster_id)
                    .map(|peek| (id.clone(), peek.depends_on.clone())),
            );
        }
        peeks
    }

    /// Catalog invalidation must be published before taking this snapshot.
    /// Each partition then rejects stale registration or includes it in the
    /// invalidation scan. No catalog or lifecycle callback runs under the index lock.
    pub(crate) fn invalidate(
        &self,
        relations: &BTreeMap<GlobalId, String>,
        clusters: &BTreeMap<ClusterId, String>,
    ) {
        let connections: Vec<_> = self
            .connections
            .lock()
            .expect("peek registry lock poisoned")
            .values()
            .cloned()
            .collect();
        for connection in connections {
            connection.invalidate(relations, clusters);
        }
    }
}

impl ConnectionPeeks {
    pub(crate) fn cancellation_epoch(&self) -> u64 {
        self.state
            .lock()
            .expect("connection peek lock poisoned")
            .cancellation_epoch
    }

    /// Checks catalog freshness under the invalidation scan's lock.
    /// The caller must refresh and validate dependencies after CatalogChanged,
    /// not turn an unrelated catalog edit into a SQL error.
    ///
    /// `size_allows` reports whether a replica size that admission is adding
    /// to the peek's cluster allows the peek. See [`PeekRegistry::admit_size`].
    pub(crate) fn register(
        &self,
        uuid: Uuid,
        peek: RegisteredPeek,
        cancellation_epoch: u64,
        catalog_is_current: impl FnOnce() -> bool,
        size_allows: impl Fn(&str) -> bool,
    ) -> Result<(), RegisterError> {
        let mut state = self.state.lock().expect("connection peek lock poisoned");
        if state.closed || state.cancellation_epoch != cancellation_epoch {
            return Err(RegisterError::Canceled);
        }
        if !catalog_is_current() {
            return Err(RegisterError::CatalogChanged);
        }
        if !self
            .admitting
            .sizes(peek.cluster_id)
            .iter()
            .all(|size| size_allows(size))
        {
            return Err(RegisterError::AdmissionPending);
        }
        let previous = state.peeks.insert(uuid, peek);
        assert!(previous.is_none(), "peek registered twice");
        Ok(())
    }

    pub(crate) fn remove(&self, uuid: &Uuid) {
        self.state
            .lock()
            .expect("connection peek lock poisoned")
            .peeks
            .remove(uuid);
    }

    pub(crate) fn cancel(&self) {
        self.cancel_all(false);
    }

    fn cancel_all(&self, close: bool) -> usize {
        let peeks = {
            let mut state = self.state.lock().expect("connection peek lock poisoned");
            state.closed |= close;
            state.cancellation_epoch = state
                .cancellation_epoch
                .checked_add(1)
                .expect("peek cancellation epoch overflow");
            std::mem::take(&mut state.peeks)
        };
        let canceled = peeks.len();
        for peek in peeks.into_values() {
            if let Some(lifecycle) = peek.lifecycle.upgrade() {
                lifecycle.cancel(PeekResponse::Canceled);
            }
        }
        canceled
    }

    fn invalidate(
        &self,
        relations: &BTreeMap<GlobalId, String>,
        clusters: &BTreeMap<ClusterId, String>,
    ) {
        let canceled = {
            let mut state = self.state.lock().expect("connection peek lock poisoned");
            let affected: Vec<_> = state
                .peeks
                .iter()
                .filter_map(|(uuid, peek)| {
                    let dependency = peek
                        .depends_on
                        .iter()
                        .find_map(|id| relations.get(id))
                        .map(|name| DroppedDependency::Relation { name: name.clone() })
                        .or_else(|| {
                            clusters
                                .get(&peek.cluster_id)
                                .map(|name| DroppedDependency::Cluster { name: name.clone() })
                        });
                    dependency.map(|dependency| (*uuid, dependency))
                })
                .collect();
            affected
                .into_iter()
                .map(|(uuid, dependency)| {
                    (
                        state.peeks.remove(&uuid).expect("affected peek exists"),
                        dependency,
                    )
                })
                .collect::<Vec<_>>()
        };
        for (peek, dependency) in canceled {
            if let Some(lifecycle) = peek.lifecycle.upgrade() {
                lifecycle.cancel(PeekResponse::Error(PeekError::unstructured(
                    dependency.query_terminated_error(),
                )));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Barrier, Mutex};

    use mz_compute_client::controller::PeekNotification;
    use mz_compute_client::controller::peek_lifecycle::PeekLifecycle;
    use mz_controller_types::ClusterId;
    use mz_repr::GlobalId;
    use uuid::Uuid;

    use super::{ConnectionPeeks, PeekRegistry, RegisterError, RegisteredPeek};

    fn peek(lifecycle: &Arc<PeekLifecycle>) -> RegisteredPeek {
        RegisteredPeek {
            cluster_id: ClusterId::User(1),
            depends_on: BTreeSet::from([GlobalId::User(1)]),
            lifecycle: Arc::downgrade(lifecycle),
        }
    }

    #[mz_ore::test]
    fn stale_catalog_does_not_publish_peek() {
        let connection = ConnectionPeeks::default();
        let lifecycle = Arc::new(PeekLifecycle::new(|_| panic!("unregistered peek retired")));
        let uuid = Uuid::new_v4();
        assert_eq!(
            connection.register(uuid, peek(&lifecycle), 0, || false, |_| true),
            Err(RegisterError::CatalogChanged)
        );
        assert!(
            connection
                .state
                .lock()
                .expect("test lock poisoned")
                .peeks
                .is_empty()
        );
        assert_eq!(
            connection.register(uuid, peek(&lifecycle), 0, || true, |_| true),
            Ok(())
        );
        connection.remove(&uuid);
    }

    #[mz_ore::test]
    fn cancel_before_registration_rejects_old_execution_epoch() {
        let connection = ConnectionPeeks::default();
        let lifecycle = Arc::new(PeekLifecycle::new(|_| panic!("unregistered peek retired")));
        let epoch = connection.cancellation_epoch();
        connection.cancel();
        let uuid = Uuid::new_v4();
        assert_eq!(
            connection.register(uuid, peek(&lifecycle), epoch, || true, |_| true),
            Err(RegisterError::Canceled)
        );
        assert_eq!(
            connection.register(
                uuid,
                peek(&lifecycle),
                connection.cancellation_epoch(),
                || true,
                |_| true,
            ),
            Ok(())
        );
        connection.remove(&uuid);
    }

    #[mz_ore::test]
    fn closed_connection_never_registers_again() {
        let connection = ConnectionPeeks::default();
        connection.cancel_all(true);
        let lifecycle = Arc::new(PeekLifecycle::new(|_| panic!("unregistered peek retired")));
        assert_eq!(
            connection.register(
                Uuid::new_v4(),
                peek(&lifecycle),
                connection.cancellation_epoch(),
                || true,
                |_| true,
            ),
            Err(RegisterError::Canceled)
        );
    }

    #[mz_ore::test]
    fn dependency_invalidation_retires_only_matching_peeks() {
        let registry = PeekRegistry::default();
        let connection = registry.connection(mz_ore::id_gen::IdHandle::Static(1));
        let outcomes = Arc::new(Mutex::new(Vec::new()));
        let retired = Arc::clone(&outcomes);
        let lifecycle = Arc::new(PeekLifecycle::new(move |outcome| {
            retired.lock().expect("test lock poisoned").push(outcome)
        }));
        connection
            .register(Uuid::new_v4(), peek(&lifecycle), 0, || true, |_| true)
            .expect("test operation failed");
        registry.invalidate(
            &BTreeMap::from([(GlobalId::User(2), "other".into())]),
            &BTreeMap::new(),
        );
        assert!(outcomes.lock().expect("test lock poisoned").is_empty());
        registry.invalidate(
            &BTreeMap::from([(GlobalId::User(1), "t".into())]),
            &BTreeMap::new(),
        );
        registry.invalidate(
            &BTreeMap::new(),
            &BTreeMap::from([(ClusterId::User(1), "c".into())]),
        );
        assert_eq!(
            *outcomes.lock().expect("test lock poisoned"),
            vec![PeekNotification::Canceled]
        );
        assert!(
            connection
                .state
                .lock()
                .expect("test lock poisoned")
                .peeks
                .is_empty()
        );
    }

    #[mz_ore::test]
    fn retirement_callback_can_remove_registration() {
        let connection = Arc::new(ConnectionPeeks::default());
        let retired = Arc::clone(&connection);
        let uuid = Uuid::new_v4();
        let lifecycle = Arc::new(PeekLifecycle::new(move |_| retired.remove(&uuid)));
        connection
            .register(uuid, peek(&lifecycle), 0, || true, |_| true)
            .expect("test operation failed");
        connection.cancel();
        assert!(
            connection
                .state
                .lock()
                .expect("test lock poisoned")
                .peeks
                .is_empty()
        );
    }

    #[mz_ore::test]
    fn drop_racing_catalog_check_sees_published_registration() {
        let registry = PeekRegistry::default();
        let connection = registry.connection(mz_ore::id_gen::IdHandle::Static(1));
        let outcomes = Arc::new(Mutex::new(Vec::new()));
        let retired = Arc::clone(&outcomes);
        let lifecycle = Arc::new(PeekLifecycle::new(move |outcome| {
            retired.lock().expect("test lock poisoned").push(outcome)
        }));
        let checked = Barrier::new(2);
        let published = Barrier::new(2);
        let current = AtomicBool::new(true);
        std::thread::scope(|scope| {
            let registering = scope.spawn(|| {
                connection.register(
                    Uuid::new_v4(),
                    peek(&lifecycle),
                    0,
                    || {
                        let result = current.load(Ordering::SeqCst);
                        checked.wait();
                        published.wait();
                        result
                    },
                    |_| true,
                )
            });
            // Publish the catalog revision after the freshness check, while
            // registration still holds the partition lock. Invalidation must
            // wait for publication into that partition, then find the peek.
            checked.wait();
            current.store(false, Ordering::SeqCst);
            published.wait();
            registry.invalidate(
                &BTreeMap::from([(GlobalId::User(1), "t".into())]),
                &BTreeMap::new(),
            );
            assert_eq!(registering.join().expect("test thread panicked"), Ok(()));
        });
        assert_eq!(
            *outcomes.lock().expect("test lock poisoned"),
            vec![PeekNotification::Canceled]
        );
        assert!(
            connection
                .state
                .lock()
                .expect("test lock poisoned")
                .peeks
                .is_empty()
        );
    }

    #[mz_ore::test]
    fn admitting_size_rejects_disallowed_registration() {
        let registry = PeekRegistry::default();
        let connection = registry.connection(mz_ore::id_gen::IdHandle::Static(1));
        let lifecycle = Arc::new(PeekLifecycle::new(|_| panic!("unregistered peek retired")));
        let allows = |size: &str| size != "ingest-only";
        let admitting = registry.admit_size(ClusterId::User(1), "ingest-only");
        let other_cluster = registry.admit_size(ClusterId::User(2), "ingest-only");
        assert_eq!(
            connection.register(Uuid::new_v4(), peek(&lifecycle), 0, || true, allows),
            Err(RegisterError::AdmissionPending)
        );
        drop(admitting);
        // The other cluster's admission is still pending and must not affect
        // this peek's cluster.
        let uuid = Uuid::new_v4();
        assert_eq!(
            connection.register(uuid, peek(&lifecycle), 0, || true, allows),
            Ok(())
        );
        connection.remove(&uuid);
        drop(other_cluster);
        assert!(
            registry
                .admitting
                .0
                .lock()
                .expect("test lock poisoned")
                .is_empty()
        );
    }
}
