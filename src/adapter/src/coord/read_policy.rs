// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Types and methods related to initializing, updating, and removing read policies
//! on collections.
//!
//! This module contains the API for read holds on collections. A "read hold" prevents
//! the controller from compacting the associated collections, and ensures that they
//! remain "readable" at a specific time, as long as the hold is held.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;

use differential_dataflow::lattice::Lattice;
use itertools::Itertools;
use mz_adapter_types::compaction::{CompactionWindow, SINCE_GRANULARITY};
use mz_adapter_types::connection::ConnectionId;
use mz_compute_types::ComputeInstanceId;
use mz_ore::instrument;
use mz_repr::{CatalogItemId, GlobalId, Timestamp};
use mz_storage_types::read_holds::ReadHold;
use mz_storage_types::read_policy::ReadPolicy;
use timely::progress::Antichain;
use timely::progress::Timestamp as _;

use crate::coord::id_bundle::CollectionIdBundle;
use crate::coord::timeline::{TimelineContext, TimelineState};
use crate::util::ResultExt;

/// Read holds kept to ensure a set of collections remains readable at some
/// time.
///
/// This is a collection of [`ReadHold`] objects, which act as tokens ensuring
/// that read frontiers cannot advance past the held time as long as they exist.
/// Dropping a [`ReadHolds`] also drops the [`ReadHold`] tokens within and
/// relinquishes the associated read capabilities.
#[derive(Debug, Default, Clone)]
pub struct ReadHolds {
    pub storage_holds: BTreeMap<GlobalId, ReadHold>,
    pub compute_holds: BTreeMap<(ComputeInstanceId, GlobalId), ReadHold>,
}

impl ReadHolds {
    /// Return empty `ReadHolds`.
    pub fn new() -> Self {
        ReadHolds {
            storage_holds: BTreeMap::new(),
            compute_holds: BTreeMap::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.storage_holds.is_empty() && self.compute_holds.is_empty()
    }

    /// Return the IDs of the contained storage collections.
    pub fn storage_ids(&self) -> impl Iterator<Item = GlobalId> + '_ {
        self.storage_holds.keys().copied()
    }

    /// Return the IDs of the contained compute collections.
    pub fn compute_ids(&self) -> impl Iterator<Item = (ComputeInstanceId, GlobalId)> + '_ {
        self.compute_holds.keys().copied()
    }

    /// Return a `CollectionIdBundle` containing all the IDs in the
    /// [ReadHolds].
    pub fn id_bundle(&self) -> CollectionIdBundle {
        let mut res = CollectionIdBundle::default();
        for id in self.storage_ids() {
            res.storage_ids.insert(id);
        }
        for (instance_id, id) in self.compute_ids() {
            res.compute_ids.entry(instance_id).or_default().insert(id);
        }

        res
    }

    /// Downgrade the contained [`ReadHold`]s to the given time.
    pub fn downgrade(&mut self, time: Timestamp) {
        let frontier = Antichain::from_elem(time);
        for hold in self.storage_holds.values_mut() {
            let _ = hold.try_downgrade(frontier.clone());
        }
        for hold in self.compute_holds.values_mut() {
            let _ = hold.try_downgrade(frontier.clone());
        }
    }

    pub(super) fn downgrade_counted(&mut self, time: Timestamp) -> usize {
        let frontier = Antichain::from_elem(time);
        let mut changed = 0;
        for hold in self
            .storage_holds
            .values_mut()
            .chain(self.compute_holds.values_mut())
        {
            if timely::PartialOrder::less_than(hold.since(), &frontier) {
                changed += 1;
            }
            let _ = hold.try_downgrade(frontier.clone());
        }
        changed
    }

    /// Advances timeline holds at most once per compaction granule.
    ///
    /// `time` must be safe for the timeline's reads. Any holds added after the
    /// last traversal must already hold at or beyond `last_downgrade`.
    /// Returns visited and changed hold counts, or `None` when no traversal occurs.
    pub(super) fn downgrade_coalesced(
        &mut self,
        time: Timestamp,
        last_downgrade: &mut Option<Timestamp>,
    ) -> Option<(usize, usize)> {
        let target = time.saturating_sub(time % SINCE_GRANULARITY);
        if last_downgrade.is_some_and(|last| target <= last) {
            return None;
        }
        let visited = self.storage_holds.len() + self.compute_holds.len();
        let changed = self.downgrade_counted(target);
        *last_downgrade = Some(target);
        Some((visited, changed))
    }

    pub fn remove_storage_collection(&mut self, id: GlobalId) {
        self.storage_holds.remove(&id);
    }

    pub fn remove_compute_collection(&mut self, instance_id: ComputeInstanceId, id: GlobalId) {
        self.compute_holds.remove(&(instance_id, id));
    }

    /// Returns a new ReadHolds containing only the holds for collections in `id_bundle`.
    pub fn subset(&self, id_bundle: &CollectionIdBundle) -> ReadHolds {
        let mut result = ReadHolds::new();

        for id in &id_bundle.storage_ids {
            if let Some(hold) = self.storage_holds.get(id) {
                result.storage_holds.insert(*id, hold.clone());
            }
        }

        for (instance_id, ids) in &id_bundle.compute_ids {
            for id in ids {
                if let Some(hold) = self.compute_holds.get(&(*instance_id, *id)) {
                    result
                        .compute_holds
                        .insert((*instance_id, *id), hold.clone());
                }
            }
        }

        result
    }
}

impl ReadHolds {
    pub fn least_valid_read(&self) -> Antichain<Timestamp> {
        let mut since = Antichain::from_elem(Timestamp::minimum());
        for hold in self.storage_holds.values() {
            since.join_assign(hold.since());
        }

        for hold in self.compute_holds.values() {
            since.join_assign(hold.since());
        }

        since
    }

    /// Returns the frontier at which this [ReadHolds] is holding back the
    /// since of the collection identified by `id`. This does not mean that the
    /// overall since of the collection is what we report here. Only that it is
    /// _at least_ held back to the reported frontier by this read hold.
    ///
    /// This method is not meant to be fast, use wisely!
    pub fn since(&self, desired_id: &GlobalId) -> Antichain<Timestamp> {
        let mut since = Antichain::new();

        if let Some(hold) = self.storage_holds.get(desired_id) {
            since.extend(hold.since().iter().cloned());
        }

        for ((_instance, id), hold) in self.compute_holds.iter() {
            if id != desired_id {
                continue;
            }
            since.extend(hold.since().iter().cloned());
        }

        since
    }

    /// Merge the read holds in `other` into the contained read holds.
    fn merge(&mut self, other: Self) {
        use std::collections::btree_map::Entry;

        for (id, other_hold) in other.storage_holds {
            match self.storage_holds.entry(id) {
                Entry::Occupied(mut o) => {
                    o.get_mut().merge_assign(other_hold);
                }
                Entry::Vacant(v) => {
                    v.insert(other_hold);
                }
            }
        }
        for (id, other_hold) in other.compute_holds {
            match self.compute_holds.entry(id) {
                Entry::Occupied(mut o) => {
                    o.get_mut().merge_assign(other_hold);
                }
                Entry::Vacant(v) => {
                    v.insert(other_hold);
                }
            }
        }
    }

    /// Extend the contained read holds with those in `other`.
    ///
    ///
    /// # Panics
    ///
    /// In contrast to [`ReadHolds::merge`], this method expects the collection
    /// IDs in `self` and `other` to be distinct and panics otherwise.
    fn extend(&mut self, other: Self) {
        for (id, other_hold) in other.storage_holds {
            let prev = self.storage_holds.insert(id, other_hold);
            assert!(prev.is_none(), "duplicate storage read hold: {id}");
        }
        for (id, other_hold) in other.compute_holds {
            let prev = self.compute_holds.insert(id, other_hold);
            assert!(prev.is_none(), "duplicate compute read hold: {id:?}");
        }
    }
}

impl crate::coord::Coordinator {
    /// Initialize the storage read policies.
    ///
    /// This should be called only after a storage collection is created, and
    /// ideally very soon afterwards. The collection is otherwise initialized
    /// with a read policy that allows no compaction.
    pub(crate) async fn initialize_storage_read_policies(
        &mut self,
        ids: BTreeSet<CatalogItemId>,
        compaction_window: CompactionWindow,
    ) {
        let gids = ids
            .into_iter()
            .map(|item_id| self.catalog().get_entry(&item_id).global_ids())
            .flatten()
            .collect();
        self.initialize_read_policies(
            &CollectionIdBundle {
                storage_ids: gids,
                compute_ids: BTreeMap::new(),
            },
            compaction_window,
        )
        .await;
    }

    /// Initialize the compute read policies.
    ///
    /// This should be called only after a compute collection is created, and
    /// ideally very soon afterwards. The collection is otherwise initialized
    /// with a read policy that allows no compaction.
    pub(crate) async fn initialize_compute_read_policies(
        &mut self,
        ids: Vec<GlobalId>,
        instance: ComputeInstanceId,
        compaction_window: CompactionWindow,
    ) {
        let mut compute_ids: BTreeMap<_, BTreeSet<_>> = BTreeMap::new();
        compute_ids.insert(instance, ids.into_iter().collect());
        self.initialize_read_policies(
            &CollectionIdBundle {
                storage_ids: BTreeSet::new(),
                compute_ids,
            },
            compaction_window,
        )
        .await;
    }

    /// Initialize the storage and compute read policies.
    ///
    /// This should be called only after a collection is created, and
    /// ideally very soon afterwards. The collection is otherwise initialized
    /// with a read policy that allows no compaction.
    #[instrument(name = "coord::initialize_read_policies")]
    pub(crate) async fn initialize_read_policies(
        &mut self,
        id_bundle: &CollectionIdBundle,
        compaction_window: CompactionWindow,
    ) {
        // Install read holds in the Coordinator's timeline state.
        for (timeline_context, id_bundle) in
            self.catalog().partition_ids_by_timeline_context(id_bundle)
        {
            if let TimelineContext::TimelineDependent(timeline) = timeline_context {
                let TimelineState { oracle, .. } = self.ensure_timeline_state(&timeline).await;
                let read_ts = oracle.read_ts().await;

                let mut new_read_holds = self.acquire_read_holds(&id_bundle);
                new_read_holds.downgrade(read_ts);

                let TimelineState { read_holds, .. } = self.ensure_timeline_state(&timeline).await;
                read_holds.extend(new_read_holds);
            }
        }

        // Install read policies.
        let read_policy = ReadPolicy::from(compaction_window);

        let storage_policies = id_bundle
            .storage_ids
            .iter()
            .map(|id| (*id, read_policy.clone()))
            .collect();
        self.controller
            .storage_collections
            .set_read_policies(storage_policies);

        for (instance_id, collection_ids) in &id_bundle.compute_ids {
            let compute_policies = collection_ids
                .iter()
                .map(|id| (*id, read_policy.clone()))
                .collect();
            self.controller
                .compute
                .set_read_policy(*instance_id, compute_policies)
                .expect("cannot fail to set read policy");
        }
    }

    pub(crate) fn update_storage_read_policies(&self, policies: Vec<(CatalogItemId, ReadPolicy)>) {
        let policies = policies
            .into_iter()
            .map(|(item_id, policy)| {
                // Set the read policy for all GlobalIds associated with an item.
                self.catalog()
                    .get_entry(&item_id)
                    .global_ids()
                    .map(move |gid| (gid, policy.clone()))
            })
            .flatten()
            .collect();
        self.controller
            .storage_collections
            .set_read_policies(policies);
    }

    pub(crate) fn update_compute_read_policies(
        &self,
        mut policies: Vec<(ComputeInstanceId, CatalogItemId, ReadPolicy)>,
    ) {
        policies.sort_by_key(|&(cluster_id, _, _)| cluster_id);
        for (cluster_id, group) in &policies
            .into_iter()
            .chunk_by(|&(cluster_id, _, _)| cluster_id)
        {
            let group = group
                .flat_map(|(_, item_id, policy)| {
                    // Set the read policy for all GlobalIds associated with an item.
                    self.catalog()
                        .get_entry(&item_id)
                        .global_ids()
                        .map(move |gid| (gid, policy.clone()))
                })
                .collect();
            self.controller
                .compute
                .set_read_policy(cluster_id, group)
                .unwrap_or_terminate("cannot fail to set read policy");
        }
    }

    pub(crate) fn update_compute_read_policy(
        &self,
        compute_instance: ComputeInstanceId,
        item_id: CatalogItemId,
        base_policy: ReadPolicy,
    ) {
        self.update_compute_read_policies(vec![(compute_instance, item_id, base_policy)])
    }

    /// Attempt to acquire read holds on the indicated collections at the
    /// earliest available time.
    ///
    /// # Panics
    ///
    /// Will panic if any of the referenced collections in `id_bundle` don't
    /// exist.
    pub(crate) fn acquire_read_holds(&self, id_bundle: &CollectionIdBundle) -> ReadHolds {
        let mut read_holds = ReadHolds::new();

        let desired_storage_holds = id_bundle.storage_ids.iter().map(|id| *id).collect_vec();
        let storage_read_holds = self
            .controller
            .storage_collections
            .acquire_read_holds(desired_storage_holds)
            .expect("missing storage collections");
        read_holds.storage_holds = storage_read_holds
            .into_iter()
            .map(|hold| (hold.id(), hold))
            .collect();

        for (&instance_id, collection_ids) in &id_bundle.compute_ids {
            for &id in collection_ids {
                let hold = self
                    .controller
                    .compute
                    .acquire_read_hold(instance_id, id)
                    .expect("missing compute collection");

                let prev = read_holds.compute_holds.insert((instance_id, id), hold);
                assert!(
                    prev.is_none(),
                    "duplicate compute ID in id_bundle {id_bundle:?}"
                );
            }
        }

        tracing::debug!(?read_holds, "acquire_read_holds");
        read_holds
    }

    /// Stash transaction read holds. They will be released when the transaction
    /// is cleaned up.
    pub(crate) fn store_transaction_read_holds(
        &mut self,
        conn_id: ConnectionId,
        read_holds: ReadHolds,
    ) {
        use std::collections::btree_map::Entry;

        match self.txn_read_holds.entry(conn_id) {
            Entry::Vacant(v) => {
                v.insert(read_holds);
            }
            Entry::Occupied(mut o) => {
                o.get_mut().merge(read_holds);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test]
    fn counted_downgrade_preserves_ahead_holds() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let storage_id = GlobalId::User(1);
        let compute_id = GlobalId::User(2);
        let instance = ComputeInstanceId::User(1);
        let mut holds = ReadHolds::new();
        holds.storage_holds.insert(
            storage_id,
            ReadHold::with_channel(
                storage_id,
                Antichain::from_elem(Timestamp::new(0)),
                tx.clone(),
            ),
        );
        holds.compute_holds.insert(
            (instance, compute_id),
            ReadHold::with_channel(compute_id, Antichain::from_elem(Timestamp::new(2000)), tx),
        );
        assert_eq!(holds.downgrade_counted(Timestamp::new(1000)), 1);
        assert_eq!(rx.try_recv().expect("hold update").0, storage_id);
        assert_eq!(
            holds.since(&compute_id),
            Antichain::from_elem(Timestamp::new(2000))
        );
        assert_eq!(holds.downgrade_counted(Timestamp::new(1000)), 0);
        assert!(rx.try_recv().is_err());
        holds.downgrade(Timestamp::new(2000));
        assert_eq!(rx.try_recv().expect("hold update").0, storage_id);
        assert!(rx.try_recv().is_err());
    }

    #[mz_ore::test]
    fn coalesced_timeline_holds_preserve_progress_and_release() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let storage_id = GlobalId::User(1);
        let compute_id = GlobalId::User(2);
        let instance = ComputeInstanceId::User(1);
        let mut holds = ReadHolds::new();
        holds.storage_holds.insert(
            storage_id,
            ReadHold::with_channel(
                storage_id,
                Antichain::from_elem(Timestamp::new(0)),
                tx.clone(),
            ),
        );
        holds.compute_holds.insert(
            (instance, compute_id),
            ReadHold::with_channel(
                compute_id,
                Antichain::from_elem(Timestamp::new(0)),
                tx.clone(),
            ),
        );
        let mut last = None;
        assert_eq!(
            holds.downgrade_coalesced(Timestamp::new(1999), &mut last),
            Some((2, 2))
        );
        assert_eq!(last, Some(Timestamp::new(1000)));
        assert_eq!(rx.try_recv().expect("hold update").0, storage_id);
        assert_eq!(rx.try_recv().expect("hold update").0, compute_id);
        assert!(rx.try_recv().is_err());

        let added_id = GlobalId::User(3);
        let mut added = ReadHolds::new();
        added.storage_holds.insert(
            added_id,
            ReadHold::with_channel(added_id, Antichain::from_elem(Timestamp::new(0)), tx),
        );
        // Initialization advances new holds with a fresh oracle read before extension.
        added.downgrade(Timestamp::new(1999));
        assert_eq!(rx.try_recv().expect("hold update").0, added_id);
        holds.extend(added);
        for time in [1999, 1000, 999, 1500] {
            assert_eq!(
                holds.downgrade_coalesced(Timestamp::new(time), &mut last),
                None
            );
        }
        assert_eq!(
            holds.since(&added_id),
            Antichain::from_elem(Timestamp::new(1999))
        );
        assert!(rx.try_recv().is_err());

        assert_eq!(
            holds.downgrade_coalesced(Timestamp::new(2000), &mut last),
            Some((3, 3))
        );
        for id in [storage_id, added_id, compute_id] {
            assert_eq!(rx.try_recv().expect("hold update").0, id);
            assert_eq!(holds.since(&id), Antichain::from_elem(Timestamp::new(2000)));
        }
        assert!(rx.try_recv().is_err());
        holds.remove_storage_collection(added_id);
        let (id, changes) = rx.try_recv().expect("hold update");
        assert_eq!(id, added_id);
        assert_eq!(
            changes.into_inner().as_slice(),
            &[(Timestamp::new(2000), -1)]
        );
        drop(holds);
        for expected in [storage_id, compute_id] {
            let (id, changes) = rx.try_recv().expect("hold update");
            assert_eq!(id, expected);
            assert_eq!(
                changes.into_inner().as_slice(),
                &[(Timestamp::new(2000), -1)]
            );
        }
    }

    #[mz_ore::test]
    fn coalesced_targets_are_bounded() {
        let mut holds = ReadHolds::new();
        let mut last = None;
        for time in [0, 1, 999, 1000, 1001, 1999, 2000, u64::MAX - 1, u64::MAX] {
            let time = Timestamp::new(time);
            let target = time.saturating_sub(time % SINCE_GRANULARITY);
            let expected = last.is_none_or(|previous| target > previous);
            assert_eq!(
                holds.downgrade_coalesced(time, &mut last).is_some(),
                expected
            );
            assert_eq!(last, Some(target));
            assert!(target <= time);
            assert!(time.saturating_sub(target) < SINCE_GRANULARITY);
        }
    }
}
