// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Adapter bundle API for catalog-backed client read protection.

use std::collections::{BTreeMap, BTreeSet};

use mz_catalog::read_protection;
pub(crate) use mz_catalog::read_protection::{ClientReadProtectionClosed, RecoveryReadHolds};
use mz_repr::{GlobalId, Timestamp};

use crate::coord::id_bundle::CollectionIdBundle;
use crate::coord::read_policy::ReadHolds;

/// Adapts per-collection grant tokens to adapter storage and compute bundles.
#[derive(Debug)]
pub(crate) struct ClientReadProtection {
    inner: read_protection::ClientReadProtection,
}

impl ClientReadProtection {
    #[cfg(test)]
    pub(crate) fn new(incarnation: u64) -> Self {
        Self {
            inner: read_protection::ClientReadProtection::new(incarnation),
        }
    }

    pub(crate) fn from_committed(
        incarnation: u64,
        requirements: BTreeMap<GlobalId, Timestamp>,
    ) -> (Self, RecoveryReadHolds) {
        let (inner, recovery) =
            read_protection::ClientReadProtection::from_committed(incarnation, requirements);
        (Self { inner }, recovery)
    }

    pub(crate) fn incarnation(&self) -> u64 {
        self.inner.incarnation()
    }

    #[cfg(test)]
    pub(crate) fn active_frontiers(&self) -> BTreeMap<GlobalId, Timestamp> {
        self.inner.active_frontiers()
    }

    pub(crate) fn publication_pending(&self) -> bool {
        self.inner.publication_pending()
    }

    pub(crate) fn granted_frontier(&self, id: GlobalId) -> Option<Timestamp> {
        self.inner.granted_frontier(id)
    }

    pub(crate) fn reusable_frontier(
        &self,
        id: GlobalId,
        read_ts: Option<Timestamp>,
    ) -> Option<Timestamp> {
        self.inner.reusable_frontier(id, read_ts)
    }

    /// Acquire the entire bundle atomically against acknowledged and pending grants.
    pub(crate) fn try_acquire(
        &self,
        bundle: &CollectionIdBundle,
        requested: &BTreeMap<GlobalId, Timestamp>,
        dependencies: &BTreeMap<GlobalId, BTreeSet<GlobalId>>,
    ) -> Result<Option<ReadHolds>, ClientReadProtectionClosed> {
        let compute_ids = bundle.compute_ids.values().flatten().copied().collect();
        let Some(tokens) =
            self.inner
                .try_acquire(&bundle.storage_ids, &compute_ids, requested, dependencies)?
        else {
            return Ok(None);
        };
        // Each bundle entry owns an independent token, even if the same GlobalId
        // occurs in multiple instances or in both storage and compute. The base
        // tokens keep the entire acquisition protected while assembling the bundle.
        let mut holds = ReadHolds::new();
        for id in &bundle.storage_ids {
            holds.storage_holds.insert(*id, tokens[id].clone());
        }
        for (instance, ids) in &bundle.compute_ids {
            for id in ids {
                holds
                    .compute_holds
                    .insert((*instance, *id), tokens[id].clone());
            }
        }
        Ok(Some(holds))
    }

    pub(crate) fn prepare_grant_publication(
        &self,
        extra: BTreeMap<GlobalId, Timestamp>,
    ) -> BTreeMap<GlobalId, Timestamp> {
        self.inner.prepare_grant_publication(extra)
    }

    pub(crate) fn prepare_updates_if_needed(
        &self,
    ) -> Option<BTreeMap<GlobalId, Option<Timestamp>>> {
        self.inner.prepare_updates_if_needed()
    }

    pub(crate) fn finish_publication(&self, committed: bool) {
        self.inner.finish_publication(committed)
    }

    pub(crate) fn finish_grant_publication(&self, requirements: BTreeMap<GlobalId, Timestamp>) {
        self.inner.finish_grant_publication(requirements)
    }

    #[cfg(test)]
    pub(crate) fn mark_closed(&self) {
        self.inner.mark_closed()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use mz_compute_types::ComputeInstanceId;
    use timely::progress::Antichain;

    use super::*;

    fn requirements(values: &[(u64, u64)]) -> BTreeMap<GlobalId, Timestamp> {
        values
            .iter()
            .map(|(id, time)| (GlobalId::User(*id), Timestamp::from(*time)))
            .collect()
    }

    fn bundle() -> CollectionIdBundle {
        CollectionIdBundle {
            storage_ids: [GlobalId::User(1)].into(),
            compute_ids: [(ComputeInstanceId::User(1), [GlobalId::User(2)].into())].into(),
        }
    }

    fn updates(values: &[(u64, Option<u64>)]) -> BTreeMap<GlobalId, Option<Timestamp>> {
        values
            .iter()
            .map(|(id, time)| (GlobalId::User(*id), time.map(Timestamp::from)))
            .collect()
    }

    fn dependencies() -> BTreeMap<GlobalId, BTreeSet<GlobalId>> {
        [(GlobalId::User(2), [GlobalId::User(1)].into())].into()
    }

    fn acquire(client: &ClientReadProtection, time: u64) -> ReadHolds {
        client
            .try_acquire(
                &bundle(),
                &requirements(&[(1, time), (2, time)]),
                &dependencies(),
            )
            .expect("client open")
            .expect("grant committed")
    }

    fn publish(client: &ClientReadProtection, extra: BTreeMap<GlobalId, Timestamp>) {
        let grants = client.prepare_grant_publication(extra);
        client.finish_grant_publication(grants);
    }

    #[mz_ore::test]
    fn recovery_grants_cover_bootstrap_until_successor_windows_are_acquired() {
        let inherited = requirements(&[(1, 10), (2, 10), (3, 5)]);
        let (client, recovery) = ClientReadProtection::from_committed(2, inherited.clone());
        assert_eq!(client.prepare_updates_if_needed(), None);
        let mut window = acquire(&client, 10);
        window.downgrade(Timestamp::from(30));
        assert_eq!(client.active_frontiers(), inherited);
        assert_eq!(client.prepare_updates_if_needed(), None);
        drop(recovery);
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(1, Some(30)), (2, Some(30)), (3, None)]))
        );
        client.finish_publication(true);
        drop(window);
        assert!(client.active_frontiers().is_empty());
    }

    #[mz_ore::test]
    fn catalog_resolved_grants_require_completion_before_acquisition() {
        let client = ClientReadProtection::new(1);
        publish(&client, requirements(&[(3, 5)]));
        assert_eq!(
            client.prepare_grant_publication(BTreeMap::new()),
            BTreeMap::new()
        );
        assert!(
            client
                .try_acquire(
                    &bundle(),
                    &requirements(&[(1, 20), (2, 20)]),
                    &dependencies()
                )
                .expect("client open")
                .is_none()
        );
        client.finish_grant_publication(requirements(&[(1, 20), (2, 20), (3, 5)]));
        let holds = acquire(&client, 20);
        // Adoption owns only the requested tokens. An unrelated retained grant
        // remains eligible for release by the next aggregate publication.
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(3, None)]))
        );
        client.finish_publication(true);
        drop(holds);
        assert!(client.active_frontiers().is_empty());
    }

    #[mz_ore::test]
    fn observing_active_minima_does_not_retain_or_publish_protection() {
        let client = ClientReadProtection::new(1);
        let granted = requirements(&[(1, 10), (2, 10)]);
        publish(&client, granted.clone());
        assert!(client.active_frontiers().is_empty());
        let holds = acquire(&client, 10);
        let observed = client.active_frontiers();
        drop(holds);
        assert!(client.active_frontiers().is_empty());
        assert_eq!(observed, granted);
        assert_eq!(
            client.granted_frontier(GlobalId::User(1)),
            Some(Timestamp::from(10))
        );
        assert!(!client.publication_pending());
    }

    #[mz_ore::test]
    fn coalesced_advancement_preserves_live_tokens() {
        let client = ClientReadProtection::new(1);
        publish(&client, requirements(&[(1, 10), (2, 10)]));
        let mut window = acquire(&client, 10);
        let old_query = window.clone();
        window.downgrade(Timestamp::from(20));
        window.downgrade(Timestamp::from(30));
        // Local changes alone are not dirtiness: a live reader still needs 10.
        assert_eq!(client.prepare_updates_if_needed(), None);
        assert!(!client.publication_pending());
        drop(old_query);
        let advanced = requirements(&[(1, 30), (2, 30)]);
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(1, Some(30)), (2, Some(30))]))
        );
        assert!(client.publication_pending());
        assert!(
            client
                .try_acquire(
                    &bundle(),
                    &requirements(&[(1, 10), (2, 10)]),
                    &dependencies()
                )
                .expect("open")
                .is_none()
        );
        // Prepare from the hint, not a caller-supplied overlapping timestamp.
        // Advancement need not force a reader through the publication writer.
        let overlap: BTreeMap<_, _> = bundle()
            .iter()
            .map(|id| {
                let floor = client.reusable_frontier(id, None).expect("overlap");
                assert_eq!(client.reusable_frontier(id, Some(30.into())), Some(floor));
                assert_eq!(client.reusable_frontier(id, Some(20.into())), None);
                (id, floor)
            })
            .collect();
        assert_eq!(overlap, advanced);
        let concurrent = client
            .try_acquire(&bundle(), &overlap, &dependencies())
            .expect("open")
            .expect("cached overlap is protected during publication");
        client.finish_publication(false);
        drop(concurrent);
        assert_eq!(client.granted_frontier(GlobalId::User(1)), Some(10.into()));
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(1, Some(30)), (2, Some(30))])),
            "failed publication must remain eligible for retry"
        );
        // Changes during the commit remain eligible for the next cadence.
        window.downgrade(Timestamp::from(40));
        client.finish_publication(true);
        assert_eq!(client.granted_frontier(GlobalId::User(1)), Some(30.into()));
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(1, Some(40)), (2, Some(40))]))
        );
        client.finish_publication(true);
        assert_eq!(client.prepare_updates_if_needed(), None);
        drop(window);
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(1, None), (2, None)]))
        );
        for id in bundle().iter() {
            assert_eq!(client.reusable_frontier(id, None), None);
        }
        client.finish_publication(true);
        assert_eq!(client.prepare_updates_if_needed(), None);
    }

    #[mz_ore::test]
    fn grant_publication_leaves_advancement_and_release_to_maintenance() {
        let client = ClientReadProtection::new(1);
        publish(&client, requirements(&[(1, 10), (2, 10), (3, 10)]));
        let mut window = acquire(&client, 10);
        window.downgrade(Timestamp::from(30));
        let extra = requirements(&[(1, 5), (4, 40)]);
        let pending = requirements(&[(1, 5), (4, 40)]);
        let new_bundle = CollectionIdBundle {
            storage_ids: [GlobalId::User(4)].into(),
            compute_ids: BTreeMap::new(),
        };
        let new_request = requirements(&[(4, 40)]);

        for committed in [false, true] {
            assert_eq!(client.prepare_grant_publication(extra.clone()), pending);
            // Existing coverage remains usable despite locally advanced tokens.
            drop(acquire(&client, 10));
            assert!(
                client
                    .try_acquire(&new_bundle, &new_request, &BTreeMap::new())
                    .expect("open")
                    .is_none()
            );
            assert_eq!(client.granted_frontier(GlobalId::User(1)), Some(10.into()));
            if committed {
                client.finish_grant_publication(pending.clone());
            } else {
                client.finish_publication(false);
            }
        }
        let new_hold = client
            .try_acquire(&new_bundle, &new_request, &BTreeMap::new())
            .expect("open")
            .expect("new grant committed");
        assert_eq!(client.granted_frontier(GlobalId::User(1)), Some(5.into()));
        assert_eq!(client.granted_frontier(GlobalId::User(2)), Some(10.into()));
        assert_eq!(client.granted_frontier(GlobalId::User(3)), Some(10.into()));
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(1, Some(30)), (2, Some(30)), (3, None)])),
            "creator publication must not acknowledge unrelated advancement or release"
        );
        client.finish_publication(true);
        drop((window, new_hold));
    }

    #[mz_ore::test]
    fn historical_grant_expansion_requires_commit() {
        let client = ClientReadProtection::new(1);
        let grants = client.prepare_grant_publication(requirements(&[(1, 100), (2, 100)]));
        for id in bundle().iter() {
            assert_eq!(client.reusable_frontier(id, None), None);
        }
        client.finish_grant_publication(grants);
        let ordinary = acquire(&client, 120);
        for id in bundle().iter() {
            for target in [None, Some(Timestamp::from(100)), Some(Timestamp::from(120))] {
                assert_eq!(
                    client.reusable_frontier(id, target),
                    Some(Timestamp::from(100))
                );
            }
            assert_eq!(
                client.reusable_frontier(id, Some(Timestamp::from(50))),
                None
            );
        }

        let historical = requirements(&[(1, 50), (2, 50)]);
        let try_historical = || {
            client
                .try_acquire(&bundle(), &historical, &dependencies())
                .expect("client remains open")
        };
        assert!(try_historical().is_none());
        client.prepare_grant_publication(historical.clone());
        assert!(try_historical().is_none());
        for id in bundle().iter() {
            assert_eq!(client.reusable_frontier(id, None), Some(100.into()));
            assert_eq!(client.reusable_frontier(id, Some(50.into())), None);
        }
        // An expansion must not interrupt reads already covered by both grants.
        drop(acquire(&client, 120));
        client.finish_publication(false);
        assert!(try_historical().is_none());
        publish(&client, historical.clone());
        let held = try_historical().expect("committed historical coverage");
        assert_eq!(
            held.least_valid_read(),
            Antichain::from_elem(Timestamp::from(50))
        );
        assert_eq!(client.active_frontiers(), historical);
        assert_eq!(client.prepare_updates_if_needed(), None);
        drop((ordinary, held));
    }

    #[mz_ore::test]
    fn compute_only_subset_retains_leaves_after_catalog_drop_and_closure() {
        let client = ClientReadProtection::new(1);
        let deps = [(
            GlobalId::User(2),
            [GlobalId::User(1), GlobalId::User(3)].into(),
        )]
        .into();
        publish(&client, requirements(&[(1, 10), (2, 10), (3, 10)]));
        let holds = client
            .try_acquire(&bundle(), &requirements(&[(1, 10), (2, 10)]), &deps)
            .expect("open")
            .expect("covered");
        let mut index_bundle = bundle();
        index_bundle.storage_ids.clear();
        let mut subset = holds.subset(&index_bundle);
        assert!(subset.storage_holds.is_empty());
        drop(holds);
        // Neither catalog knowledge nor direct leaf tokens participate in
        // subsequent accounting, including once the client is closed.
        drop(deps);
        client.mark_closed();
        assert_eq!(client.prepare_updates_if_needed(), None);
        let clone = subset.clone();
        subset.downgrade(Timestamp::from(20));
        for (id, hold) in clone.compute_holds {
            subset
                .compute_holds
                .get_mut(&id)
                .expect("index retained")
                .merge_assign(hold);
        }
        assert_eq!(client.prepare_updates_if_needed(), None);
        subset.downgrade(Timestamp::from(30));
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(1, Some(30)), (2, Some(30)), (3, Some(30))]))
        );
        client.finish_publication(true);
        drop(subset);
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(1, None), (2, None), (3, None)]))
        );
        client.finish_publication(true);
    }

    #[mz_ore::test]
    fn direct_and_derived_holds_have_independent_timestamps() {
        let client = ClientReadProtection::new(1);
        publish(&client, requirements(&[(1, 5), (2, 10)]));
        let mut holds = client
            .try_acquire(
                &bundle(),
                &requirements(&[(1, 5), (2, 10)]),
                &dependencies(),
            )
            .expect("open")
            .expect("covered");
        assert_eq!(client.prepare_updates_if_needed(), None);
        holds.remove_storage_collection(GlobalId::User(1));
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(1, Some(10))]))
        );
        client.finish_publication(true);
        drop(holds);
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(1, None), (2, None)]))
        );
        client.finish_publication(true);
    }

    #[mz_ore::test]
    fn leaf_coverage_and_publication_barrier() {
        let (client, _recovery) = ClientReadProtection::from_committed(1, requirements(&[(2, 10)]));
        let mut index_bundle = bundle();
        index_bundle.storage_ids.clear();
        let request = requirements(&[(2, 10)]);
        let try_index = || {
            client
                .try_acquire(&index_bundle, &request, &dependencies())
                .expect("open")
        };
        assert!(try_index().is_none());
        let grants = client.prepare_grant_publication(requirements(&[(1, 10)]));
        assert!(try_index().is_none());
        client.finish_grant_publication(grants);
        drop(try_index().expect("leaf grant committed"));
        let storage_bundle = CollectionIdBundle {
            storage_ids: [GlobalId::User(1)].into(),
            compute_ids: BTreeMap::new(),
        };
        let acquire_leaf = || {
            client
                .try_acquire(&storage_bundle, &requirements(&[(1, 20)]), &BTreeMap::new())
                .expect("open")
                .expect("leaf covered")
        };
        let mut leaf = Some(acquire_leaf());
        // The flat recovery hold keeps only the index grant unchanged, so each
        // rejection below must come from the independently changing leaf.
        for frontier in [Some(20), None] {
            if frontier.is_none() {
                drop(leaf.take());
            }
            assert_eq!(
                client.prepare_updates_if_needed(),
                Some(updates(&[(1, frontier)]))
            );
            assert!(try_index().is_none());
            client.finish_publication(false);
            drop(try_index().expect("failed publication preserves the leaf grant"));
        }
        let _leaf = acquire_leaf();
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(1, Some(20))]))
        );
        client.finish_publication(true);
        assert!(try_index().is_none());
    }

    #[mz_ore::test]
    fn dependency_registration_is_immutable() {
        let client = ClientReadProtection::new(1);
        publish(&client, requirements(&[(1, 10), (2, 10), (3, 10)]));
        let holds = acquire(&client, 10);
        let request = requirements(&[(1, 10), (2, 10)]);
        for deps in [
            BTreeMap::new(),
            [(GlobalId::User(2), BTreeSet::new())].into(),
            [(GlobalId::User(2), [GlobalId::User(3)].into())].into(),
            [(
                GlobalId::User(2),
                [GlobalId::User(1), GlobalId::User(3)].into(),
            )]
            .into(),
        ] {
            assert!(
                client
                    .try_acquire(&bundle(), &request, &deps)
                    .expect("open")
                    .is_none()
            );
        }
        drop(holds);
        // A committed root retains its definition even without live tokens.
        assert!(
            client
                .try_acquire(
                    &bundle(),
                    &request,
                    &[(GlobalId::User(2), BTreeSet::new())].into()
                )
                .expect("open")
                .is_none()
        );
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(1, None), (2, None), (3, None)]))
        );
        client.finish_publication(false);
        let changed_dependencies = [(GlobalId::User(2), [GlobalId::User(3)].into())].into();
        assert!(
            client
                .try_acquire(&bundle(), &request, &changed_dependencies)
                .expect("open")
                .is_none()
        );

        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(1, None), (2, None), (3, None)]))
        );
        client.finish_publication(true);
        publish(&client, requirements(&[(1, 10), (2, 10), (3, 10)]));
        let _holds = client
            .try_acquire(&bundle(), &request, &changed_dependencies)
            .expect("open")
            .expect("released definition can be replaced");
        assert_eq!(
            client.active_frontiers(),
            requirements(&[(1, 10), (2, 10), (3, 10)])
        );
    }

    #[mz_ore::test]
    fn durable_coverage_is_atomic_for_expanded_scope() {
        let client = ClientReadProtection::new(7);
        assert_eq!(client.incarnation(), 7);
        let request = requirements(&[(1, 10), (2, 10)]);
        assert!(
            client
                .try_acquire(&bundle(), &request, &dependencies())
                .expect("open")
                .is_none()
        );
        client.prepare_grant_publication(request.clone());
        assert!(
            client
                .try_acquire(&bundle(), &request, &dependencies())
                .expect("open")
                .is_none()
        );
        client.finish_publication(false);
        publish(&client, requirements(&[(1, 10)]));
        assert!(
            client
                .try_acquire(&bundle(), &request, &dependencies())
                .expect("open")
                .is_none()
        );
        // A failed acquisition must not pin even the covered storage leaf.
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(1, None)]))
        );
        client.finish_publication(false);
        publish(&client, request.clone());
        assert!(
            client
                .try_acquire(&bundle(), &requirements(&[(1, 10)]), &dependencies())
                .expect("open")
                .is_none()
        );
        assert!(
            client
                .try_acquire(
                    &bundle(),
                    &requirements(&[(1, 9), (2, 10)]),
                    &dependencies()
                )
                .expect("open")
                .is_none()
        );
        let holds = acquire(&client, 10);
        assert_eq!(
            holds.storage_ids().collect::<Vec<_>>(),
            vec![GlobalId::User(1)]
        );
        assert_eq!(
            holds.compute_ids().collect::<Vec<_>>(),
            vec![(ComputeInstanceId::User(1), GlobalId::User(2))]
        );
    }

    #[mz_ore::test]
    fn clone_downgrade_release_minima() {
        let client = ClientReadProtection::new(1);
        publish(&client, requirements(&[(1, 10), (2, 10)]));
        let mut holds = acquire(&client, 10);
        let mut clone = holds.clone();
        holds.downgrade(Timestamp::from(20));
        assert_eq!(
            client.prepare_grant_publication(requirements(&[(1, 5)])),
            requirements(&[(1, 5)])
        );
        client.finish_grant_publication(requirements(&[(1, 5)]));
        clone
            .storage_holds
            .get_mut(&GlobalId::User(1))
            .expect("leaf")
            .release();
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(1, Some(10))]))
        );
        client.finish_publication(true);
        drop(clone);
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(1, Some(20)), (2, Some(20))]))
        );
        client.finish_publication(true);
        drop(holds);
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(1, None), (2, None)]))
        );
        client.finish_publication(true);
    }

    #[mz_ore::test]
    fn publication_barrier_and_failure() {
        let client = Arc::new(ClientReadProtection::new(1));
        publish(&client, requirements(&[(1, 10), (2, 10)]));
        let request = requirements(&[(1, 10), (2, 10)]);
        let holds = acquire(&client, 10);
        let clone = holds.clone();
        drop(holds);
        // Acquisition before preparation retains the old grants without a write.
        assert_eq!(client.prepare_updates_if_needed(), None);
        drop(clone);
        let window = acquire(&client, 20);
        let advancement = updates(&[(1, Some(20)), (2, Some(20))]);
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(advancement.clone())
        );
        assert!(client.publication_pending());
        let other = Arc::clone(&client);
        std::thread::spawn(move || {
            assert!(
                other
                    .try_acquire(&bundle(), &request, &dependencies())
                    .expect("open")
                    .is_none()
            );
            drop(acquire(&other, 20));
        })
        .join()
        .expect("acquisition thread");
        client.finish_publication(false);
        assert!(!client.publication_pending());
        drop(acquire(&client, 10));
        assert_eq!(client.prepare_updates_if_needed(), Some(advancement));
        client.finish_publication(true);
        assert!(
            client
                .try_acquire(
                    &bundle(),
                    &requirements(&[(1, 10), (2, 10)]),
                    &dependencies(),
                )
                .expect("open")
                .is_none()
        );
        drop(window);
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(1, None), (2, None)]))
        );
        for committed in [false, true] {
            if committed {
                client.finish_publication(true);
            }
            assert!(
                client
                    .try_acquire(
                        &bundle(),
                        &requirements(&[(1, 20), (2, 20)]),
                        &dependencies(),
                    )
                    .expect("open")
                    .is_none()
            );
        }
    }

    #[mz_ore::test]
    fn closure_and_client_isolation() {
        let client = ClientReadProtection::new(1);
        let other = ClientReadProtection::new(2);
        publish(&client, requirements(&[(1, 10), (2, 10)]));
        publish(&other, requirements(&[(1, 10), (2, 10)]));
        let holds = acquire(&client, 10);
        client.mark_closed();
        assert!(
            client
                .try_acquire(
                    &bundle(),
                    &requirements(&[(1, 10), (2, 10)]),
                    &dependencies()
                )
                .is_err()
        );
        let mut clone = holds.clone();
        drop(holds);
        clone.downgrade(Timestamp::from(20));
        assert_eq!(
            client.prepare_updates_if_needed(),
            Some(updates(&[(1, Some(20)), (2, Some(20))]))
        );
        client.finish_publication(true);
        assert_eq!(
            other.prepare_updates_if_needed(),
            Some(updates(&[(1, None), (2, None)]))
        );
        other.finish_publication(false);
        drop(acquire(&other, 10));
        drop(client);
        drop(clone.clone());
        drop(clone);
    }
}
