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
}
