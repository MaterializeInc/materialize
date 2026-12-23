// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Pinned plans, stored durably by [`mz_catalog::pinned_plans`].
//!
//! Each index and materialized view dataflow is pinned when it is created and
//! when boot finds it without a usable record. When
//! [`crate::Config::instantiate_pinned_plans`] is set, the coordinator runs
//! the stored plan at boot in place of the freshly optimized one.
//!
//! Only the LIR plan is substituted. The optimized MIR plan and the dataflow
//! metainfo, including optimizer notices and index usage, still describe the
//! fresh plan.

use std::collections::BTreeSet;

use mz_catalog::pinned_plans::{Lookup, OpenedPins, PinRecord, PinnedPlanStoreHandle};
use mz_compute_types::dataflows::LirDataflowDescription;
use mz_compute_types::plan::pinned::{PinError, PinnedDataflow};
use mz_repr::GlobalId;
use tracing::{debug, warn};

use crate::coord::Coordinator;
use crate::optimize::pinned::CatalogInstantiationContext;

/// The coordinator's access to the pinned plan store.
#[derive(Debug)]
pub(crate) struct PinnedPlans {
    handle: PinnedPlanStoreHandle,
    /// The store's contents at open. `None` once bootstrap has planned every
    /// item, so the decoded plans are not held for the process's lifetime.
    opened: Option<OpenedPins>,
    instantiate: bool,
}

impl PinnedPlans {
    pub(crate) fn new(
        handle: PinnedPlanStoreHandle,
        opened: OpenedPins,
        instantiate: bool,
    ) -> Self {
        PinnedPlans {
            handle,
            opened: Some(opened),
            instantiate,
        }
    }

    pub(crate) fn bootstrap_complete(&mut self) {
        self.opened = None;
    }
}

impl Coordinator {
    /// Returns the plan stored for `id` in place of `plan` when instantiation
    /// is on and a usable plan is stored, and `plan` itself otherwise.
    ///
    /// `id` must name a catalog item already, since pinning and instantiation
    /// both look it up.
    ///
    /// When the store holds no usable record for `id` (none at this LIR
    /// version, an unreadable one, or a pin that failed to instantiate), a
    /// writable process writes one without waiting for it to land: the pin of
    /// `plan`, or why `plan` could not be pinned. A stored plan that cannot be read or instantiated, or a
    /// failure to pin `plan` for a reason other than a builtin dependency,
    /// increments `mz_pinned_plan_fallbacks_total`, which a test that expects
    /// to run its stored plans should assert is zero.
    pub(crate) fn pinned_or_fresh_plan(
        &mut self,
        id: GlobalId,
        plan: LirDataflowDescription,
    ) -> LirDataflowDescription {
        let Some(pinned_plans) = &mut self.pinned_plans else {
            return plan;
        };
        let instantiate = pinned_plans.instantiate;
        let lookup = match &mut pinned_plans.opened {
            Some(opened) => opened.take(id),
            // Items created after boot are new, so the store has nothing for
            // them.
            None => Lookup::Unrecorded,
        };
        let fallback = |e: String| {
            warn!("pinned plan for {id}: {e}");
            self.metrics.pinned_plan_fallbacks.inc();
        };

        match lookup {
            Lookup::Recorded {
                record: PinRecord::Pinned(_),
                ..
            } if !instantiate => return plan,
            Lookup::Recorded {
                record: PinRecord::Pinned(pinned),
                ..
            } => {
                let ctx = CatalogInstantiationContext {
                    catalog: self.catalog().state(),
                    transient_ids: &self.transient_id_gen,
                };
                match pinned.instantiate(&ctx, plan.debug_name.clone()) {
                    Ok(instantiated) => return instantiated,
                    Err(e) => fallback(format!("instantiating: {e}")),
                }
            }
            Lookup::Recorded {
                record: PinRecord::Unpinnable(_),
                ..
            } => return plan,
            Lookup::Unreadable(e) => fallback(format!("reading: {e}")),
            // A read-only process's catalog snapshot can include an item the
            // leader committed but whose record had not landed by the time of
            // the store's scan, so only a writable process counts lost writes.
            Lookup::Lost if self.controller.read_only() => {}
            Lookup::Lost => {
                warn!("pinned plan for {id}: its record was never written");
                self.metrics.pinned_plan_lost_writes.inc();
            }
            Lookup::NewerOnly | Lookup::Unrecorded => {}
        }

        // A read-only process leaves the store to the leader. Repinning here
        // would replace a stored plan it failed to load, and the promoted
        // leader, which restarts with a fresh counter, would then load the
        // repin without counting the failure.
        if self.controller.read_only() {
            return plan;
        }
        let record = match PinnedDataflow::pin(plan.clone(), self.catalog().state()) {
            Ok(pinned) => PinRecord::Pinned(pinned),
            // Dataflows that depend on builtins are routine and run unpinned.
            Err(
                e @ (PinError::BuiltinCollection(_)
                | PinError::BuiltinRelation { .. }
                | PinError::UnstableDependency { .. }),
            ) => {
                debug!("not pinning {id}: {e}");
                PinRecord::Unpinnable(e.to_string())
            }
            Err(e) => {
                fallback(format!("pinning: {e}"));
                PinRecord::Unpinnable(e.to_string())
            }
        };
        let pinned_plans = self.pinned_plans.as_ref().expect("checked above");
        // Not awaited: the store's metrics show a write that does not land,
        // and the next boot reports it as lost.
        drop(
            pinned_plans
                .handle
                .update(vec![(id, record)], BTreeSet::new()),
        );
        plan
    }

    /// Removes the records stored for `id`, the export of a dropped index or
    /// materialized view.
    pub(crate) fn drop_pinned_plan(&self, id: GlobalId) {
        if let Some(pinned_plans) = &self.pinned_plans
            && !self.controller.read_only()
        {
            drop(pinned_plans.handle.update(Vec::new(), BTreeSet::from([id])));
        }
    }
}
