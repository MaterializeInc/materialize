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
//! Each index and materialized view dataflow is pinned once it is created.
//! When [`crate::Config::instantiate_pinned_plans`] is set, the coordinator
//! runs the stored plan at boot in place of the freshly optimized one.
//!
//! Only the LIR plan is substituted. The optimized MIR plan and the dataflow
//! metainfo, including optimizer notices and index usage, still describe the
//! fresh plan.
//!
//! # Writing
//!
//! Boot only reads the store. Writes go through one loop, which pins the ids
//! in `to_pin` from their items' current physical plans and removes the ids in
//! `to_remove`, up to [`PINNED_PLAN_BATCH_SIZE`] pins per
//! [`Message::PinnedPlanBatch`]. Creating an item queues its id, and so does
//! bootstrap for every user item whose record is missing, unreadable, or
//! unusable. The loop keeps one `update` outstanding and sends the next batch
//! once it resolves, so a hung persist call holds back one batch of plans and
//! the ids queued behind it, as the store requires.
//!
//! While pins are best effort, an unreadable or unusable record is overwritten
//! with the running plan: recovering an older pin would take the same manual
//! effort either way, and once pins decide what runs, a record that cannot be
//! read cannot run.
//!
//! Dropping an item moves its id from `to_pin` to `to_remove` in the same
//! coordinator step that removes the item from the catalog, so every id in
//! `to_pin` names a catalog item. A drop after its pin was sent lands in a
//! later batch, and the store applies batches in order. The sets are not
//! durable: after a crash, the next writable open removes the records of
//! dropped items as stale, and bootstrap queues every item still lacking a
//! usable record.
//!
//! [`Message::PinnedPlanBatch`]: crate::coord::Message::PinnedPlanBatch

use std::collections::BTreeSet;

use mz_catalog::pinned_plans::{Lookup, OpenedPins, PinRecord, PinnedPlanStoreHandle};
use mz_compute_types::dataflows::LirDataflowDescription;
use mz_compute_types::plan::pinned::{PinError, PinnedDataflow};
use mz_ore::soft_panic_or_log;
use mz_repr::GlobalId;
use tracing::{debug, info, warn};

use crate::catalog::Catalog;
use crate::coord::{Coordinator, Message};
use crate::metrics::Metrics;
use crate::optimize::pinned::CatalogInstantiationContext;

/// The most items one batch of the coordinator's pin write loop pins. Each
/// costs the coordinator a clone and a pin of its plan, which delays the
/// commands queued behind the batch.
pub const PINNED_PLAN_BATCH_SIZE: usize = 100;

/// The coordinator's access to the pinned plan store.
#[derive(Debug)]
pub(crate) struct PinnedPlans {
    /// The store's contents at open. `None` once bootstrap has planned every
    /// item, so the decoded plans are not held for the process's lifetime.
    opened: Option<OpenedPins>,
    instantiate: bool,
    writer: PinWriter,
}

impl PinnedPlans {
    pub(crate) fn new(
        handle: PinnedPlanStoreHandle,
        opened: OpenedPins,
        instantiate: bool,
    ) -> Self {
        PinnedPlans {
            opened: Some(opened),
            instantiate,
            writer: PinWriter {
                handle,
                pending: PendingPins::default(),
            },
        }
    }
}

/// The write loop's state, apart from the coordinator. See the module docs.
#[derive(Debug)]
struct PinWriter {
    handle: PinnedPlanStoreHandle,
    pending: PendingPins,
}

impl PinWriter {
    fn pin(&mut self, id: GlobalId) {
        self.pending.pin(id);
    }

    fn remove(&mut self, id: GlobalId) {
        self.pending.remove(id);
    }

    /// Calls `send` if something waits and no batch is out. `send` must lead
    /// to a call to [`PinWriter::send_next_batch`].
    fn schedule(&mut self, send: impl FnOnce()) {
        if self.pending.try_schedule() {
            send();
        }
    }

    /// Sends up to `max` pins, each recorded by `record`, and every removal to
    /// the store, then calls `on_applied` once the store has applied them.
    /// `on_applied` must lead to another call. Does nothing, and goes idle,
    /// when nothing waits.
    fn send_next_batch(
        &mut self,
        max: usize,
        mut record: impl FnMut(GlobalId) -> Option<PinRecord>,
        on_applied: impl FnOnce() + Send + 'static,
    ) {
        let Some((ids, remove)) = self.pending.next_batch(max) else {
            return;
        };
        let records = ids
            .into_iter()
            .filter_map(|id| record(id).map(|record| (id, record)))
            .collect();
        let applied = self.handle.update(records, remove);
        mz_ore::task::spawn(|| "pinned-plan-batch", async move {
            applied.await;
            on_applied();
        });
    }
}

/// The pins and removals waiting for the store.
#[derive(Debug, Default)]
struct PendingPins {
    to_pin: BTreeSet<GlobalId>,
    to_remove: BTreeSet<GlobalId>,
    /// Whether a batch is scheduled or out.
    busy: bool,
}

impl PendingPins {
    fn pin(&mut self, id: GlobalId) {
        self.to_pin.insert(id);
    }

    /// Cancels `id`'s pending pin and queues the removal of its records.
    fn remove(&mut self, id: GlobalId) {
        self.to_pin.remove(&id);
        self.to_remove.insert(id);
    }

    /// Marks a batch scheduled and returns true if something waits and no
    /// batch is out. The caller must then schedule it.
    fn try_schedule(&mut self) -> bool {
        if self.busy || (self.to_pin.is_empty() && self.to_remove.is_empty()) {
            return false;
        }
        self.busy = true;
        true
    }

    /// Takes up to `max` pins and every removal, once the previous batch has
    /// been applied. Returns `None`, and goes idle, when nothing waits.
    fn next_batch(&mut self, max: usize) -> Option<(Vec<GlobalId>, BTreeSet<GlobalId>)> {
        let ids: Vec<_> = std::iter::from_fn(|| self.to_pin.pop_first())
            .take(max)
            .collect();
        let remove = std::mem::take(&mut self.to_remove);
        self.busy = !ids.is_empty() || !remove.is_empty();
        self.busy.then_some((ids, remove))
    }
}

impl Coordinator {
    /// Returns the plan stored for `id` in place of `plan` when instantiation
    /// is on and a usable plan is stored, and `plan` itself otherwise. Called
    /// once per index and materialized view at bootstrap. Never writes, but a
    /// writable process queues `id` to be pinned when its record is missing,
    /// unreadable, or unusable.
    ///
    /// A stored plan that cannot be read or instantiated increments
    /// `mz_pinned_plan_fallbacks_total`, which a test that expects to run its
    /// stored plans should assert is zero.
    pub(crate) fn bootstrap_pinned_plan(
        &mut self,
        id: GlobalId,
        plan: LirDataflowDescription,
    ) -> LirDataflowDescription {
        let read_only = self.controller.read_only();
        let Some(pinned_plans) = &mut self.pinned_plans else {
            return plan;
        };
        let instantiate = pinned_plans.instantiate;
        let Some(opened) = &mut pinned_plans.opened else {
            soft_panic_or_log!("bootstrap_pinned_plan({id}) after bootstrap");
            return plan;
        };
        let (plan, needs_pin) = match opened.take(id) {
            Lookup::Recorded {
                record: PinRecord::Pinned(pinned),
                ..
            } if instantiate => {
                let ctx = CatalogInstantiationContext {
                    catalog: self.catalog().state(),
                    transient_ids: &self.transient_id_gen,
                };
                match pinned.instantiate(&ctx, plan.debug_name.clone()) {
                    Ok(instantiated) => (instantiated, false),
                    Err(e) => {
                        pinned_plan_fallback(&self.metrics, id, format!("instantiating: {e}"));
                        (plan, true)
                    }
                }
            }
            Lookup::Recorded { .. } => (plan, false),
            Lookup::Unreadable(e) => {
                pinned_plan_fallback(&self.metrics, id, format!("reading: {e}"));
                (plan, true)
            }
            // A read-only process's catalog snapshot can include an item the
            // leader committed but whose record had not landed by the time of
            // the store's scan, so only a writable process counts lost writes.
            Lookup::Lost if read_only => (plan, true),
            Lookup::Lost => {
                warn!("pinned plan for {id}: its record was never written");
                self.metrics.pinned_plan_lost_writes.inc();
                (plan, true)
            }
            Lookup::NewerOnly | Lookup::Unrecorded => (plan, true),
        };
        // Builtin items read builtin collections, so `pin_record` could only
        // record them as unpinnable.
        if needs_pin
            && !read_only
            && id.is_user()
            && let Some(pinned_plans) = &mut self.pinned_plans
        {
            pinned_plans.writer.pin(id);
        }
        plan
    }

    /// Releases the store's contents at open and starts writing the pins
    /// bootstrap queued.
    pub(crate) fn pinned_plans_bootstrap_complete(&mut self) {
        let Some(pinned_plans) = &mut self.pinned_plans else {
            return;
        };
        pinned_plans.opened = None;
        let queued = pinned_plans.writer.pending.to_pin.len();
        if queued > 0 {
            info!("pinning {queued} items with missing, unreadable, or unusable records");
        }
        self.schedule_pinned_plan_batch();
    }

    /// Queues the pin of `id`'s physical plan, which the catalog must already
    /// hold.
    pub(crate) fn queue_pin(&mut self, id: GlobalId) {
        if self.controller.read_only() {
            return;
        }
        if let Some(pinned_plans) = &mut self.pinned_plans {
            pinned_plans.writer.pin(id);
            self.schedule_pinned_plan_batch();
        }
    }

    /// Removes the records stored for `id`, the export of a dropped index or
    /// materialized view, and cancels its pending pin.
    pub(crate) fn drop_pinned_plan(&mut self, id: GlobalId) {
        if self.controller.read_only() {
            return;
        }
        if let Some(pinned_plans) = &mut self.pinned_plans {
            pinned_plans.writer.remove(id);
            self.schedule_pinned_plan_batch();
        }
    }

    fn schedule_pinned_plan_batch(&mut self) {
        let Some(pinned_plans) = &mut self.pinned_plans else {
            return;
        };
        // Bootstrap schedules once it is complete.
        if pinned_plans.opened.is_some() {
            return;
        }
        let internal_cmd_tx = &self.internal_cmd_tx;
        pinned_plans.writer.schedule(|| {
            // If the send fails, we are shutting down.
            let _ = internal_cmd_tx.send(Message::PinnedPlanBatch);
        });
    }

    /// Writes the next batch of pins and removals, then sends the next
    /// [`Message::PinnedPlanBatch`] once the store has applied it.
    pub(crate) fn message_pinned_plan_batch(&mut self) {
        let Coordinator {
            pinned_plans,
            catalog,
            metrics,
            internal_cmd_tx,
            ..
        } = self;
        let Some(pinned_plans) = pinned_plans else {
            return;
        };
        let internal_cmd_tx = internal_cmd_tx.clone();
        pinned_plans.writer.send_next_batch(
            PINNED_PLAN_BATCH_SIZE,
            |id| {
                let Some(plan) = catalog.try_get_physical_plan(&id) else {
                    soft_panic_or_log!("pinned plan for {id}: no physical plan in the catalog");
                    return None;
                };
                Some(pin_record(catalog, metrics, id, plan))
            },
            move || {
                // If the send fails, we are shutting down.
                let _ = internal_cmd_tx.send(Message::PinnedPlanBatch);
            },
        );
    }
}

/// The record of `plan` as `id`'s pin, or why it could not be pinned.
///
/// A failure to pin for a reason other than a builtin dependency increments
/// `mz_pinned_plan_fallbacks_total`.
fn pin_record(
    catalog: &Catalog,
    metrics: &Metrics,
    id: GlobalId,
    plan: &LirDataflowDescription,
) -> PinRecord {
    match PinnedDataflow::pin(plan.clone(), catalog.state()) {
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
            pinned_plan_fallback(metrics, id, format!("pinning: {e}"));
            PinRecord::Unpinnable(e.to_string())
        }
    }
}

fn pinned_plan_fallback(metrics: &Metrics, id: GlobalId, e: String) {
    warn!("pinned plan for {id}: {e}");
    metrics.pinned_plan_fallbacks.inc();
}

#[cfg(test)]
#[path = "pinned_plans_turmoil_tests.rs"]
mod turmoil_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(ids: impl IntoIterator<Item = u64>) -> Vec<GlobalId> {
        ids.into_iter().map(GlobalId::User).collect()
    }

    #[mz_ore::test]
    fn a_drop_cancels_a_pin_waiting_behind_a_batch() {
        let mut pending = PendingPins::default();
        pending.pin(GlobalId::User(1));
        assert!(pending.try_schedule());
        assert_eq!(pending.next_batch(10), Some((ids([1]), BTreeSet::new())));
        pending.pin(GlobalId::User(2));
        pending.remove(GlobalId::User(2));
        assert!(!pending.try_schedule(), "a batch is still out");
        assert_eq!(
            pending.next_batch(10),
            Some((vec![], BTreeSet::from([GlobalId::User(2)]))),
            "the dropped item is removed, not pinned"
        );
    }

    #[mz_ore::test]
    fn a_drop_after_its_pin_was_sent_removes_it_in_a_later_batch() {
        let mut pending = PendingPins::default();
        pending.pin(GlobalId::User(1));
        assert!(pending.try_schedule());
        assert_eq!(pending.next_batch(10), Some((ids([1]), BTreeSet::new())));
        pending.remove(GlobalId::User(1));
        assert_eq!(
            pending.next_batch(10),
            Some((vec![], BTreeSet::from([GlobalId::User(1)])))
        );
    }

    #[mz_ore::test]
    fn one_bounded_batch_is_out_at_a_time() {
        let mut pending = PendingPins::default();
        for id in 0..25 {
            pending.pin(GlobalId::User(id));
        }
        assert!(pending.try_schedule());
        assert!(!pending.try_schedule(), "one message at a time");
        assert_eq!(pending.next_batch(10).map(|(ids, _)| ids.len()), Some(10));
        assert!(
            !pending.try_schedule(),
            "the batch is out until it is applied"
        );
        assert_eq!(pending.next_batch(10).map(|(ids, _)| ids.len()), Some(10));
        assert_eq!(pending.next_batch(10).map(|(ids, _)| ids.len()), Some(5));
        assert_eq!(pending.next_batch(10), None);
        assert!(!pending.try_schedule(), "nothing waits");
        pending.pin(GlobalId::User(99));
        assert!(
            pending.try_schedule(),
            "idle, so a new pin schedules a batch"
        );
    }
}
