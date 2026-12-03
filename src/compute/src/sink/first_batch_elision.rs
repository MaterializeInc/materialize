// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Coordination for eliding the persist feedback of an MV sink's first batch into a new shard.
//!
//! After the sink appends batch `B` for `[lower, upper)`, every write worker keeps its part of `B`
//! in the correction buffer until the persist feedback `-B` arrives and cancels it. For the first
//! batch of a hydrating sink, `B` is the whole snapshot, so the buffer briefly holds it twice.
//!
//! When the first append into a new shard succeeds, the shard's contents below `upper` are exactly
//! the appended batch, so the write workers can drop their parts of it right away and skip all
//! feedback at times before `upper`. A shard counts as new if its upper was still the minimum
//! time, which makes the append worker bring it to `lower` with an empty append first.
//!
//! The decision must reach every write worker, or the shard ends up with duplicated or missing
//! updates. The append worker publishes it through a process-global registry, so elision only
//! applies when all workers of the replica run in one process. Each write worker that wrote the
//! candidate batch holds its view of the persist frontier at `lower` until the decision arrives:
//! its buffer's times stay unadvanced, so the updates before `upper` can still be told apart.
//!
//! Every path on which the append worker settles the candidate batch must publish an outcome,
//! since the waiting write workers otherwise never advance past `lower`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};

use mz_compute_types::dyncfgs::MV_SINK_ELIDE_FIRST_BATCH_FEEDBACK;
use mz_dyncfg::ConfigSet;
use mz_repr::{GlobalId, Timestamp};
use timely::progress::Antichain;
use timely::scheduling::SyncActivator;
use tokio::sync::watch;
use tracing::info;

/// The append worker's decision for a sink's candidate batch.
#[derive(Clone, Debug)]
pub enum Outcome {
    /// The batch was appended into a new shard, so all updates and feedback before the given
    /// `upper` are to be dropped.
    Elided(Antichain<Timestamp>),
    /// The batch's updates stay in the buffer until their feedback cancels them.
    Kept,
}

struct Inner {
    /// Whether elision was enabled when the sink was rendered in this process.
    enabled: bool,
    /// The number of write operators of this process.
    writers: usize,
    /// Activators of write operators that are woken through Timely.
    activators: Vec<SyncActivator>,
    /// Whether all workers of the replica run write operators in this process. Fixed by the first
    /// evaluation, so every party sees the same value.
    eligible: Option<bool>,
}

/// The process-local elision state of one sink instance.
pub struct Elision {
    sink_id: GlobalId,
    peers: usize,
    inner: Mutex<Inner>,
    outcome: watch::Sender<Option<Outcome>>,
}

type Key = (GlobalId, Option<Timestamp>);

static REGISTRY: Mutex<BTreeMap<Key, Weak<Elision>>> = Mutex::new(BTreeMap::new());

impl Elision {
    /// Returns the elision state for the sink instance `(sink_id, as_of)` in this process.
    ///
    /// NOTE: a sink rendered again with the same `as_of` while its previous instance is still
    /// alive in this process shares the previous instance's state.
    pub fn get(
        sink_id: GlobalId,
        as_of: &Antichain<Timestamp>,
        peers: usize,
        config: &ConfigSet,
    ) -> Arc<Self> {
        let key = (sink_id, as_of.as_option().copied());
        let mut registry = REGISTRY.lock().expect("lock poisoned");
        registry.retain(|_, weak| weak.strong_count() > 0);
        if let Some(elision) = registry.get(&key).and_then(Weak::upgrade) {
            return elision;
        }
        let elision = Arc::new(Self {
            sink_id,
            peers,
            inner: Mutex::new(Inner {
                enabled: MV_SINK_ELIDE_FIRST_BATCH_FEEDBACK.get(config),
                writers: 0,
                activators: Vec::new(),
                eligible: None,
            }),
            outcome: watch::Sender::new(None),
        });
        registry.insert(key, Arc::downgrade(&elision));
        elision
    }

    /// Registers a write operator of this process, woken through `activator` if given.
    pub fn register_writer(&self, activator: Option<SyncActivator>) {
        let mut inner = self.inner.lock().expect("lock poisoned");
        inner.writers += 1;
        inner.activators.extend(activator);
    }

    /// Whether the candidate batch may be elided.
    ///
    /// Write workers ask once they wrote the candidate batch and the append worker once it
    /// appended it. All workers' write operators exist by then, because the `desired` frontier
    /// cannot pass the `as_of` before every worker rendered the dataflow.
    pub fn eligible(&self) -> bool {
        let mut inner = self.inner.lock().expect("lock poisoned");
        if !inner.enabled {
            return false;
        }
        let all_local = inner.writers == self.peers;
        *inner.eligible.get_or_insert(all_local)
    }

    /// The published outcome, if any.
    pub fn outcome(&self) -> Option<Outcome> {
        self.outcome.borrow().clone()
    }

    /// A receiver that changes once the outcome is published.
    pub fn subscribe(&self) -> watch::Receiver<Option<Outcome>> {
        self.outcome.subscribe()
    }

    /// Publishes the outcome for the candidate batch and wakes the write operators.
    ///
    /// Only the first outcome counts.
    pub fn publish(&self, outcome: Outcome) {
        let published = self.outcome.send_if_modified(|current| {
            if current.is_some() {
                return false;
            }
            *current = Some(outcome.clone());
            true
        });
        if published {
            info!(sink_id = %self.sink_id, ?outcome, "published first batch outcome");
            let inner = self.inner.lock().expect("lock poisoned");
            for activator in &inner.activators {
                let _ = activator.activate();
            }
        }
    }
}
