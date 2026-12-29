// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The coordinator's pinned plan write loop against the real store, under
//! turmoil.
//!
//! The coordinator itself does not run under turmoil, so a `coordinator` host
//! stands in for it, driving the coordinator's [`PinWriter`]. One task handles
//! events in order, as the coordinator's message loop does, and a create or
//! drop changes the live items and the writer in one step. The coordinator's
//! own wiring, such as the drop's place in the catalog implications, is
//! exercised only end to end, by `test_pinned_plans_disabled`.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;

use mz_adapter_types::dyncfgs::PINNED_PLAN_WRITE_RETRY_MAX_DURATION;
use mz_catalog::durable::Epoch;
use mz_catalog::pinned_plans::{
    Access, Lookup, PinRecord, PinnedPlanStoreConfig, PinnedPlanStoreHandle, PinnedPlanStoreMetrics,
};
use mz_dyncfg::ConfigSet;
use mz_ore::metrics::MetricsRegistry;
use mz_persist_client::PersistClient;
use mz_persist_client::cache::PersistClientCache;
use mz_persist_types::{PersistLocation, ShardId};
use mz_repr::GlobalId;
use tokio::sync::mpsc;

use super::{PendingPins, PinWriter};

const SEEDS: u64 = 32;
const ITEMS: u64 = 30;
/// Small, so that the items span several batches.
const BATCH: usize = 4;

/// Where an item's pin was when the item was dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum DropTiming {
    /// Waiting in `PendingPins`, so the drop cancels it.
    Queued,
    /// In the batch the store is applying.
    InFlight,
    /// Applied by the store.
    Landed,
}

enum Event {
    Create(u64),
    Drop(u64),
    Batch,
    /// The schedule of creates and drops is over.
    Done,
}

fn init_persist(sim: &mut turmoil::Sim) -> PersistLocation {
    use mz_persist::turmoil::*;

    sim.host("consensus", {
        let state = ConsensusState::new();
        move || serve_consensus(7000, state.clone())
    });
    sim.host("blob", {
        let state = BlobState::new();
        move || serve_blob(7000, state.clone())
    });
    PersistLocation {
        blob_uri: "turmoil://blob:7000".parse().expect("valid"),
        consensus_uri: "turmoil://consensus:7000".parse().expect("valid"),
    }
}

async fn persist(location: PersistLocation) -> PersistClient {
    PersistClientCache::new_for_turmoil()
        .open(location)
        .await
        .expect("valid location")
}

fn config(persist: PersistClient, shard_id: ShardId, access: Access) -> PinnedPlanStoreConfig {
    PinnedPlanStoreConfig {
        persist,
        shard_id,
        item_ids: (0..ITEMS).map(GlobalId::User).collect(),
        access,
        watermark: None,
        dyncfgs: ConfigSet::default().add(&PINNED_PLAN_WRITE_RETRY_MAX_DURATION),
        metrics: PinnedPlanStoreMetrics::register(&MetricsRegistry::new()),
    }
}

/// Whether `id` is dropped in `seed`'s schedule, and how long after its create.
fn drop_after(seed: u64, id: u64) -> Option<Duration> {
    ((seed + id) % 3 != 0).then(|| Duration::from_millis((seed * 7 + id * 13) % 60))
}

/// Steps `sim` until a host fills `cell`, failing after 30 simulated seconds.
/// [`turmoil::Sim::step`] does not stop at the builder's simulation duration,
/// so a stalled loop would otherwise step forever.
fn step_until<T>(
    sim: &mut turmoil::Sim<'_>,
    cell: &RefCell<Option<T>>,
    seed: u64,
    what: &str,
) -> T {
    loop {
        if let Some(value) = cell.borrow_mut().take() {
            return value;
        }
        assert!(
            sim.elapsed() < Duration::from_secs(30),
            "seed {seed}: {what} within 30 simulated seconds"
        );
        sim.step().expect("simulation runs");
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn drops_leave_no_record_wherever_their_pin_is() {
    let mut timings = BTreeSet::new();
    for seed in 0..SEEDS {
        let mut sim = turmoil::Builder::new()
            .rng_seed(seed)
            .min_message_latency(Duration::from_millis(2))
            .max_message_latency(Duration::from_millis(10))
            .build();
        let location = init_persist(&mut sim);
        let shard_id = ShardId::new();

        let done: Rc<RefCell<Option<(BTreeSet<u64>, BTreeMap<GlobalId, DropTiming>)>>> =
            Rc::default();
        sim.host("coordinator", {
            let (location, done) = (location.clone(), Rc::clone(&done));
            move || {
                let (location, done) = (location.clone(), Rc::clone(&done));
                async move {
                    let persist = persist(location).await;
                    let writable = Access::Writable {
                        epoch: Epoch::new(1).expect("nonzero"),
                    };
                    let (handle, _) =
                        PinnedPlanStoreHandle::spawn(config(persist, shard_id, writable))
                            .await
                            .expect("open fences");
                    let (tx, mut rx) = mpsc::unbounded_channel();

                    let ddl = tx.clone();
                    mz_ore::task::spawn(|| "ddl", async move {
                        let mut drops = Vec::new();
                        for id in 0..ITEMS {
                            let _ = ddl.send(Event::Create(id));
                            if let Some(after) = drop_after(seed, id) {
                                let ddl = ddl.clone();
                                drops.push(mz_ore::task::spawn(|| "drop", async move {
                                    tokio::time::sleep(after).await;
                                    let _ = ddl.send(Event::Drop(id));
                                }));
                            }
                            tokio::time::sleep(Duration::from_millis(3)).await;
                        }
                        for drop in drops {
                            drop.await;
                        }
                        let _ = ddl.send(Event::Done);
                    });

                    let mut live = BTreeSet::new();
                    let mut writer = PinWriter {
                        handle,
                        pending: PendingPins::default(),
                    };
                    let mut in_flight = BTreeSet::new();
                    let mut dropped = BTreeMap::new();
                    let mut ddl_done = false;
                    while let Some(event) = rx.recv().await {
                        match event {
                            Event::Create(id) => {
                                live.insert(id);
                                writer.pin(GlobalId::User(id));
                            }
                            Event::Drop(id) => {
                                live.remove(&id);
                                let id = GlobalId::User(id);
                                let timing = if writer.pending.to_pin.contains(&id) {
                                    DropTiming::Queued
                                } else if in_flight.contains(&id) {
                                    DropTiming::InFlight
                                } else {
                                    DropTiming::Landed
                                };
                                dropped.insert(id, timing);
                                writer.remove(id);
                            }
                            Event::Batch => {
                                in_flight.clear();
                                let tx = tx.clone();
                                writer.send_next_batch(
                                    BATCH,
                                    |id| {
                                        let GlobalId::User(n) = id else {
                                            unreachable!("only user ids are pinned")
                                        };
                                        assert!(
                                            live.contains(&n),
                                            "seed {seed}: batch pins dropped item {id}"
                                        );
                                        in_flight.insert(id);
                                        Some(PinRecord::Unpinnable(format!("record for {id}")))
                                    },
                                    move || {
                                        let _ = tx.send(Event::Batch);
                                    },
                                );
                            }
                            Event::Done => ddl_done = true,
                        }
                        writer.schedule(|| {
                            let _ = tx.send(Event::Batch);
                        });
                        if ddl_done && !writer.pending.busy {
                            done.borrow_mut().replace((live, dropped));
                            break;
                        }
                    }
                    Ok(())
                }
            }
        });
        let (live, dropped) = step_until(&mut sim, &done, seed, "the write loop drains");
        timings.extend(dropped.values().copied());

        let recorded: Rc<RefCell<Option<BTreeSet<u64>>>> = Rc::default();
        sim.host("inspector", {
            let (location, recorded) = (location.clone(), Rc::clone(&recorded));
            move || {
                let (location, recorded) = (location.clone(), Rc::clone(&recorded));
                async move {
                    let persist = persist(location).await;
                    let (_, mut opened) =
                        PinnedPlanStoreHandle::spawn(config(persist, shard_id, Access::ReadOnly))
                            .await
                            .expect("a read-only open does not fail");
                    let ids = (0..ITEMS)
                        .filter(|id| {
                            matches!(opened.take(GlobalId::User(*id)), Lookup::Recorded { .. })
                        })
                        .collect();
                    recorded.borrow_mut().replace(ids);
                    Ok(())
                }
            }
        });
        let recorded = step_until(&mut sim, &recorded, seed, "the inspector reads the shard");
        assert_eq!(
            recorded, live,
            "seed {seed}: the shard has records for exactly the live items ({dropped:?})"
        );
    }
    assert_eq!(
        timings,
        BTreeSet::from([DropTiming::Queued, DropTiming::InFlight, DropTiming::Landed]),
        "the seeds dropped items whose pins were queued, in flight, and landed"
    );
}
