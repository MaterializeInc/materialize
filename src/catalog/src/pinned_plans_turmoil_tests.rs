// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Fault-injection tests of the pinned plan store under turmoil.
//!
//! Persist's consensus and blob run as simulated hosts, so a test can race
//! two processes, crash one mid-write, or cut it off from persist, all on a
//! simulated clock and replayable from the seed. Each test runs many seeds,
//! asserts its property on every one, and asserts that the seeds together
//! reached each outcome the property allows, so that a test cannot pass by
//! never exercising its race.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use mz_dyncfg::ConfigUpdates;
use mz_ore::metrics::MetricsRegistry;
use mz_persist_client::PersistClient;
use mz_persist_client::cache::PersistClientCache;
use mz_persist_types::{PersistLocation, ShardId};
use mz_repr::GlobalId;

use super::*;

const SEEDS: u64 = 32;

fn sim(seed: u64) -> turmoil::Sim<'static> {
    turmoil::Builder::new()
        .rng_seed(seed)
        .simulation_duration(Duration::from_secs(600))
        // Every message takes at least a couple of ticks, so a write spans
        // enough steps for a crash to land at each point in it.
        .min_message_latency(Duration::from_millis(2))
        .max_message_latency(Duration::from_millis(10))
        .build()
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

fn config(
    persist: PersistClient,
    shard_id: ShardId,
    item_ids: impl IntoIterator<Item = u64>,
    access: Access,
    metrics: PinnedPlanStoreMetrics,
) -> PinnedPlanStoreConfig {
    PinnedPlanStoreConfig {
        persist,
        shard_id,
        item_ids: item_ids.into_iter().map(GlobalId::User).collect(),
        access,
        watermark: None,
        dyncfgs: dyncfgs(Duration::from_secs(30)),
        metrics,
    }
}

fn dyncfgs(retry_budget: Duration) -> ConfigSet {
    let dyncfgs = ConfigSet::default().add(&PINNED_PLAN_WRITE_RETRY_MAX_DURATION);
    let mut updates = ConfigUpdates::default();
    updates.add(&PINNED_PLAN_WRITE_RETRY_MAX_DURATION, retry_budget);
    updates.apply(&dyncfgs);
    dyncfgs
}

fn writable(epoch: i64) -> Access {
    Access::Writable {
        epoch: Epoch::new(epoch).expect("nonzero"),
    }
}

fn metrics() -> PinnedPlanStoreMetrics {
    PinnedPlanStoreMetrics::register(&MetricsRegistry::new())
}

fn pin(id: u64) -> PinRecord {
    PinRecord::Unpinnable(format!("record for u{id}"))
}

/// A slot a host fills in and the test reads once the host is done.
type Shared<T> = Rc<RefCell<Option<T>>>;

fn step_until<T>(sim: &mut turmoil::Sim, shared: &Shared<T>) -> T {
    while shared.borrow().is_none() {
        sim.step().expect("simulation runs");
    }
    shared.borrow_mut().take().expect("filled")
}

/// Takes each of `ids` and returns those with records.
fn recorded_ids(opened: &mut OpenedPins, ids: impl IntoIterator<Item = u64>) -> BTreeSet<u64> {
    ids.into_iter()
        .filter(|id| matches!(opened.take(GlobalId::User(*id)), Lookup::Recorded { .. }))
        .collect()
}

/// Opens the store read-only on a fresh host and returns the ids with records.
fn records(
    sim: &mut turmoil::Sim,
    location: &PersistLocation,
    shard_id: ShardId,
    ids: impl IntoIterator<Item = u64> + Clone + 'static,
) -> BTreeSet<u64> {
    let result: Shared<BTreeSet<u64>> = Rc::default();
    let name = format!("reader-{}", sim.elapsed().as_nanos());
    sim.host(name.as_str(), {
        let (location, result) = (location.clone(), Rc::clone(&result));
        move || {
            let (location, result, ids) = (location.clone(), Rc::clone(&result), ids.clone());
            async move {
                let persist = persist(location).await;
                let config = config(persist, shard_id, ids.clone(), Access::ReadOnly, metrics());
                let (_, mut opened) = PinnedPlanStoreHandle::spawn(config)
                    .await
                    .expect("open fences");
                result.borrow_mut().replace(recorded_ids(&mut opened, ids));
                Ok(())
            }
        }
    });
    step_until(sim, &result)
}

/// An old leader keeps writing while a new leader opens with a newer epoch.
/// Every record the old leader wrote either landed before the fence, and the
/// new leader's open returned it, or never landed (property 1 and 2).
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn a_fenced_leaders_writes_precede_the_fence_or_never_land() {
    const IDS: u64 = 20;
    let mut raced = 0;
    for seed in 0..SEEDS {
        let mut sim = sim(seed);
        let location = init_persist(&mut sim);
        let shard_id = ShardId::new();

        let fenced: Shared<u64> = Rc::default();
        sim.host("old", {
            let (location, fenced) = (location.clone(), Rc::clone(&fenced));
            move || {
                let (location, fenced) = (location.clone(), Rc::clone(&fenced));
                async move {
                    let persist = persist(location).await;
                    let metrics = metrics();
                    let config = config(persist, shard_id, [], writable(1), metrics.clone());
                    let (handle, _) = PinnedPlanStoreHandle::spawn(config)
                        .await
                        .expect("open fences");
                    let mut writes = Vec::new();
                    for id in 0..IDS {
                        writes.push(
                            handle.update(vec![(GlobalId::User(id), pin(id))], BTreeSet::new()),
                        );
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    futures::future::join_all(writes).await;
                    fenced.borrow_mut().replace(metrics.writes_fenced.get());
                    Ok(())
                }
            }
        });
        // The new leader opens somewhere between before the old one and after
        // all its writes.
        let delay = Duration::from_millis(seed * 1000 / SEEDS);
        let opened: Shared<BTreeSet<u64>> = Rc::default();
        sim.host("new", {
            let (location, opened) = (location.clone(), Rc::clone(&opened));
            move || {
                let (location, opened) = (location.clone(), Rc::clone(&opened));
                async move {
                    tokio::time::sleep(delay).await;
                    let persist = persist(location).await;
                    let config = config(persist, shard_id, 0..IDS, writable(2), metrics());
                    let (_, mut pins) = PinnedPlanStoreHandle::spawn(config)
                        .await
                        .expect("open fences");
                    opened.borrow_mut().replace(recorded_ids(&mut pins, 0..IDS));
                    Ok(())
                }
            }
        });

        let opened = step_until(&mut sim, &opened);
        let fenced = step_until(&mut sim, &fenced);
        let landed = records(&mut sim, &location, shard_id, 0..IDS);
        assert_eq!(
            landed, opened,
            "seed {seed}: the old leader's records are exactly those the new leader's open saw"
        );
        if !opened.is_empty() && fenced > 0 {
            raced += 1;
        }
    }
    assert!(
        raced > 0,
        "no seed had the new leader open while the old leader was writing"
    );
}

/// A writer the fence does not stop appends continuously, so every attempt
/// of the leader's write conflicts. The leader drops the batch once the
/// retry budget runs out, counts it, and the record never lands (property 6).
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn a_write_that_conflicts_for_the_whole_budget_is_dropped() {
    // At the default 30 s budget, the constant appends cost about 8 s of real
    // time per seed in a debug build. The property does not depend on the
    // budget's size.
    const BUDGET: Duration = Duration::from_secs(2);
    for seed in 0..4 {
        let mut sim = sim(seed);
        let location = init_persist(&mut sim);
        let shard_id = ShardId::new();
        let opened: Shared<()> = Rc::default();
        let slowed: Rc<RefCell<bool>> = Rc::default();
        let done: Shared<(u64, u64, Duration)> = Rc::default();
        sim.host("leader", {
            let (location, opened, slowed, done) = (
                location.clone(),
                Rc::clone(&opened),
                Rc::clone(&slowed),
                Rc::clone(&done),
            );
            move || {
                let (location, opened, slowed, done) = (
                    location.clone(),
                    Rc::clone(&opened),
                    Rc::clone(&slowed),
                    Rc::clone(&done),
                );
                async move {
                    let persist = persist(location).await;
                    let metrics = metrics();
                    let mut config = config(persist, shard_id, [], writable(1), metrics.clone());
                    config.dyncfgs = dyncfgs(BUDGET);
                    let (handle, _) = PinnedPlanStoreHandle::spawn(config)
                        .await
                        .expect("open fences");
                    opened.borrow_mut().replace(());
                    while !*slowed.borrow() {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    let start = Instant::now();
                    handle
                        .update(vec![(GlobalId::User(0), pin(0))], BTreeSet::new())
                        .await;
                    done.borrow_mut().replace((
                        metrics.writes_dropped.get(),
                        metrics.write_retries.get(),
                        start.elapsed(),
                    ));
                    Ok(())
                }
            }
        });

        // Slow the leader's round trips enough for the churn to append between
        // its sync and its compare-and-append. The link exists only once the
        // leader has talked to consensus.
        step_until(&mut sim, &opened);
        // The churn starts after the open, which would otherwise conflict too.
        sim.host("churn", {
            let location = location.clone();
            move || {
                let location = location.clone();
                async move {
                    let persist = persist(location).await;
                    let mut cache =
                        DurableCache::<PinCodec>::new(&persist, shard_id, "churn").await;
                    let mut n = 0u64;
                    loop {
                        let val = Bytes::from(n.to_string());
                        cache.set(&Bytes::from("churn"), Some(&val)).await;
                        n += 1;
                    }
                }
            }
        });
        sim.set_link_latency("leader", "consensus", Duration::from_millis(50));
        *slowed.borrow_mut() = true;
        let (dropped, retries, elapsed) = step_until(&mut sim, &done);
        assert_eq!(dropped, 1, "seed {seed}: the batch is dropped");
        assert!(retries > 0, "seed {seed}: the write was retried");
        assert!(
            elapsed >= BUDGET - MAX_BACKOFF,
            "seed {seed}: the write gave up after about the budget, not {elapsed:?}"
        );
        sim.crash("churn");
        assert!(
            records(&mut sim, &location, shard_id, [0]).is_empty(),
            "seed {seed}: the dropped record never landed"
        );
    }
}

/// An old leader keeps writing while a new leader opens with no retry budget,
/// so the open fails on its first conflict. A failed open leaves no handle to
/// write with and changes nothing: the old fence and the stale record the
/// open would have removed both remain (property 1).
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn an_open_that_cannot_fence_fails_and_changes_nothing() {
    const WRITES: u64 = 20;
    const STALE: u64 = 1000;
    let mut outcomes = BTreeSet::new();
    for seed in 0..SEEDS {
        let mut sim = sim(seed);
        let location = init_persist(&mut sim);
        let shard_id = ShardId::new();

        let old_opened: Shared<()> = Rc::default();
        sim.host("old", {
            let (location, old_opened) = (location.clone(), Rc::clone(&old_opened));
            move || {
                let (location, old_opened) = (location.clone(), Rc::clone(&old_opened));
                async move {
                    let persist = persist(location).await;
                    let config = config(persist, shard_id, [], writable(1), metrics());
                    let (handle, _) = PinnedPlanStoreHandle::spawn(config)
                        .await
                        .expect("open fences");
                    handle
                        .update(vec![(GlobalId::User(STALE), pin(STALE))], BTreeSet::new())
                        .await;
                    old_opened.borrow_mut().replace(());
                    for id in 0..WRITES {
                        handle
                            .update(vec![(GlobalId::User(id), pin(id))], BTreeSet::new())
                            .await;
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    Ok(())
                }
            }
        });
        step_until(&mut sim, &old_opened);

        // The new leader opens at a seed-chosen point in the old leader's
        // writes, so some opens race a write and some do not.
        let delay = Duration::from_millis(seed * 3);
        let fenced: Shared<bool> = Rc::default();
        sim.host("new", {
            let (location, fenced) = (location.clone(), Rc::clone(&fenced));
            move || {
                let (location, fenced) = (location.clone(), Rc::clone(&fenced));
                async move {
                    tokio::time::sleep(delay).await;
                    let persist = persist(location).await;
                    let mut config = config(persist, shard_id, [], writable(2), metrics());
                    config.dyncfgs = dyncfgs(Duration::ZERO);
                    let opened = PinnedPlanStoreHandle::spawn(config).await;
                    fenced.borrow_mut().replace(opened.is_ok());
                    Ok(())
                }
            }
        });
        let fenced = step_until(&mut sim, &fenced);
        sim.crash("old");

        let shard: Shared<(Option<Bytes>, bool)> = Rc::default();
        sim.host("inspector", {
            let (location, shard) = (location.clone(), Rc::clone(&shard));
            move || {
                let (location, shard) = (location.clone(), Rc::clone(&shard));
                async move {
                    let persist = persist(location).await;
                    let cache = DurableCache::<PinCodec>::new(&persist, shard_id, "test").await;
                    let fence = cache.get_local(&Key::Fence.encode()).cloned();
                    let records = testing::records(&persist, shard_id).await;
                    let stale = records.contains_key(&(GlobalId::User(STALE), LIR_VERSION));
                    shard.borrow_mut().replace((fence, stale));
                    Ok(())
                }
            }
        });
        let (fence, stale) = step_until(&mut sim, &shard);
        let expected = if fenced { "2" } else { "1" };
        assert_eq!(
            fence,
            Some(Bytes::from(expected)),
            "seed {seed}: only a successful open fences"
        );
        assert_eq!(
            stale, !fenced,
            "seed {seed}: only a successful open removes stale records"
        );
        outcomes.insert(fenced);
    }
    assert_eq!(
        outcomes,
        BTreeSet::from([false, true]),
        "the seeds reached both a failed and a successful open"
    );
}

/// While the leader is cut off from consensus, persist retries on its own and
/// the store's retry budget never starts. The pending write shows on the
/// oldest-pending gauge until the partition heals, and then lands.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn a_write_stuck_in_persist_shows_on_the_gauge_and_lands_after_repair() {
    let mut sim = sim(0);
    let location = init_persist(&mut sim);
    let shard_id = ShardId::new();

    let opened: Shared<PinnedPlanStoreMetrics> = Rc::default();
    let done: Shared<()> = Rc::default();
    let partitioned: Rc<RefCell<bool>> = Rc::default();
    sim.host("leader", {
        let (location, opened, done, partitioned) = (
            location.clone(),
            Rc::clone(&opened),
            Rc::clone(&done),
            Rc::clone(&partitioned),
        );
        move || {
            let (location, opened, done, partitioned) = (
                location.clone(),
                Rc::clone(&opened),
                Rc::clone(&done),
                Rc::clone(&partitioned),
            );
            async move {
                let persist = persist(location).await;
                let metrics = metrics();
                let config = config(persist, shard_id, [], writable(1), metrics.clone());
                let (handle, _) = PinnedPlanStoreHandle::spawn(config)
                    .await
                    .expect("open fences");
                opened.borrow_mut().replace(metrics);
                while !*partitioned.borrow() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                handle
                    .update(vec![(GlobalId::User(0), pin(0))], BTreeSet::new())
                    .await;
                done.borrow_mut().replace(());
                Ok(())
            }
        }
    });

    let metrics = step_until(&mut sim, &opened);
    sim.partition("leader", "consensus");
    *partitioned.borrow_mut() = true;
    let stuck_from = sim.elapsed();
    while sim.elapsed() < stuck_from + Duration::from_secs(60) {
        sim.step().expect("simulation runs");
    }
    assert!(done.borrow().is_none(), "the write waits on persist");
    assert!(
        metrics.oldest_pending_write.get() > 0.0,
        "the gauge shows a pending write"
    );
    assert_eq!(
        metrics.writes_dropped.get(),
        0,
        "the retry budget covers conflicts, not a hung persist call"
    );

    sim.repair("leader", "consensus");
    step_until(&mut sim, &done);
    assert_eq!(metrics.oldest_pending_write.get(), 0.0);
    assert_eq!(
        records(&mut sim, &location, shard_id, [0]),
        BTreeSet::from([0])
    );
}

/// The leader crashes at a seed-chosen point while writing a record at the
/// watermark. The next leader's open finds the record or reports it lost,
/// and nothing else (property 5).
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn a_crash_mid_write_leaves_the_record_or_reports_it_lost() {
    let mut outcomes = BTreeMap::new();
    for seed in 0..SEEDS {
        let mut sim = sim(seed);
        let location = init_persist(&mut sim);
        let shard_id = ShardId::new();

        // The leader writes at a seed-chosen time and crashes at a fixed one,
        // so the crash lands before the write is sent, while it is in
        // flight, or after it is durable. A message already sent still
        // arrives after its sender crashes.
        let write_after = Duration::from_millis(seed);
        let ready: Shared<()> = Rc::default();
        let done: Shared<()> = Rc::default();
        sim.host("leader", {
            let (location, ready, done) = (location.clone(), Rc::clone(&ready), Rc::clone(&done));
            move || {
                let (location, ready, done) =
                    (location.clone(), Rc::clone(&ready), Rc::clone(&done));
                async move {
                    let persist = persist(location).await;
                    let config = config(persist, shard_id, [], writable(1), metrics());
                    let (handle, _) = PinnedPlanStoreHandle::spawn(config)
                        .await
                        .expect("open fences");
                    ready.borrow_mut().replace(());
                    tokio::time::sleep(write_after).await;
                    handle
                        .update(vec![(GlobalId::User(0), pin(0))], BTreeSet::new())
                        .await;
                    done.borrow_mut().replace(());
                    Ok(())
                }
            }
        });
        step_until(&mut sim, &ready);
        let crash_at = sim.elapsed() + Duration::from_millis(SEEDS / 2);
        while sim.elapsed() < crash_at {
            sim.step().expect("simulation runs");
        }
        let crashed = done.borrow().is_none();
        sim.crash("leader");

        let next: Shared<OpenedPins> = Rc::default();
        sim.host("next", {
            let (location, next) = (location.clone(), Rc::clone(&next));
            move || {
                let (location, next) = (location.clone(), Rc::clone(&next));
                async move {
                    let persist = persist(location).await;
                    let mut config = config(persist, shard_id, [0], writable(2), metrics());
                    config.watermark = Some(GlobalId::User(0));
                    let (_, opened) = PinnedPlanStoreHandle::spawn(config)
                        .await
                        .expect("open fences");
                    next.borrow_mut().replace(opened);
                    Ok(())
                }
            }
        });
        let mut opened = step_until(&mut sim, &next);
        let id = GlobalId::User(0);
        let present = match opened.take(id) {
            Lookup::Recorded { .. } => true,
            Lookup::Lost => false,
            lookup => panic!("seed {seed}: the record is present or lost, not {lookup:?}"),
        };
        *outcomes.entry((crashed, present)).or_insert(0) += 1;
    }
    for (crashed, present) in [(true, false), (true, true), (false, true)] {
        assert!(
            outcomes.contains_key(&(crashed, present)),
            "no seed reached crashed={crashed}, present={present}: {outcomes:?}"
        );
    }
}
