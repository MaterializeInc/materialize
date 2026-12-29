// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Turmoil tests of [`Catalog::open`].

#![allow(clippy::unwrap_used)]

use std::cell::Cell;
use std::rc::Rc;

use mz_build_info::BuildInfo;

use super::sim::*;
use super::*;
use crate::catalog::{DropObjectInfo, Op};

// NOTE: opening an initialized catalog requires a version that is not below any step in
// `MIGRATIONS`. 999 is the largest minor version persist accepts.
const OLD: Deployment = Deployment {
    build_info: &BuildInfo {
        version: "26.998.0",
        sha: "0000000000000000000000000000000000000000",
    },
    generation: 0,
    force_migration: None,
};
const NEW: Deployment = Deployment {
    build_info: &BuildInfo {
        version: "26.999.0",
        sha: "0000000000000000000000000000000000000000",
    },
    generation: 1,
    force_migration: None,
};

#[test] // allow(test-attribute)
#[cfg_attr(miri, ignore)] // too slow
fn join_after_a_bounce_waits_for_the_new_run() {
    let mut sim = turmoil::Builder::new().build();
    let runs = Rc::new(Cell::new(0));
    let process = Process::spawn(&mut sim, "process", {
        let runs = Rc::clone(&runs);
        move || {
            runs.set(runs.get() + 1);
            let run = runs.get();
            async move {
                tokio::time::sleep(Duration::from_millis(10)).await;
                run
            }
        }
    });
    let finished = Process::spawn(&mut sim, "later", || {
        tokio::time::sleep(Duration::from_millis(50))
    });
    finished.join(&mut sim);
    assert!(!sim.is_host_running("process"), "the first run finished");

    sim.bounce("process");
    assert_eq!(process.join(&mut sim), 2);
}

#[test] // allow(test-attribute)
#[cfg_attr(miri, ignore)] // too slow
#[should_panic(expected = "not done after")]
fn join_of_a_stuck_process_panics() {
    let mut sim = turmoil::Builder::new()
        .tick_duration(Duration::from_secs(1))
        .build();
    Process::spawn(&mut sim, "stuck", std::future::pending::<()>).join(&mut sim);
}

/// Opens the expression cache of `catalog` read-only and returns the ids with local expressions
/// at the build version of `deployment`. `id` counts as an existing item even if it was dropped.
async fn cached_local_ids(
    environment: &Environment,
    deployment: Deployment,
    catalog: &Catalog,
    id: GlobalId,
) -> BTreeSet<GlobalId> {
    let shard_id = catalog
        .storage()
        .await
        .transaction()
        .await
        .unwrap()
        .get_expression_cache_shard()
        .unwrap();
    let persist = environment.persist_client(deployment.build_info).await;
    let dyncfgs = persist.dyncfgs().clone();
    let (_cache, local, _global) =
        ExpressionCacheHandle::spawn_expression_cache(ExpressionCacheConfig {
            build_version: deployment.build_info.semver_version(),
            persist,
            shard_id,
            current_items: BTreeMap::from([(id, RelationVersion::root())]),
            read_only: true,
            compact_shard: false,
            dyncfgs,
        })
        .await;
    local.into_keys().collect()
}

/// What the leader and the test tell each other in
/// `read_only_open_leaves_the_expression_cache_to_a_busy_leader`.
#[derive(Default)]
struct Signals {
    view: Cell<Option<GlobalId>>,
    drop_view: Cell<bool>,
    leader_writes: Cell<u64>,
    stop_leader: Cell<bool>,
}

/// A 0dt deployment caches a view's expressions, the leader drops the view, and the deployment
/// reboots, still read-only, while the leader writes the expression cache back to back. The reboot
/// has to finish and must leave its stale entry in the shard: a read-only open that writes can lose
/// every compare-and-append to the leader (SQL-916).
#[test] // allow(test-attribute)
#[cfg_attr(miri, ignore)] // too slow
fn read_only_open_leaves_the_expression_cache_to_a_busy_leader() {
    configure_tracing_for_turmoil();

    let mut sim = turmoil::Builder::new().rng_seed(seed()).build();
    let environment = Environment::new(&mut sim);
    let signals = Rc::new(Signals::default());

    let leader = Process::spawn(&mut sim, "leader", {
        let (environment, signals) = (environment.clone(), Rc::clone(&signals));
        move || {
            let (environment, signals) = (environment.clone(), Rc::clone(&signals));
            async move {
                let opened = environment.open_catalog(OLD, Mode::Leader).await.unwrap();
                let mut catalog = opened.catalog;
                let (id, global_id) = create_item(
                    &mut catalog,
                    "v",
                    "CREATE VIEW materialize.public.v AS SELECT 1 AS a",
                )
                .await;
                signals.view.set(Some(global_id));

                while !signals.drop_view.get() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                let objects = vec![DropObjectInfo::Item(id)];
                let cascade = false;
                transact(&mut catalog, Op::DropObjects { objects, cascade }).await;

                // Alternate between adding and removing an entry. Rewriting an entry with the same
                // value would append an empty batch.
                let (id, exprs) = opened.uncached_local_exprs.into_iter().next().unwrap();
                while !signals.stop_leader.get() {
                    let writes = signals.leader_writes.get();
                    let (add, remove) = if writes % 2 == 0 {
                        (vec![(id, exprs.clone())], BTreeSet::new())
                    } else {
                        (Vec::new(), BTreeSet::from([id]))
                    };
                    catalog
                        .update_expression_cache(add, Vec::new(), remove)
                        .await;
                    signals.leader_writes.set(writes + 1);
                }
            }
        }
    });
    step_until(&mut sim, || signals.view.get().is_some());
    let view = signals.view.get().unwrap();

    let first_boot = Process::spawn(&mut sim, "new-first-boot", {
        let environment = environment.clone();
        move || {
            let environment = environment.clone();
            async move {
                let opened = environment.open_catalog(NEW, Mode::ReadOnly).await.unwrap();
                let uncached: BTreeSet<_> = opened.uncached_local_exprs.keys().copied().collect();
                // Cache them, as the coordinator does during bootstrap.
                opened
                    .catalog
                    .update_expression_cache(
                        opened.uncached_local_exprs.into_iter().collect(),
                        Vec::new(),
                        BTreeSet::new(),
                    )
                    .await;
                uncached
            }
        }
    });
    let cached = first_boot.join(&mut sim);
    assert!(cached.contains(&view), "the first boot caches the view");

    signals.drop_view.set(true);
    step_until(&mut sim, || signals.leader_writes.get() > 0);

    let reboot = Process::spawn(&mut sim, "new-reboot", {
        let (environment, signals) = (environment.clone(), Rc::clone(&signals));
        move || {
            let (environment, signals) = (environment.clone(), Rc::clone(&signals));
            async move {
                let writes_before = signals.leader_writes.get();
                let opened = environment.open_catalog(NEW, Mode::ReadOnly).await.unwrap();
                let writes = signals.leader_writes.get() - writes_before;
                info!("the leader wrote the cache {writes} times during the reboot's open");
                assert!(writes >= 2, "the leader writes throughout the open");
                assert!(
                    opened.catalog.try_get_entry_by_global_id(&view).is_none(),
                    "the reboot sees the drop"
                );
                let uncached: Vec<_> = opened.uncached_local_exprs.into_keys().collect();
                let in_shard = cached_local_ids(&environment, NEW, &opened.catalog, view).await;
                (uncached, in_shard)
            }
        }
    });
    let (uncached, in_shard) = reboot.join(&mut sim);
    assert_eq!(uncached, [], "the reboot finds every other view cached");
    assert_eq!(
        in_shard,
        BTreeSet::from([view]),
        "the reboot leaves the dropped view's entry in the shard"
    );

    signals.stop_leader.set(true);
    leader.join(&mut sim);
}
