// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Tests that a 0dt upgrade survives a crash of the new leader, at any point of its boot.
//!
//! Every test runs the same upgrade. The old leader boots and stops. A first deployment boots
//! read-only and is abandoned. A second one boots read-only and is promoted, which is when it
//! crashes, and then boots again. The tests differ in how builtin collections migrate and in where
//! the crashes happen. A crash point is a number of writes to consensus, because those are what
//! moves the durable state from one step to the next.

#![allow(clippy::unwrap_used)]

use mz_build_info::BuildInfo;
use mz_catalog::builtin::BUILTIN_LOOKUP;
use mz_catalog::durable::objects::Snapshot;
use mz_persist_client::{Diagnostics, PersistClient, ShardId};
use mz_repr::Timestamp;
use mz_sql::catalog::NameReference;
use mz_storage_types::StorageDiff;
use mz_storage_types::sources::SourceData;
use rand::rngs::SmallRng;
use rand::{RngExt, SeedableRng};

use super::sim::*;
use super::*;

const SHA: &str = "0000000000000000000000000000000000000000";

// NOTE: see the versions in `sim_tests` for what constrains these.
const OLD: Deployment = Deployment {
    build_info: &BuildInfo {
        version: "26.997.0",
        sha: SHA,
    },
    generation: 0,
    force_migration: None,
};
const ABANDONED: Deployment = Deployment {
    build_info: &BuildInfo {
        version: "26.998.0",
        sha: SHA,
    },
    generation: 1,
    force_migration: None,
};
const NEW: Deployment = Deployment {
    build_info: &BuildInfo {
        version: "26.999.0",
        sha: SHA,
    },
    generation: 2,
    force_migration: None,
};

const USER_ITEMS: &[(&str, &str)] = &[
    ("t", "CREATE TABLE materialize.public.t (a pg_catalog.int4)"),
    ("v", "CREATE VIEW materialize.public.v AS SELECT 1 AS a"),
];

/// The host that runs the promoted deployment.
const LEADER: &str = "leader";

type Shards = BTreeMap<GlobalId, ShardId>;

/// What the old leader leaves behind.
struct OldState {
    catalog: Snapshot,
    shards: Shards,
    catalog_shard: String,
    migration_shard: String,
}

/// What a read-only deployment sees.
struct ReadOnlyBoot {
    shards: Shards,
    /// The builtin collections that it got new shards for.
    migrated: BTreeSet<GlobalId>,
}

/// Whether the tests give `builtin` an outdated fingerprint, for the upgrade to correct. Forced
/// migrations with either mechanism include every materialized view.
fn is_outdated(builtin: &Builtin<NameReference>) -> bool {
    matches!(builtin, Builtin::MaterializedView(_))
}

fn boot_old_leader(sim: &mut turmoil::Sim<'static>, environment: &Environment) -> OldState {
    let environment = environment.clone();
    let old = Process::spawn(sim, "old", move || {
        let environment = environment.clone();
        async move {
            let process = environment.boot(OLD, Mode::Leader, USER_ITEMS).await;
            let mut storage = process.catalog.storage().await;

            // All versions here have the same builtins. Outdated fingerprints make the upgrade
            // see changed ones.
            let mut txn = storage.transaction().await.unwrap();
            let outdated = txn
                .get_system_object_mappings()
                .filter(|m| is_outdated(BUILTIN_LOOKUP[&m.description].1))
                .map(|m| SystemObjectMapping {
                    description: m.description,
                    unique_identifier: SystemObjectUniqueIdentifier {
                        fingerprint: "outdated".into(),
                        ..m.unique_identifier
                    },
                })
                .collect();
            txn.set_system_object_mappings(outdated).unwrap();
            let shards = txn.get_collection_metadata();
            let migration_shard = txn.get_builtin_migration_shard().unwrap().to_string();
            // This process stops here, so it need not apply the change in memory.
            let _ = txn.get_and_commit_op_updates();
            let commit_ts = txn.upper();
            txn.commit(commit_ts).await.unwrap();

            OldState {
                catalog: storage.snapshot().await.unwrap(),
                shards,
                catalog_shard: storage.shard_id().to_string(),
                migration_shard,
            }
        }
    });
    let state = old.join(sim);
    sim.crash("old");
    state
}

/// Reads the durable catalog from a new process of `deployment`.
fn observe_catalog(
    sim: &mut turmoil::Sim<'static>,
    environment: &Environment,
    name: &str,
    deployment: Deployment,
) -> Snapshot {
    let environment = environment.clone();
    let observer = Process::spawn(sim, name, move || {
        let environment = environment.clone();
        async move { environment.catalog_snapshot(deployment).await }
    });
    observer.join(sim)
}

/// Boots `deployment` read-only, and checks that this leaves the durable catalog alone.
fn boot_read_only(
    sim: &mut turmoil::Sim<'static>,
    environment: &Environment,
    name: &str,
    deployment: Deployment,
    old: &OldState,
) -> ReadOnlyBoot {
    let process = Process::spawn(sim, name, {
        let environment = environment.clone();
        move || {
            let environment = environment.clone();
            async move {
                let process = environment.boot(deployment, Mode::ReadOnly, &[]).await;
                let mut storage = process.catalog.storage().await;
                let txn = storage.transaction().await.unwrap();
                let migrated = txn
                    .get_system_object_mappings()
                    .map(|m| m.unique_identifier)
                    .filter(|ids| process.migrated.contains(&ids.catalog_id))
                    .map(|ids| ids.global_id)
                    .collect();
                ReadOnlyBoot {
                    shards: txn.get_collection_metadata(),
                    migrated,
                }
            }
        }
    });
    let result = process.join(sim);
    sim.crash(name);

    let durable = observe_catalog(sim, environment, &format!("{name}-observer"), OLD);
    assert!(
        durable == old.catalog,
        "{name} changed the durable catalog while read-only"
    );
    result
}

/// Upgrades from [`OLD`] to [`NEW`], migrating builtin collections with `mechanism`. `crash` gets
/// to crash [`LEADER`] during its boot, after which the upgrade has to complete.
fn test_upgrade(
    sim: &mut turmoil::Sim<'static>,
    mechanism: &'static str,
    crash: impl FnOnce(&mut turmoil::Sim<'static>, &Environment, &OldState),
) {
    let [abandoned, new] = [ABANDONED, NEW].map(|deployment| Deployment {
        force_migration: Some(mechanism),
        ..deployment
    });
    let environment = Environment::new(sim);

    let old = boot_old_leader(sim, &environment);
    let abandoned_boot = boot_read_only(sim, &environment, "abandoned", abandoned, &old);
    let read_only_boot = boot_read_only(sim, &environment, "read-only", new, &old);

    // The shards that the upgrade makes obsolete: those of the old leader, and those that only the
    // abandoned deployment used.
    let migrated = &read_only_boot.migrated;
    assert_eq!(migrated.is_empty(), mechanism != "replacement");
    assert_eq!(migrated, &abandoned_boot.migrated);
    let obsolete: BTreeSet<_> = [&old.shards, &abandoned_boot.shards]
        .into_iter()
        .flat_map(|shards| migrated.iter().map(|id| shards[id]))
        .collect();
    assert_eq!(obsolete.len(), 2 * migrated.len());

    let leader = Process::spawn(sim, LEADER, {
        let (environment, obsolete) = (environment.clone(), obsolete.clone());
        move || {
            let (environment, obsolete) = (environment.clone(), obsolete.clone());
            async move {
                let process = environment.boot(new, Mode::Leader, &[]).await;
                let persist_client = environment.persist_client(new.build_info).await;
                let mut storage = process.catalog.storage().await;
                let catalog = storage.snapshot().await.unwrap();
                let txn = storage.transaction().await.unwrap();

                let unfinalized = txn.get_unfinalized_shards();
                for shard in obsolete {
                    while !is_finalized(&persist_client, shard).await {
                        assert!(unfinalized.contains(&shard), "{shard} has leaked");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
                check_builtins(&persist_client, &txn, mechanism).await;
                (catalog, txn.get_collection_metadata())
            }
        }
    });
    crash(sim, &environment, &old);
    let (catalog, shards) = leader.join(sim);

    assert_eq!(
        shards, read_only_boot.shards,
        "the leader uses the shards that it used while read-only"
    );
    assert_eq!(catalog.items, old.catalog.items, "user items are intact");
}

/// Checks that the builtin collections have fully migrated, and that every shard in use is alive
/// and stays so.
async fn check_builtins(persist_client: &PersistClient, txn: &Transaction<'_>, mechanism: &str) {
    let shards = txn.get_collection_metadata();
    let unfinalized = txn.get_unfinalized_shards();
    for (id, shard) in &shards {
        assert!(!unfinalized.contains(shard), "{id} is to be finalized");
        assert!(
            !is_finalized(persist_client, *shard).await,
            "{id} is finalized"
        );
    }

    for mapping in txn.get_system_object_mappings() {
        let builtin = BUILTIN_LOOKUP[&mapping.description].1;
        if !is_outdated(builtin) {
            continue;
        }
        let id = mapping.unique_identifier.global_id;
        assert_eq!(
            mapping.unique_identifier.fingerprint,
            builtin.fingerprint(),
            "{id} has a current fingerprint"
        );
        if mechanism == "evolution" {
            let schema = persist_client
                .latest_schema::<SourceData, (), Timestamp, StorageDiff>(
                    shards[&id],
                    Diagnostics::for_tests(),
                )
                .await
                .unwrap();
            assert!(schema.is_some(), "{id} has a registered schema");
        }
    }
}

async fn is_finalized(persist_client: &PersistClient, shard: ShardId) -> bool {
    persist_client
        .is_finalized::<SourceData, (), Timestamp, StorageDiff>(shard, Diagnostics::for_tests())
        .await
        .unwrap()
}

/// Crashes the leader once, after a random number of writes, and restarts it.
fn test_upgrade_with_random_crash(mechanism: &'static str, boot_writes: usize) {
    configure_tracing_for_turmoil();
    let mut rng = SmallRng::seed_from_u64(seed());
    let mut sim = turmoil::Builder::new()
        .enable_random_order()
        .rng_seed(rng.random())
        .build();

    test_upgrade(&mut sim, mechanism, |sim, environment, _| {
        // Most writes finalize shards, after the boot. Prefer the boot.
        let writes = match rng.random_bool(0.8) {
            true => rng.random_range(1..=boot_writes),
            false => rng.random_range(boot_writes..=20 * boot_writes),
        };
        info!("crashing the leader after {writes} writes");
        let target = environment.consensus.commits().len() + writes;
        while environment.consensus.commits().len() < target && sim.is_host_running(LEADER) {
            sim.step().unwrap();
        }
        sim.bounce(LEADER);
    });
}

#[test] // allow(test-attribute)
#[cfg_attr(miri, ignore)] // too slow
fn upgrade_with_replacement_survives_a_random_crash() {
    test_upgrade_with_random_crash("replacement", 40);
}

#[test] // allow(test-attribute)
#[cfg_attr(miri, ignore)] // too slow
fn upgrade_with_evolution_survives_a_random_crash() {
    test_upgrade_with_random_crash("evolution", 120);
}

/// The cleanup of the migration shard must follow the boot commit, which queues the shards in it
/// for finalization. If a crash separated them in the other order, the shards would leak.
#[test] // allow(test-attribute)
#[cfg_attr(miri, ignore)] // too slow
fn upgrade_survives_crashes_on_both_sides_of_the_boot_commit() {
    configure_tracing_for_turmoil();
    let mut sim = turmoil::Builder::new().rng_seed(seed()).build();

    test_upgrade(&mut sim, "replacement", |sim, environment, old| {
        let consensus = &environment.consensus;
        let has_written_since = |start: usize, shard: &String| {
            let commits = consensus.commits();
            commits[start..].contains(shard)
        };

        // Let the leader do all it does before the boot commit, but not commit.
        let start = consensus.commits().len();
        step_until(sim, || has_written_since(start, &old.migration_shard));
        consensus.block(Some(old.catalog_shard.clone()));
        let stalled = sim.elapsed() + Duration::from_secs(5);
        while sim.elapsed() < stalled {
            sim.step().unwrap();
        }
        sim.crash(LEADER);
        consensus.block(None);
        let catalog = observe_catalog(sim, environment, "observer-before", NEW);
        assert_eq!(migration_version(&catalog), Some(OLD.build_info.version));
        sim.bounce(LEADER);

        // Crash as soon as the boot commit is durable, before the leader learns of it.
        let start = consensus.commits().len();
        step_until(sim, || has_written_since(start, &old.migration_shard));
        let start = consensus.commits().len();
        step_until(sim, || has_written_since(start, &old.catalog_shard));
        sim.crash(LEADER);
        let catalog = observe_catalog(sim, environment, "observer-after", NEW);
        assert_eq!(migration_version(&catalog), Some(NEW.build_info.version));
        sim.bounce(LEADER);
    });
}
