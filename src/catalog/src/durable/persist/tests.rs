// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use mz_audit_log::{EventDetails, EventType, EventV1, ObjectType, VersionedEvent};
use mz_expr::EvalError;
use mz_ore::metrics::MetricsRegistry;
use mz_ore::now::SYSTEM_TIME;
use mz_persist_client::cache::PersistClientCache;
use mz_persist_client::{PersistClient, PersistLocation};
use mz_persist_types::codec_impls::UnitSchema;
use mz_persist_types::part::PartBuilder;
use mz_persist_types::stats::{BytesStats, ColumnStatKinds, JsonStats, PartStats};
use mz_repr::Timestamp;
use mz_storage_types::sources::SourceData;
use uuid::Uuid;

use crate::durable::debug::{AuditLogCollection, CollectionType};
use crate::durable::metrics::Metrics;
use crate::durable::objects::serialization::proto;
use crate::durable::objects::state_update::{StateUpdateKind, StateUpdateKindJson};
use crate::durable::persist::{
    CATALOG_SEED, audit_log_only_part_len, fetch_catalog_shard_version, shard_id,
};
use crate::durable::{
    DurableCatalogError, Snapshot, TestCatalogStateBuilder, persist_desc, test_bootstrap_args,
};

/// Test that the catalog forces users to upgrade one major version at a time.
#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] //  unsupported operation: can't call foreign function `TLS_client_method` on OS `linux`
async fn test_version_step() {
    let first_version = semver::Version::parse("0.147.0").expect("failed to parse version");
    let second_version = semver::Version::parse("26.0.0").expect("failed to parse version");
    let second_dev_version =
        semver::Version::parse("26.0.0-dev.0").expect("failed to parse version");
    let third_version = semver::Version::parse("27.1.0").expect("failed to parse version");
    let organization_id = Uuid::new_v4();
    let deploy_generation = 0;
    let mut persist_cache = PersistClientCache::new_no_metrics();
    let catalog_shard_id = shard_id(organization_id, CATALOG_SEED);

    persist_cache.cfg.build_version = first_version.clone();
    let persist_client = persist_cache
        .open(PersistLocation::new_in_mem())
        .await
        .expect("in-mem location is valid");

    assert_eq!(
        None,
        fetch_catalog_shard_version(&persist_client, catalog_shard_id).await
    );

    let persist_openable_state = TestCatalogStateBuilder::new(persist_client.clone())
        .with_organization_id(organization_id)
        .with_deploy_generation(deploy_generation)
        .with_version(first_version.clone())
        .expect_build("failed to create persist catalog")
        .await;
    let mut persist_state = persist_openable_state
        .open(SYSTEM_TIME().into(), &test_bootstrap_args())
        .await
        .expect("failed to open persist catalog");
    persist_state.mark_bootstrap_complete().await;

    assert_eq!(
        Some(first_version.clone()),
        fetch_catalog_shard_version(&persist_client, catalog_shard_id).await,
        "writable open + bootstrap should set the catalog shard version"
    );

    persist_cache.cfg.build_version = third_version.clone();
    let persist_client = persist_cache
        .open(PersistLocation::new_in_mem())
        .await
        .expect("in-mem location is valid");
    let err = TestCatalogStateBuilder::new(persist_client.clone())
        .with_organization_id(organization_id)
        .with_deploy_generation(deploy_generation)
        .with_version(third_version.clone())
        .build()
        .await
        .expect_err("skipping versions should error");
    assert!(
        matches!(
            &err,
            DurableCatalogError::IncompatiblePersistVersion {
                found_version,
                catalog_version
            }
            if found_version == &first_version && catalog_version == &third_version
        ),
        "Unexpected error: {err:?}"
    );

    persist_cache.cfg.build_version = second_dev_version.clone();
    let persist_client = persist_cache
        .open(PersistLocation::new_in_mem())
        .await
        .expect("in-mem location is valid");
    TestCatalogStateBuilder::new(persist_client.clone())
        .with_organization_id(organization_id)
        .with_deploy_generation(deploy_generation)
        .with_version(second_dev_version.clone())
        .expect_build("failed to create persist catalog")
        .await;

    persist_cache.cfg.build_version = second_version.clone();
    let persist_client = persist_cache
        .open(PersistLocation::new_in_mem())
        .await
        .expect("in-mem location is valid");
    let state_builder = TestCatalogStateBuilder::new(persist_client.clone())
        .with_organization_id(organization_id)
        .with_deploy_generation(deploy_generation)
        .with_version(second_version.clone());
    let persist_openable_state = state_builder
        .clone()
        .expect_build("failed to create persist catalog")
        .await;
    let _persist_state = persist_openable_state
        .open_savepoint(SYSTEM_TIME().into(), &test_bootstrap_args())
        .await
        .expect("failed to open savepoint persist catalog");

    assert_eq!(
        Some(first_version.clone()),
        fetch_catalog_shard_version(&persist_client, catalog_shard_id).await,
        "opening a savepoint catalog should not increment the catalog shard version"
    );

    let persist_openable_state = state_builder
        .clone()
        .expect_build("failed to create persist catalog")
        .await;
    let _persist_state = persist_openable_state
        .open_read_only(&test_bootstrap_args())
        .await
        .expect("failed to open readonly persist catalog");

    assert_eq!(
        Some(first_version),
        fetch_catalog_shard_version(&persist_client, catalog_shard_id).await,
        "opening a readonly catalog should not increment the catalog shard version"
    );

    let persist_openable_state = state_builder
        .expect_build("failed to create persist catalog")
        .await;
    let mut persist_state = persist_openable_state
        .open(SYSTEM_TIME().into(), &test_bootstrap_args())
        .await
        .expect("failed to open persist catalog");
    persist_state.mark_bootstrap_complete().await;

    assert_eq!(
        Some(second_version),
        fetch_catalog_shard_version(&persist_client, catalog_shard_id).await,
        "writable open + bootstrap should increment the catalog shard version"
    );
}

/// Commits one transaction that writes `events` audit log events, and a setting with each.
async fn write_audit_log(builder: &TestCatalogStateBuilder, events: u64) {
    let mut state = builder
        .clone()
        .unwrap_build()
        .await
        .open(SYSTEM_TIME().into(), &test_bootstrap_args())
        .await
        .expect("open");
    let _ = state.sync_to_current_updates().await.expect("sync");
    let mut txn = state.transaction().await.expect("txn");
    for i in 0..events {
        txn.set_setting(format!("setting_{i}"), Some("value".into()))
            .expect("set setting");
        let id = txn.allocate_audit_log_id().expect("allocate id");
        txn.insert_audit_log_events([VersionedEvent::V1(EventV1 {
            id,
            event_type: EventType::Alter,
            object_type: ObjectType::System,
            details: EventDetails::ResetAllV1,
            user: None,
            occurred_at: i,
        })]);
    }
    let _ = txn.get_and_commit_op_updates();
    let commit_ts = txn.upper();
    txn.commit(commit_ts).await.expect("commit");
    state.expire().await;
}

/// Opens the catalog read-only and returns its contents and the audit log count it reports.
async fn read_catalog(
    builder: &TestCatalogStateBuilder,
    skip_audit_log_parts: bool,
) -> (Snapshot, i64) {
    let metrics = Arc::new(Metrics::new(&MetricsRegistry::new()));
    let mut catalog = builder
        .clone()
        .with_metrics(Arc::clone(&metrics))
        .with_skip_audit_log_parts(skip_audit_log_parts)
        .unwrap_build()
        .await
        .open_read_only(&test_bootstrap_args())
        .await
        .expect("open");
    let snapshot = catalog.snapshot().await.expect("snapshot");
    catalog.expire().await;
    let audit_log_count = metrics
        .collection_entries
        .with_label_values(&[&CollectionType::AuditLog.to_string()])
        .get();
    (snapshot, audit_log_count)
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] //  unsupported operation: can't call foreign function `TLS_client_method` on OS `linux`
async fn test_catalog_init_skips_audit_log_parts() {
    let persist_client = PersistClient::new_for_tests().await;
    let mut dyncfgs = mz_dyncfg::ConfigUpdates::default();
    dyncfgs.add_dynamic(
        "persist_blob_target_size",
        mz_dyncfg::ConfigVal::Usize(16 * 1024),
    );
    dyncfgs.apply(persist_client.dyncfgs());
    let builder = TestCatalogStateBuilder::new(persist_client).with_default_deploy_generation();
    write_audit_log(&builder, 1_000).await;

    let mut skipping = builder
        .clone()
        .with_skip_audit_log_parts(true)
        .unwrap_build()
        .await;
    let err = skipping
        .trace_consolidated()
        .await
        .expect_err("catalog init skipped no part");
    assert!(err.to_string().contains("only audit log entries"), "{err}");
    skipping.expire().await;
    let (catalog, audit_log_count) = read_catalog(&builder, false).await;
    assert_eq!(
        read_catalog(&builder, true).await,
        (catalog, audit_log_count)
    );

    // A `catalog-debug delete` retracts audit log events whose insertions are in skipped parts.
    let mut debug = builder.clone().unwrap_build().await;
    let audit_log = debug.trace_consolidated().await.expect("trace").audit_log;
    let mut debug = debug.open_debug().await.expect("open debug");
    for ((key, ()), _, _) in audit_log.values.into_iter().skip(500).take(2) {
        debug
            .delete::<AuditLogCollection>(key)
            .await
            .expect("delete");
    }
    let (catalog, _) = read_catalog(&builder, false).await;
    assert_eq!(read_catalog(&builder, true).await.0, catalog);
}

fn part_stats(rows: &[SourceData]) -> PartStats {
    let desc = persist_desc();
    let mut builder = PartBuilder::new(&desc, &UnitSchema::default());
    for row in rows {
        builder.push(row, &(), Timestamp::MIN, 1i64);
    }
    PartStats::new::<SourceData, _>(&builder.finish(), &desc).expect("valid part")
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn test_audit_log_only_part_len() {
    let audit_log = |id| -> SourceData {
        let kind = StateUpdateKind::AuditLog(
            proto::AuditLogKey {
                event: proto::AuditLogEvent::V1(proto::AuditLogEventV1 {
                    id,
                    event_type: proto::audit_log_event_v1::EventType::Create,
                    object_type: proto::audit_log_event_v1::ObjectType::Cluster,
                    user: None,
                    occurred_at: proto::EpochMillis { millis: id },
                    details: proto::audit_log_event_v1::Details::ResetAllV1(proto::Empty {}),
                }),
            },
            (),
        );
        StateUpdateKindJson::from(kind).into()
    };
    let setting: SourceData = StateUpdateKindJson::from(StateUpdateKind::Setting(
        proto::SettingKey {
            name: "name".into(),
        },
        proto::SettingValue {
            value: "value".into(),
        },
    ))
    .into();
    let error = SourceData(Err(EvalError::DivisionByZero.into()));

    assert_eq!(
        audit_log_only_part_len(&part_stats(&[audit_log(1), audit_log(2)])),
        Some(2)
    );
    assert_eq!(
        audit_log_only_part_len(&part_stats(&[audit_log(1), setting.clone()])),
        None
    );
    assert_eq!(audit_log_only_part_len(&part_stats(&[setting])), None);
    assert_eq!(
        audit_log_only_part_len(&part_stats(&[audit_log(1), error])),
        None
    );

    let mut trimmed = part_stats(&[audit_log(1), audit_log(2)]);
    let ColumnStatKinds::Struct(ok) = &mut trimmed.key.cols.get_mut("ok").expect("ok").values
    else {
        panic!("ok is a struct");
    };
    let ColumnStatKinds::Bytes(BytesStats::Json(JsonStats::Maps(fields))) =
        &mut ok.cols.get_mut("data").expect("data").values
    else {
        panic!("data is a JSON map");
    };
    fields.remove("kind").expect("kind");
    assert_eq!(audit_log_only_part_len(&trimmed), None);
}

mod bench {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use mz_audit_log::{
        EventDetails, EventType, EventV1, FullNameV1, IdFullNameV1, ObjectType, VersionedEvent,
    };
    use mz_ore::cast::CastFrom;
    use mz_ore::collections::{CollectionExt, HashSet};
    use mz_ore::metrics::MetricsRegistry;
    use mz_ore::now::SYSTEM_TIME;
    use mz_persist_client::cli::admin::{
        CATALOG_FORCE_COMPACTION_FUEL, dangerous_force_compaction_and_break_pushdown,
    };
    use mz_persist_client::critical::Opaque;
    use mz_persist_client::cache::PersistClientCache;
    use mz_persist_client::{Diagnostics, PersistClient, PersistLocation};
    use mz_persist_types::codec_impls::UnitSchema;
    use mz_repr::role_id::RoleId;
    use mz_repr::{CatalogItemId, Timestamp};
    use mz_storage_types::StorageDiff;
    use mz_storage_types::sources::SourceData;
    use timely::progress::Antichain;
    use uuid::Uuid;

    use crate::durable::metrics::Metrics;
    use crate::durable::persist::{
        CATALOG_CRITICAL_SINCE, CATALOG_SEED, UnopenedPersistCatalogState, as_of,
        audit_log_only_part_len, shard_id,
    };
    use crate::durable::{TestCatalogStateBuilder, persist_desc, test_bootstrap_args};

    /// Writes `ops` DDL operations to a new catalog, then compacts the catalog shard the way a
    /// writable catalog does at boot.
    ///
    /// Each operation creates a view, or drops one that an earlier transaction created, and writes
    /// the matching audit log event. About one in 50 created views is kept.
    async fn write_ddl_workload(
        persist_client: &PersistClient,
        organization_id: Uuid,
        ops: u64,
        ops_per_txn: u64,
        compact: bool,
        keep_every: u64,
        name_pad: usize,
    ) {
        let mut state = TestCatalogStateBuilder::new(persist_client.clone())
            .with_organization_id(organization_id)
            .with_default_deploy_generation()
            .unwrap_build()
            .await
            .open(SYSTEM_TIME().into(), &test_bootstrap_args())
            .await
            .expect("open");
        state.mark_bootstrap_complete().await;

        let mut to_drop: Vec<(CatalogItemId, String)> = Vec::new();
        let mut written = 0;
        while written < ops {
            let _ = state.sync_to_current_updates().await.expect("sync");
            let mut txn = state.transaction().await.expect("txn");
            let schema_id = txn
                .get_schemas()
                .find(|s| s.name == "public" && s.database_id.is_some())
                .expect("materialize.public exists")
                .id;
            // Views created in this transaction are dropped by a later one, so that the create and
            // the drop reach persist as separate updates.
            let mut created = Vec::new();
            let mut events = Vec::new();
            for op in written..std::cmp::min(written + ops_per_txn, ops) {
                let (event_type, id, name) = match to_drop.pop() {
                    Some((id, name)) if op % 2 == 1 => {
                        txn.remove_item(id).expect("item exists");
                        (EventType::Drop, id, name)
                    }
                    popped => {
                        to_drop.extend(popped);
                        let (id, global_id) =
                            txn.allocate_user_item_ids(1).expect("alloc").into_element();
                        let name = format!("model_{id}_{}", "x".repeat(name_pad));
                        let create_sql = format!(
                            "CREATE VIEW materialize.public.{name} AS \
                             SELECT a, b, count(*) FROM materialize.public.source_{op} GROUP BY a, b"
                        );
                        txn.insert_user_item(
                            id,
                            global_id,
                            schema_id,
                            &name,
                            create_sql,
                            RoleId::User(1),
                            Vec::new(),
                            &HashSet::new(),
                            BTreeMap::new(),
                            None,
                        )
                        .expect("insert item");
                        if op % keep_every != 0 {
                            created.push((id, name.clone()));
                        }
                        (EventType::Create, id, name)
                    }
                };
                events.push(VersionedEvent::V1(EventV1 {
                    id: txn.allocate_audit_log_id().expect("alloc"),
                    event_type,
                    object_type: ObjectType::View,
                    details: EventDetails::IdFullNameV1(IdFullNameV1 {
                        id: id.to_string(),
                        name: FullNameV1 {
                            database: "materialize".into(),
                            schema: "public".into(),
                            item: name,
                        },
                    }),
                    user: Some("user@example.com".into()),
                    occurred_at: op,
                }));
            }
            written += u64::cast_from(events.len());
            txn.insert_audit_log_events(events);
            to_drop.extend(created);
            let _ = txn.get_and_commit_op_updates();
            let commit_ts = txn.upper();
            txn.commit(commit_ts).await.expect("commit");
        }
        Box::new(state).expire().await;
        if !compact {
            return;
        }

        let shard_id = shard_id(organization_id, CATALOG_SEED);
        let mut write = persist_client
            .open_writer::<SourceData, (), Timestamp, StorageDiff>(
                shard_id,
                Arc::new(persist_desc()),
                Arc::new(UnitSchema::default()),
                Diagnostics::for_tests(),
            )
            .await
            .expect("writer");
        // Nothing in a test downgrades the storage controller's hold on the catalog shard. Downgrade
        // it, and the catalog's own hold, so that compaction consolidates dropped views.
        let upper = write.fetch_recent_upper().await.clone();
        let since = Antichain::from_elem(
            upper
                .into_option()
                .expect("open")
                .checked_sub(1)
                .expect("written"),
        );
        for reader_id in [
            CATALOG_CRITICAL_SINCE.clone(),
            PersistClient::CONTROLLER_CRITICAL_SINCE,
        ] {
            let mut handle = persist_client
                .open_critical_since::<SourceData, (), Timestamp, StorageDiff>(
                    shard_id,
                    reader_id,
                    Opaque::encode(&i64::MIN),
                    Diagnostics::for_tests(),
                )
                .await
                .expect("since handle");
            let opaque = handle.opaque().clone();
            handle
                .compare_and_downgrade_since(&opaque, (&opaque, &since))
                .await
                .expect("opaque unchanged");
        }
        let fuel = CATALOG_FORCE_COMPACTION_FUEL.handle(persist_client.dyncfgs());
        dangerous_force_compaction_and_break_pushdown(&write, || fuel.get(), || Duration::ZERO).await;
    }

    /// Returns parts, parts with stats, audit-log-only parts, and encoded bytes.
    async fn count_parts(persist_client: &PersistClient, organization_id: Uuid) -> [u64; 4] {
        let shard_id = shard_id(organization_id, CATALOG_SEED);
        let read = persist_client
            .open_leased_reader::<SourceData, (), Timestamp, StorageDiff>(
                shard_id,
                Arc::new(persist_desc()),
                Arc::new(UnitSchema::default()),
                Diagnostics::for_tests(),
                true,
            )
            .await
            .expect("reader");
        let upper = persist_client
            .open_writer::<SourceData, (), Timestamp, StorageDiff>(
                shard_id,
                Arc::new(persist_desc()),
                Arc::new(UnitSchema::default()),
                Diagnostics::for_tests(),
            )
            .await
            .expect("writer")
            .fetch_recent_upper()
            .await
            .clone();
        let as_of = as_of(&read, upper.into_option().expect("open"));
        let parts = read
            .snapshot_parts_stats(Antichain::from_elem(as_of))
            .await
            .expect("parts stats")
            .parts;
        let mut counts = [0u64; 4];
        for part in parts {
            counts[0] += 1;
            counts[3] += u64::cast_from(part.encoded_size_bytes);
            if let Some(stats) = part.stats {
                counts[1] += 1;
                if let Ok(stats) = stats.try_decode() {
                    if audit_log_only_part_len(&stats).is_some() {
                        counts[2] += 1;
                    }
                }
            }
        }
        counts
    }

    #[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
    #[ignore]
    async fn bench_catalog_init_audit_log() {
        fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
            std::env::var(name)
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(default)
        }
        let ops = env("MZ_AUDIT_BENCH_N", 200_000);
        let ops_per_txn = env("MZ_AUDIT_BENCH_OPS_PER_TXN", 100);
        let part_bytes = env("MZ_AUDIT_BENCH_PART_BYTES", 1usize << 20);
        let max_run_len = env("MZ_AUDIT_BENCH_MAX_RUN_LEN", usize::MAX);
        let compact = env("MZ_AUDIT_BENCH_COMPACT", true);
        let keep_every = env("MZ_AUDIT_BENCH_KEEP_EVERY", 100);
        let name_pad = env("MZ_AUDIT_BENCH_NAME_PAD", 0);

        let organization_id = Uuid::new_v4();
        let persist_client = match (
            std::env::var("MZ_AUDIT_BENCH_BLOB_URI"),
            std::env::var("MZ_AUDIT_BENCH_CONSENSUS_URI"),
        ) {
            (Ok(blob_uri), Ok(consensus_uri)) => PersistClientCache::new_no_metrics()
                .open(PersistLocation {
                    blob_uri: blob_uri.parse().expect("blob uri"),
                    consensus_uri: consensus_uri.parse().expect("consensus uri"),
                })
                .await
                .expect("persist location"),
            _ => PersistClient::new_for_tests().await,
        };
        let mut updates = mz_dyncfg::ConfigUpdates::default();
        updates.add_dynamic("persist_blob_target_size", mz_dyncfg::ConfigVal::Usize(part_bytes));
        updates.add_dynamic("persist_batch_max_run_len", mz_dyncfg::ConfigVal::Usize(max_run_len));
        updates.apply(persist_client.dyncfgs());
        let start = Instant::now();
        write_ddl_workload(
            &persist_client,
            organization_id,
            ops,
            ops_per_txn,
            compact,
            keep_every,
            name_pad,
        )
        .await;
        eprintln!("BENCH wrote {ops} operations in {:?}", start.elapsed());

        let [parts, with_stats, audit_only, bytes] =
            count_parts(&persist_client, organization_id).await;
        let mut results = Vec::new();
        for skip in [false, true, false, true] {
            let start = Instant::now();
            let unopened = UnopenedPersistCatalogState::new(
                persist_client.clone(),
                organization_id,
                semver::Version::new(0, 0, 0),
                Some(1),
                Arc::new(Metrics::new(&MetricsRegistry::new())),
                skip,
            )
            .await
            .expect("unopened");
            let elapsed = start.elapsed();
            let rows = unopened.snapshot.len();
            let skipped = unopened.update_applier.skipped_audit_log_updates;
            results.push((skip, elapsed, rows, skipped));
            Box::new(unopened).expire().await;
        }
        eprintln!(
            "BENCH ops={ops} part_bytes={part_bytes} max_run_len={max_run_len} compact={compact} \
             keep_every={keep_every} name_pad={name_pad} parts={parts} with_stats={with_stats} \
             audit_only={audit_only} bytes={bytes} bytes_per_row={} results={results:?}",
            bytes / u64::cast_from(results[0].2.max(1)),
        );
    }
}
