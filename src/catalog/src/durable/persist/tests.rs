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
use mz_repr::{Diff, Timestamp};
use mz_storage_types::sources::SourceData;
use uuid::Uuid;

use crate::durable::debug::{AuditLogCollection, CollectionType};
use crate::durable::metrics::Metrics;
use crate::durable::objects::serialization::proto;
use crate::durable::objects::state_update::{StateUpdateKind, StateUpdateKindJson};
use crate::durable::persist::{
    CATALOG_SEED, UnopenedPersistCatalogState, audit_log_only_part_len,
    fetch_catalog_shard_version, shard_id, verify_skipped_parts,
};
use crate::durable::{
    AuditLogParts, DurableCatalogError, Snapshot, StateUpdate, TestCatalogStateBuilder,
    persist_desc, test_bootstrap_args,
};

#[mz_ore::test]
fn test_decoded_state_refresh_and_decode_recovery() {
    use std::sync::Arc;

    use mz_ore::metrics::MetricsRegistry;
    use mz_persist_types::ShardId;
    use mz_repr::Diff;

    use super::{
        ApplyUpdate, CatalogStateInner, FenceableToken, Metrics, StateUpdate, StateUpdateKind,
    };
    use crate::durable::objects::Snapshot;
    use crate::durable::objects::serialization::proto;
    use crate::durable::transaction::DecodedCatalogState;

    let setting = |value: &str| {
        StateUpdateKind::Setting(
            proto::SettingKey {
                name: "refresh_test".into(),
            },
            proto::SettingValue {
                value: value.into(),
            },
        )
    };
    let wal = |value: &str| {
        StateUpdateKind::TxnWalShard(
            (),
            proto::TxnWalShardValue {
                shard: value.into(),
            },
        )
    };
    let metrics = Arc::new(Metrics::new(&MetricsRegistry::new()));
    let mut fence = FenceableToken::new(None);
    let mut state = CatalogStateInner::new();
    let original = setting("original");
    let trace = vec![(original.clone(), 1.into(), Diff::ONE)];
    let base = state
        .refresh_decoded_state(&trace)
        .expect("initialize cache");
    drop(base);
    let mut apply = |state: &mut CatalogStateInner, kind, diff| {
        state
            .apply_update(
                StateUpdate {
                    kind,
                    ts: 2.into(),
                    diff,
                },
                &mut fence,
                &metrics,
            )
            .expect("apply unfenced update");
    };

    let mut previous = original.clone();
    for i in 0..100 {
        let next = setting(&i.to_string());
        apply(&mut state, previous, Diff::MINUS_ONE);
        apply(&mut state, next.clone(), Diff::ONE);
        assert_eq!(state.pending_decoded_updates.len(), 2);
        previous = next;
    }
    apply(&mut state, previous, Diff::MINUS_ONE);
    apply(&mut state, original.clone(), Diff::ONE);
    assert!(state.pending_decoded_updates.is_empty());
    let valid_wal = wal(&ShardId::new().to_string());
    apply(&mut state, valid_wal.clone(), Diff::ONE);
    apply(&mut state, valid_wal.clone(), Diff::MINUS_ONE);
    assert!(state.pending_decoded_updates.is_empty());

    let replacement = setting("replacement");
    apply(&mut state, original, Diff::MINUS_ONE);
    apply(&mut state, replacement.clone(), Diff::ONE);
    let malformed = wal("invalid-shard-id");
    apply(&mut state, malformed.clone(), Diff::ONE);
    let corrupt = vec![
        (replacement.clone(), 2.into(), Diff::ONE),
        (malformed.clone(), 2.into(), Diff::ONE),
    ];
    assert!(state.refresh_decoded_state(&corrupt).is_err());
    assert!(state.decoded_state.is_none());
    assert!(state.pending_decoded_updates.is_empty());
    assert!(state.refresh_decoded_state(&corrupt).is_err());

    apply(&mut state, malformed, Diff::MINUS_ONE);
    apply(&mut state, valid_wal.clone(), Diff::ONE);
    let repaired = vec![
        (replacement, 3.into(), Diff::ONE),
        (valid_wal.clone(), 3.into(), Diff::ONE),
    ];
    let mut expected = Snapshot::empty();
    expected.settings.insert(
        proto::SettingKey {
            name: "refresh_test".into(),
        },
        proto::SettingValue {
            value: "replacement".into(),
        },
    );
    let StateUpdateKind::TxnWalShard((), value) = valid_wal else {
        unreachable!()
    };
    expected.txn_wal_shard.insert((), value);
    assert_eq!(
        state
            .refresh_decoded_state(&repaired)
            .expect("rebuild repaired cache"),
        DecodedCatalogState::try_from(expected).expect("decode expected snapshot")
    );
}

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

#[derive(Clone, Copy, Debug)]
enum OpenMode {
    ReadOnly,
    Savepoint,
    Writable,
}

/// Opens the catalog and returns its contents and the audit log count it reports.
async fn read_catalog(
    builder: &TestCatalogStateBuilder,
    skip_audit_log_parts: bool,
    mode: OpenMode,
) -> (Snapshot, i64) {
    let metrics = Arc::new(Metrics::new(&MetricsRegistry::new()));
    let openable = builder
        .clone()
        .with_metrics(Arc::clone(&metrics))
        .with_skip_audit_log_parts(skip_audit_log_parts)
        .unwrap_build()
        .await;
    let bootstrap_args = test_bootstrap_args();
    let mut catalog = match mode {
        OpenMode::ReadOnly => openable.open_read_only(&bootstrap_args).await,
        OpenMode::Savepoint => {
            openable
                .open_savepoint(SYSTEM_TIME().into(), &bootstrap_args)
                .await
        }
        OpenMode::Writable => openable.open(SYSTEM_TIME().into(), &bootstrap_args).await,
    }
    .expect("open");
    let snapshot = catalog.snapshot().await.expect("snapshot");
    catalog.expire().await;
    let audit_log_count = metrics
        .collection_entries
        .with_label_values(&[&CollectionType::AuditLog.to_string()])
        .get();
    (snapshot, audit_log_count)
}

/// Returns the number of audit log updates in the parts that catalog init skips.
async fn skipped_audit_log_updates(builder: &TestCatalogStateBuilder) -> Diff {
    let state = UnopenedPersistCatalogState::new(
        builder.persist_client.clone(),
        builder.organization_id,
        builder.version.clone(),
        builder.deploy_generation,
        Arc::clone(&builder.metrics),
        AuditLogParts::SkipAndVerify,
    )
    .await
    .expect("init");
    let skipped = state.update_applier.skipped_audit_log_updates;
    Box::new(state).expire().await;
    skipped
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
    // Inline writes carry no stats, so catalog init would always fetch them.
    dyncfgs.add_dynamic(
        "persist_inline_writes_single_max_bytes",
        mz_dyncfg::ConfigVal::Usize(0),
    );
    dyncfgs.apply(persist_client.dyncfgs());
    let builder = TestCatalogStateBuilder::new(persist_client).with_default_deploy_generation();
    write_audit_log(&builder, 1_000).await;
    assert!(skipped_audit_log_updates(&builder).await > Diff::ZERO);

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

    for mode in [OpenMode::ReadOnly, OpenMode::Savepoint, OpenMode::Writable] {
        // A writable open writes to the catalog, so the open without the skip comes second.
        let skipped = read_catalog(&builder, true, mode).await;
        assert_eq!(
            skipped,
            read_catalog(&builder, false, mode).await,
            "{mode:?}"
        );
    }

    // A `catalog-debug delete` retracts audit log events whose insertions are in skipped parts.
    // The first delete also writes fence updates, so only the second retraction can be skipped.
    let deleted = 2;
    let mut debug = builder.clone().unwrap_build().await;
    let audit_log = debug.trace_consolidated().await.expect("trace").audit_log;
    let mut debug = debug.open_debug().await.expect("open debug");
    for ((key, ()), _, _) in audit_log.values.into_iter().skip(500).take(deleted) {
        debug
            .delete::<AuditLogCollection>(key)
            .await
            .expect("delete");
    }
    assert!(skipped_audit_log_updates(&builder).await > Diff::ZERO);
    let (catalog, audit_log_count) = read_catalog(&builder, false, OpenMode::ReadOnly).await;
    let (skipped_catalog, skipped_audit_log_count) =
        read_catalog(&builder, true, OpenMode::ReadOnly).await;
    assert_eq!(skipped_catalog, catalog);
    // Part stats hold no diffs, so a skipped part counts each retraction as an entry, until
    // compaction consolidates it with its insertion.
    let max_overcount = 2 * i64::try_from(deleted).expect("small");
    assert!(
        (audit_log_count..=audit_log_count + max_overcount).contains(&skipped_audit_log_count),
        "{skipped_audit_log_count} audit log entries with the skip, {audit_log_count} without"
    );
}

#[mz_ore::test]
fn test_verify_skipped_parts() {
    let update = |kind| StateUpdate {
        kind,
        ts: Timestamp::MIN,
        diff: Diff::ONE,
    };
    let fetched = [(setting_kind(), Timestamp::MIN, Diff::ONE)];
    verify_skipped_parts(
        &fetched,
        [update(setting_kind()), update(audit_log_kind(1))],
    )
    .expect("only audit log updates were skipped");
    let err =
        verify_skipped_parts(&[], [update(setting_kind())]).expect_err("a setting was skipped");
    assert!(err.to_string().contains(r#"missing [("Setting""#), "{err}");
    let err = verify_skipped_parts(&fetched, []).expect_err("a setting was added");
    assert!(
        err.to_string().contains(r#"unexpected [("Setting""#),
        "{err}"
    );
}

fn part_stats(rows: &[SourceData]) -> PartStats {
    let desc = persist_desc();
    let mut builder = PartBuilder::new(&desc, &UnitSchema::default());
    for row in rows {
        builder.push(row, &(), Timestamp::MIN, 1i64);
    }
    PartStats::new::<SourceData, _>(&builder.finish(), &desc).expect("valid part")
}

fn audit_log_kind(id: u64) -> StateUpdateKindJson {
    StateUpdateKindJson::from(StateUpdateKind::AuditLog(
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
    ))
}

fn setting_kind() -> StateUpdateKindJson {
    StateUpdateKindJson::from(StateUpdateKind::Setting(
        proto::SettingKey {
            name: "name".into(),
        },
        proto::SettingValue {
            value: "value".into(),
        },
    ))
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn test_audit_log_only_part_len() {
    let audit_log = |id| -> SourceData { audit_log_kind(id).into() };
    let setting: SourceData = setting_kind().into();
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
    // A row without a `kind`, and a row whose `kind` sorts before the audit log's.
    let raw =
        |json: serde_json::Value| -> SourceData { StateUpdateKindJson::from_serde(json).into() };
    let no_kind = raw(serde_json::json!({"key": 1}));
    assert_eq!(
        audit_log_only_part_len(&part_stats(&[audit_log(1), no_kind])),
        None
    );
    let lower_kind = raw(serde_json::json!({"kind": "AAA"}));
    assert_eq!(
        audit_log_only_part_len(&part_stats(&[audit_log(1), lower_kind])),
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
