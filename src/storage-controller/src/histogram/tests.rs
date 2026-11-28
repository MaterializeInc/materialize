// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use super::*;
use mz_repr::GlobalId;
use mz_storage_client::lag_histogram::HistogramObservation;

fn policy() -> Policy {
    Policy {
        minute_retention_ms: DAY_MS,
        daily_retention_ms: 30 * DAY_MS,
        acceptance_ms: 10 * MINUTE_MS,
        subdivisions: 16,
        max_ms: 600_000,
    }
}

fn sample(second: u64, lag: Option<u64>) -> Row {
    HistogramObservation {
        object_id: GlobalId::User(1),
        observed_at: second * 1000,
        lag_ms: lag,
        labels: BTreeMap::new(),
    }
    .into_row()
}

fn plan(
    state: &BTreeMap<Row, i64>,
    proposals: &[Row],
    policy: &Policy,
    now: u64,
) -> Vec<(Row, i64)> {
    let mut snapshot = Snapshot::default();
    for (row, diff) in state {
        snapshot.observe(row.clone(), *diff, policy, now).unwrap();
    }
    snapshot.plan(proposals, policy, now)
}

fn apply(state: &mut BTreeMap<Row, i64>, updates: Vec<(Row, i64)>) {
    for (row, diff) in updates {
        *state.entry(row).or_default() += diff;
    }
    state.retain(|_, diff| *diff != 0);
    assert!(state.values().all(|diff| *diff > 0));
}

fn counts(state: &BTreeMap<Row, i64>) -> (i64, i64) {
    let mut counts = (0, 0);
    for (row, diff) in state {
        let d: Vec<_> = row.iter().collect();
        if matches!(d[0], Datum::String("minute" | "day")) {
            if millis(d[2]) - millis(d[1]) == MINUTE_MS {
                counts.0 += diff;
            } else {
                counts.1 += diff;
            }
        }
    }
    counts
}

#[mz_ore::test]
fn overlapping_collectors_recompute_only_missing_slots() {
    let policy = policy();
    let a: Vec<_> = (0..40).map(|s| sample(s, Some(100))).collect();
    let b: Vec<_> = (20..60).map(|s| sample(s, Some(5000))).collect();
    let mut state = BTreeMap::new();
    let updates = plan(&state, &a, &policy, MINUTE_MS);
    apply(&mut state, updates);
    // The rejected writer must compute this against the winner's state.
    let updates = plan(&state, &b, &policy, MINUTE_MS);
    apply(&mut state, updates);
    assert_eq!(counts(&state), (60, 60));
    let updates = plan(&state, &a, &policy, MINUTE_MS);
    assert!(
        updates.is_empty(),
        "retry after an uncertain commit is a no-op"
    );
    let within_slo: i64 = state
        .iter()
        .filter(|(row, _)| {
            let d: Vec<_> = row.iter().collect();
            matches!(d[0], Datum::String("minute" | "day"))
                && !d[5].is_null()
                && d[5].unwrap_uint64() <= 5000
        })
        .map(|(_, diff)| diff)
        .sum();
    assert_eq!(within_slo, 80, "first-committed values win in both tiers");
}

#[mz_ore::test]
fn cutoff_survives_receipt_gc_and_clock_or_config_regression() {
    let policy = policy();
    let proposals = vec![sample(0, None)];
    let mut state = BTreeMap::new();
    let updates = plan(&state, &proposals, &policy, MINUTE_MS);
    apply(&mut state, updates);
    let updates = plan(&state, &[], &policy, 11 * MINUTE_MS);
    apply(&mut state, updates);
    assert!(
        !state
            .keys()
            .any(|r| r.iter().next() == Some(Datum::String("receipt")))
    );
    let mut slower_policy = policy.clone();
    slower_policy.acceptance_ms = DAY_MS;
    let updates = plan(&state, &proposals, &slower_policy, 2 * MINUTE_MS);
    apply(&mut state, updates);
    assert_eq!(counts(&state), (1, 1));
}

#[mz_ore::test]
fn labels_and_bucket_config_are_not_observation_identity() {
    let mut policy = policy();
    let mut state = BTreeMap::new();
    let updates = plan(&state, &[sample(0, Some(1234))], &policy, MINUTE_MS);
    apply(&mut state, updates);
    policy.subdivisions = 1;
    let proposal = HistogramObservation {
        object_id: GlobalId::User(1),
        observed_at: 0,
        lag_ms: Some(5678),
        labels: BTreeMap::from([("workload_class", "changed".to_owned())]),
    }
    .into_row();
    assert!(plan(&state, &[proposal], &policy, MINUTE_MS).is_empty());
    assert_eq!(counts(&state), (1, 1));
}
#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn persist_races_replay_gc_and_restart() {
    use mz_ore::metrics::MetricsRegistry;
    use mz_persist::location::{Blob, Consensus};
    use mz_persist::mem::{MemBlob, MemBlobConfig, MemConsensus};
    use mz_persist_client::async_runtime::IsolatedRuntime;
    use mz_persist_client::cache::StateCache;
    use mz_persist_client::cfg::PersistConfig;
    use mz_persist_client::metrics::Metrics;
    use mz_persist_client::rpc::PubSubClientConnection;
    use mz_persist_client::{Diagnostics, PersistClient};
    use mz_persist_types::{ShardId, codec_impls::UnitSchema, stats::PartStatsMetrics};
    use mz_repr::Timestamp;
    use mz_storage_client::client::TimestamplessUpdateBuilder;
    use mz_storage_client::healthcheck::WALLCLOCK_GLOBAL_LAG_HISTOGRAM_RAW_DESC;
    use mz_storage_types::sources::SourceData;
    use std::sync::Arc;
    use timely::progress::Antichain;

    let cfg = PersistConfig::new_for_tests();
    let blob: Arc<dyn Blob> = Arc::new(MemBlob::open(MemBlobConfig::default()));
    let consensus: Arc<dyn Consensus> = Arc::new(MemConsensus::default());
    let metrics = Arc::new(Metrics::new(&cfg, &MetricsRegistry::new()));
    let stats = Arc::new(PartStatsMetrics::new(&MetricsRegistry::new()));
    let client = || {
        let sender = PubSubClientConnection::noop().sender;
        PersistClient::new(
            cfg.clone(),
            Arc::clone(&blob),
            Arc::clone(&consensus),
            Arc::clone(&metrics),
            Arc::new(IsolatedRuntime::new_for_tests()),
            Arc::new(StateCache::new(
                &cfg,
                Arc::clone(&metrics),
                Arc::clone(&sender),
            )),
            sender,
        )
        .unwrap()
    };
    let shard = ShardId::new();
    let open = |client: PersistClient| async move {
        let write = client
            .open_writer::<SourceData, (), Timestamp, i64>(
                shard,
                Arc::new(WALLCLOCK_GLOBAL_LAG_HISTOGRAM_RAW_DESC.clone()),
                Arc::new(UnitSchema),
                Diagnostics::for_tests(),
            )
            .await
            .unwrap();
        let read = client
            .open_leased_reader::<SourceData, (), Timestamp, i64>(
                shard,
                Arc::new(WALLCLOCK_GLOBAL_LAG_HISTOGRAM_RAW_DESC.clone()),
                Arc::new(UnitSchema),
                Diagnostics::for_tests(),
                true,
            )
            .await
            .unwrap();
        (write, read)
    };
    let (mut wa, ra) = open(client()).await;
    let (mut wb, rb) = open(client()).await;
    let mut ca = ControlCache::new(&mut wa, ra, 0, &stats).await.unwrap();
    let mut cb = ControlCache::new(&mut wb, rb, 0, &stats).await.unwrap();
    sync_current(&mut ca, &mut wa, &stats).await.unwrap();
    let mut policy = policy();
    let a: Vec<_> = (0..40).map(|s| sample(s, Some(4999))).collect();
    let b: Vec<_> = (20..60).map(|s| sample(s, Some(5000))).collect();
    let first = ca.prepare(&a, &policy, MINUTE_MS).unwrap();
    let stale = cb.prepare(&b, &policy, MINUTE_MS).unwrap();
    assert_eq!(first.expected, stale.expected);
    assert!(first.commit(&mut wa, MINUTE_MS).await.unwrap());
    assert!(!stale.commit(&mut wb, MINUTE_MS).await.unwrap());
    sync_current(&mut cb, &mut wb, &stats).await.unwrap();
    assert!(
        cb.prepare(&b, &policy, MINUTE_MS)
            .unwrap()
            .commit(&mut wb, MINUTE_MS)
            .await
            .unwrap()
    );

    // Losing the acknowledgement and reopening cannot count the same batch again.
    let (mut wc, rc) = open(client()).await;
    let mut cc = ControlCache::new(&mut wc, rc, MINUTE_MS, &stats)
        .await
        .unwrap();
    assert!(
        cc.prepare(&b, &policy, MINUTE_MS)
            .unwrap()
            .updates
            .is_empty()
    );
    let (_, mut reader) = open(client()).await;
    let upper = wc.fetch_recent_upper().await.as_option().copied().unwrap();
    let rows = reader
        .snapshot_and_fetch(Antichain::from_elem(upper.step_back().unwrap()))
        .await
        .unwrap();
    let state: BTreeMap<_, _> = rows
        .into_iter()
        .map(|((row, ()), _, diff)| (row.0.unwrap(), diff))
        .collect();
    assert_eq!(counts(&state), (60, 60));

    let time = 11 * MINUTE_MS;
    sync_current(&mut ca, &mut wa, &stats).await.unwrap();
    assert!(
        ca.prepare(&[], &policy, time)
            .unwrap()
            .commit(&mut wa, time)
            .await
            .unwrap()
    );
    sync_current(&mut ca, &mut wa, &stats).await.unwrap();
    assert!(
        !ca.rows
            .keys()
            .any(|r| r.iter().next() == Some(Datum::String("receipt")))
    );

    // Two GC scans of the same closed window race with a live writer.
    policy.minute_retention_ms = 0;
    let window = ca.gc_window(&policy, time).unwrap();
    let (_, reader_a) = open(client()).await;
    let (_, reader_b) = open(client()).await;
    let as_of = ca.progress.step_back().unwrap();
    let (_, proto_a) = gc::build(
        window.clone(),
        reader_a,
        as_of,
        TimestamplessUpdateBuilder::new(&wa),
        Arc::clone(&stats),
    )
    .await
    .unwrap();
    let (_, proto_b) = gc::build(
        window.clone(),
        reader_b,
        as_of,
        TimestamplessUpdateBuilder::new(&wb),
        Arc::clone(&stats),
    )
    .await
    .unwrap();
    let mut batch_a = wa.batch_from_transmittable_batch(proto_a);
    let mut batch_b = wb.batch_from_transmittable_batch(proto_b);
    sync_current(&mut cb, &mut wb, &stats).await.unwrap();
    assert!(
        cb.prepare(&[sample(time / 1000, Some(1))], &policy, time)
            .unwrap()
            .commit(&mut wb, time)
            .await
            .unwrap()
    );
    // The scan's old timestamp loses, but its closed window is immutable.
    assert!(
        !commit_gc(&window, &mut batch_a, &ca, &mut wa)
            .await
            .unwrap()
    );
    sync_current(&mut ca, &mut wa, &stats).await.unwrap();
    assert!(
        commit_gc(&window, &mut batch_a, &ca, &mut wa)
            .await
            .unwrap()
    );
    sync_current(&mut cb, &mut wb, &stats).await.unwrap();
    assert!(
        commit_gc(&window, &mut batch_b, &cb, &mut wb)
            .await
            .is_err()
    );
    batch_b.delete().await;

    sync_current(&mut cc, &mut wc, &stats).await.unwrap();
    assert!(
        cc.prepare(&a, &policy, time).unwrap().updates.is_empty(),
        "expired receipts must not reopen slots"
    );
    let upper = wc.fetch_recent_upper().await.as_option().copied().unwrap();
    let rows = reader
        .snapshot_and_fetch(Antichain::from_elem(upper.step_back().unwrap()))
        .await
        .unwrap();
    let state: BTreeMap<_, _> = rows
        .into_iter()
        .map(|((row, ()), _, diff)| (row.0.unwrap(), diff))
        .collect();
    assert!(state.values().all(|diff| *diff > 0));
    assert_eq!(
        counts(&state),
        (1, 61),
        "GC removed only the closed minute, not the day or live observations"
    );

    policy.minute_retention_ms = u64::MAX;
    let expiry = 31 * DAY_MS;
    assert!(
        cc.prepare(&[], &policy, expiry)
            .unwrap()
            .commit(&mut wc, expiry)
            .await
            .unwrap()
    );
    sync_current(&mut cc, &mut wc, &stats).await.unwrap();
    assert!(cc.gc_window(&policy, expiry - 1).is_none());
    let window = cc.gc_window(&policy, expiry).unwrap();
    assert_eq!(window.kind, "day");
    assert_eq!((window.start, window.end), (0, DAY_MS));
    let (_, gc_reader) = open(client()).await;
    let (_, proto) = gc::build(
        window.clone(),
        gc_reader,
        cc.progress.step_back().unwrap(),
        TimestamplessUpdateBuilder::new(&wc),
        Arc::clone(&stats),
    )
    .await
    .unwrap();
    let mut batch = wc.batch_from_transmittable_batch(proto);
    assert!(commit_gc(&window, &mut batch, &cc, &mut wc).await.unwrap());
    let upper = wc.fetch_recent_upper().await.as_option().copied().unwrap();
    let rows = reader
        .snapshot_and_fetch(Antichain::from_elem(upper.step_back().unwrap()))
        .await
        .unwrap();
    let state: BTreeMap<_, _> = rows
        .into_iter()
        .map(|((row, ()), _, diff)| (row.0.unwrap(), diff))
        .collect();
    assert_eq!(
        counts(&state),
        (1, 0),
        "day retention is independent of minute retention"
    );
}
#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn writer_defers_future_samples_bounds_admission_and_advances_during_gc_reader_acquisition() {
    use futures::FutureExt;
    use mz_dyncfg::ConfigUpdates;
    use mz_ore::metrics::MetricsRegistry;
    use mz_persist_client::{Diagnostics, PersistClient};
    use mz_persist_types::{ShardId, codec_impls::UnitSchema, stats::PartStatsMetrics};
    use mz_repr::Timestamp;
    use mz_storage_client::healthcheck::WALLCLOCK_GLOBAL_LAG_HISTOGRAM_RAW_DESC;
    use mz_storage_types::sources::SourceData;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use timely::progress::Antichain;

    let client = PersistClient::new_for_tests().await;
    let shard = ShardId::new();
    let desc = Arc::new(WALLCLOCK_GLOBAL_LAG_HISTOGRAM_RAW_DESC.clone());
    let mut observer = client
        .open_writer::<SourceData, (), Timestamp, i64>(
            shard,
            Arc::clone(&desc),
            Arc::new(UnitSchema),
            Diagnostics::for_tests(),
        )
        .await
        .unwrap();
    let writer = client
        .open_writer::<SourceData, (), Timestamp, i64>(
            shard,
            Arc::clone(&desc),
            Arc::new(UnitSchema),
            Diagnostics::for_tests(),
        )
        .await
        .unwrap();
    let mut reader = client
        .open_leased_reader::<SourceData, (), Timestamp, i64>(
            shard,
            Arc::clone(&desc),
            Arc::new(UnitSchema),
            Diagnostics::for_tests(),
            true,
        )
        .await
        .unwrap();

    let (gc_started_tx, gc_started_rx) = tokio::sync::oneshot::channel();
    let (release_gc_tx, release_gc_rx) = tokio::sync::oneshot::channel();
    let gates = Arc::new(Mutex::new(Some((gc_started_tx, release_gc_rx))));
    let calls = Arc::new(AtomicUsize::new(0));
    let read_fn = {
        let client = client.clone();
        move || {
            let client = client.clone();
            let desc = Arc::clone(&desc);
            let gate = if calls.fetch_add(1, Ordering::SeqCst) == 1 {
                gates.lock().unwrap().take()
            } else {
                None
            };
            async move {
                if let Some((started, release)) = gate {
                    let _ = started.send(());
                    release.await.unwrap();
                }
                client
                    .open_leased_reader::<SourceData, (), Timestamp, i64>(
                        shard,
                        desc,
                        Arc::new(UnitSchema),
                        Diagnostics::for_tests(),
                        true,
                    )
                    .await
                    .unwrap()
            }
            .boxed()
        }
    };
    let clock = Arc::new(AtomicU64::new(30_000));
    let now = {
        let clock = Arc::clone(&clock);
        mz_ore::now::NowFn::from(move || clock.load(Ordering::SeqCst))
    };
    let config = Arc::new(mz_dyncfgs::all_dyncfgs());
    let stats = Arc::new(PartStatsMetrics::new(&MetricsRegistry::new()));
    let dropped = mz_ore::metrics::IntCounter::new("dropped", "test").unwrap();
    let (sender, task, shutdown) = spawn(
        writer,
        read_fn,
        false,
        now,
        Arc::clone(&config),
        stats,
        dropped.clone(),
    );
    // No await: the receiver cannot drain until this synchronous burst ends.
    for _ in 0..PROPOSAL_QUEUE_CAPACITY + 7 {
        sender.send(vec![(sample(60, Some(12)), mz_repr::Diff::ONE).into()]);
    }
    assert_eq!(dropped.get(), 7);

    async fn wait_for_counts(write: &mut WriteHandle, read: &mut ReadHandle, expected: (i64, i64)) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let upper = write
                    .fetch_recent_upper()
                    .await
                    .as_option()
                    .copied()
                    .unwrap();
                if let Some(as_of) = upper.step_back() {
                    let rows = read
                        .snapshot_and_fetch(Antichain::from_elem(as_of))
                        .await
                        .unwrap();
                    let state = rows
                        .into_iter()
                        .map(|((row, ()), _, diff)| (row.0.unwrap(), diff))
                        .collect();
                    if counts(&state) == expected {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        while observer
            .fetch_recent_upper()
            .await
            .as_option()
            .copied()
            .unwrap()
            <= Timestamp::from(30_001)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    // Let at least one scheduled commit process the still-future proposal.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    wait_for_counts(&mut observer, &mut reader, (0, 0)).await;
    clock.store(61_000, Ordering::SeqCst);
    wait_for_counts(&mut observer, &mut reader, (1, 1)).await;

    // A second rollback must not discard a sample queued before it.
    clock.store(30_000, Ordering::SeqCst);
    sender.send(vec![(sample(62, Some(13)), mz_repr::Diff::ONE).into()]);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    wait_for_counts(&mut observer, &mut reader, (1, 1)).await;
    clock.store(63_000, Ordering::SeqCst);
    wait_for_counts(&mut observer, &mut reader, (2, 2)).await;

    let mut updates = ConfigUpdates::default();
    updates.add(
        &WALLCLOCK_LAG_HISTOGRAM_MINUTE_RETENTION_INTERVAL,
        Duration::ZERO,
    );
    updates.apply(&config);
    clock.store(12 * MINUTE_MS, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(10), gc_started_rx)
        .await
        .unwrap()
        .unwrap();
    let before = observer
        .fetch_recent_upper()
        .await
        .as_option()
        .copied()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(
        observer
            .fetch_recent_upper()
            .await
            .as_option()
            .copied()
            .unwrap()
            > before,
        "GC reader acquisition blocked progress"
    );
    release_gc_tx.send(()).unwrap();
    wait_for_counts(&mut observer, &mut reader, (0, 2)).await;
    shutdown.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap();
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn read_only_registration_only_advances_a_force_writable_system_shard() {
    use futures::FutureExt;
    use mz_ore::metrics::MetricsRegistry;
    use mz_persist_client::{Diagnostics, PersistClient};
    use mz_persist_types::{ShardId, codec_impls::UnitSchema, stats::PartStatsMetrics};
    use mz_repr::Timestamp;
    use mz_storage_client::healthcheck::WALLCLOCK_GLOBAL_LAG_HISTOGRAM_RAW_DESC;
    use mz_storage_types::sources::SourceData;
    use std::sync::Arc;
    use timely::progress::Antichain;
    for force_writable in [false, true] {
        let client = PersistClient::new_for_tests().await;
        let shard = ShardId::new();
        let desc = Arc::new(WALLCLOCK_GLOBAL_LAG_HISTOGRAM_RAW_DESC.clone());
        let write = client
            .open_writer::<SourceData, (), Timestamp, i64>(
                shard,
                Arc::clone(&desc),
                Arc::new(UnitSchema),
                Diagnostics::for_tests(),
            )
            .await
            .unwrap();
        let mut observer = client
            .open_writer::<SourceData, (), Timestamp, i64>(
                shard,
                Arc::clone(&desc),
                Arc::new(UnitSchema),
                Diagnostics::for_tests(),
            )
            .await
            .unwrap();
        let manager = crate::collection_mgmt::CollectionManager::new(
            true,
            mz_ore::now::NowFn::from(|| MINUTE_MS),
        );
        let id = GlobalId::System(1);
        manager.register_histogram_collection(
            id,
            write,
            move || {
                assert!(
                    force_writable,
                    "ordinary read-only registration opened a reader"
                );
                let client = client.clone();
                let desc = Arc::clone(&desc);
                async move {
                    client
                        .open_leased_reader::<SourceData, (), Timestamp, i64>(
                            shard,
                            desc,
                            Arc::new(UnitSchema),
                            Diagnostics::for_tests(),
                            true,
                        )
                        .await
                        .unwrap()
                }
                .boxed()
            },
            force_writable,
            Arc::new(mz_dyncfgs::all_dyncfgs()),
            Arc::new(PartStatsMetrics::new(&MetricsRegistry::new())),
            mz_ore::metrics::IntCounter::new("dropped", "test").unwrap(),
        );
        if force_writable {
            tokio::time::timeout(Duration::from_secs(10), async {
                while observer.fetch_recent_upper().await == &Antichain::from_elem(Timestamp::MIN) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
        }
        tokio::time::timeout(Duration::from_secs(10), manager.unregister_collection(id))
            .await
            .unwrap();
        assert_eq!(
            observer.fetch_recent_upper().await == &Antichain::from_elem(Timestamp::MIN),
            !force_writable,
        );
    }
}
