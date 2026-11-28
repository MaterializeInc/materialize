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

fn sample(second: u64, lag: Option<u64>) -> Row {
    HistogramObservation {
        object_id: GlobalId::User(1),
        observed_at: second * 1000,
        lag_ms: lag,
        labels: BTreeMap::new(),
    }
    .into_row()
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
