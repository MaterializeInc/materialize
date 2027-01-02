// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Tests run writers against in-memory Persist. Each writer gets its own
//! `PersistClient` with its own state cache, like a separate process would.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::FutureExt;
use mz_ore::metrics::MetricsRegistry;
use mz_persist::location::{Blob, Consensus};
use mz_persist::mem::{MemBlob, MemBlobConfig, MemConsensus};
use mz_persist_client::async_runtime::IsolatedRuntime;
use mz_persist_client::cache::StateCache;
use mz_persist_client::cfg::PersistConfig;
use mz_persist_client::metrics::Metrics;
use mz_persist_client::rpc::PubSubClientConnection;
use mz_persist_client::{Diagnostics, PersistClient, ShardId};
use mz_persist_types::codec_impls::UnitSchema;
use mz_storage_client::freshness_histogram::{DAY_MS, HOUR_MS, MINUTE_MS};
use proptest::prelude::*;
use proptest::strategy::Union;

use super::*;

struct Store {
    cfg: PersistConfig,
    blob: Arc<dyn Blob>,
    consensus: Arc<dyn Consensus>,
    metrics: Arc<Metrics>,
    runtime: Arc<IsolatedRuntime>,
    stats: Arc<PartStatsMetrics>,
    shard: ShardId,
}

type Contents = BTreeMap<Record, StorageDiff>;
type StagedBatch = Batch<SourceData, (), Timestamp, StorageDiff>;

impl Store {
    fn new() -> Self {
        let cfg = PersistConfig::new_for_tests();
        Self {
            metrics: Arc::new(Metrics::new(&cfg, &MetricsRegistry::new())),
            cfg,
            blob: Arc::new(MemBlob::open(MemBlobConfig::default())),
            consensus: Arc::new(MemConsensus::default()),
            runtime: Arc::new(IsolatedRuntime::new_for_tests()),
            stats: Arc::new(PartStatsMetrics::new(&MetricsRegistry::new())),
            shard: ShardId::new(),
        }
    }

    async fn open(&self) -> (WriteHandle, ReadHandle) {
        let sender = PubSubClientConnection::noop().sender;
        let client = PersistClient::new(
            self.cfg.clone(),
            Arc::clone(&self.blob),
            Arc::clone(&self.consensus),
            Arc::clone(&self.metrics),
            Arc::clone(&self.runtime),
            Arc::new(StateCache::new(
                &self.cfg,
                Arc::clone(&self.metrics),
                Arc::clone(&sender),
            )),
            sender,
        )
        .unwrap();
        let desc = Arc::new(FRESHNESS_HISTOGRAM_RAW_DESC.clone());
        let write = client
            .open_writer(
                self.shard,
                Arc::clone(&desc),
                Arc::new(UnitSchema),
                Diagnostics::for_tests(),
            )
            .await
            .unwrap();
        let read = client
            .open_leased_reader(
                self.shard,
                desc,
                Arc::new(UnitSchema),
                Diagnostics::for_tests(),
                true,
            )
            .await
            .unwrap();
        (write, read)
    }

    /// Opens a writer. Its write handle is leaked, which is fine in a test.
    async fn writer(&self, now: u64) -> Writer<'static> {
        let (write, read) = self.open().await;
        let write = Box::leak(Box::new(write));
        Writer::open(write, read, now, Arc::clone(&self.stats))
            .await
            .unwrap()
    }

    async fn rows(&self) -> BTreeMap<Row, StorageDiff> {
        let (mut write, mut read) = self.open().await;
        let upper = write.fetch_recent_upper().await.as_option().copied();
        let Some(as_of) = upper.unwrap().step_back() else {
            return BTreeMap::new();
        };
        let mut rows = BTreeMap::new();
        let updates = read
            .snapshot_and_fetch(Antichain::from_elem(as_of))
            .await
            .unwrap();
        for ((data, ()), _, diff) in updates {
            *rows.entry(data.0.unwrap()).or_default() += diff;
        }
        rows.retain(|_, diff| *diff != 0);
        rows
    }

    async fn contents(&self) -> Contents {
        let rows = self.rows().await;
        rows.into_iter()
            .map(|(row, diff)| (Record::from_row(&row).expect("known kind"), diff))
            .collect()
    }

    /// Appends rows behind the writers' backs.
    async fn append_raw(&self, rows: Vec<(Row, StorageDiff)>) {
        let (mut write, _) = self.open().await;
        loop {
            let upper = write.fetch_recent_upper().await.as_option().copied();
            let appended = append(&mut write, rows.clone(), upper.unwrap(), 0).await;
            if appended.unwrap().is_ok() {
                return;
            }
        }
    }

    /// Stages the retractions of the writer's next expiration window, if any.
    async fn scan(
        &self,
        writer: &mut Writer<'static>,
        policy: &Policy,
        now: u64,
    ) -> Option<(gc::Window, StagedBatch)> {
        writer.sync().await.unwrap();
        let window = writer.gc_window(policy, now)?;
        let (_, read) = self.open().await;
        let builder = TimestamplessUpdateBuilder::new(writer.write);
        let stats = Arc::clone(&self.stats);
        let batch = gc::build(window, read, writer.gc_as_of(), builder, stats)
            .await
            .unwrap();
        Some((window, writer.write.batch_from_transmittable_batch(batch)))
    }
}

fn policy(minute_retention_ms: u64, hour_retention_ms: u64) -> Policy {
    Policy {
        flush_interval: Duration::ZERO,
        minute_retention_ms,
        hour_retention_ms,
    }
}

/// An observation that is identifiable in the shard: `source` ends up in the
/// labels, so each observation is a distinct count row.
fn observation(object: u64, at_ms: u64, source: &str) -> Observation {
    Observation {
        object_id: GlobalId::User(object),
        observed_at_ms: at_ms,
        lag_ms: Some(1_234),
        labels: BTreeMap::from([("source", source.to_owned())]),
    }
}

/// The `(source, second)` of every count of `resolution`, with multiplicity.
fn counted(contents: &Contents, resolution: Resolution) -> Vec<(String, u64)> {
    let mut counted = Vec::new();
    for (record, diff) in contents {
        let Record::Count {
            resolution: r,
            labels,
            ..
        } = record
        else {
            continue;
        };
        if *r == resolution {
            let (source, second) = labels["source"].split_once('@').unwrap();
            for _ in 0..*diff {
                counted.push((source.to_owned(), second.parse().unwrap()));
            }
        }
    }
    counted
}

fn watermark(contents: &Contents) -> Vec<u64> {
    contents
        .keys()
        .filter_map(|record| match record {
            Record::Watermark {
                closed_before_ms, ..
            } => Some(*closed_before_ms),
            _ => None,
        })
        .collect()
}

fn frontiers(contents: &Contents, resolution: Resolution) -> Vec<u64> {
    contents
        .keys()
        .filter_map(|record| match record {
            Record::Frontier {
                resolution: r,
                start_ms,
            } if *r == resolution => Some(*start_ms),
            _ => None,
        })
        .collect()
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn racing_writers_count_each_second_once() {
    let store = Store::new();
    let policy = policy(DAY_MS, 30 * DAY_MS);
    let now = 100 * SECOND_MS;
    // Both have been collecting since before the samples below.
    let mut a = store.writer(80 * SECOND_MS).await;
    let mut b = store.writer(80 * SECOND_MS).await;

    let mut pending_a = Pending::default();
    let mut pending_b = Pending::default();
    for second in 80..100 {
        let at = second * SECOND_MS;
        // Both sample at a different point in the same second.
        pending_a.admit(vec![observation(1, at + 100, &format!("a@{second}"))], 0);
        pending_b.admit(vec![observation(1, at + 900, &format!("b@{second}"))], 0);
    }

    // Each flush below starts from an upper the other writer has moved, and
    // must get through regardless.
    assert!(a.flush(&mut pending_a, &policy, now).await.unwrap());
    assert!(b.flush(&mut pending_b, &policy, now).await.unwrap());

    let contents = store.contents().await;
    let closed = now - ADMISSION_GRACE_MS;
    assert_eq!(watermark(&contents), [closed]);
    let expected: Vec<_> = (80..closed / SECOND_MS)
        .map(|second| ("a".to_owned(), second))
        .collect();
    assert_eq!(counted(&contents, Resolution::Minute), expected);
    assert_eq!(counted(&contents, Resolution::Hour), expected);

    // Both keep the seconds the watermark has not reached, and whoever
    // flushes first next time wins those.
    let now = 110 * SECOND_MS;
    assert!(b.flush(&mut pending_b, &policy, now).await.unwrap());
    assert!(a.flush(&mut pending_a, &policy, now).await.unwrap());
    let contents = store.contents().await;
    let sources: Vec<_> = counted(&contents, Resolution::Minute)
        .into_iter()
        .map(|(source, _)| source)
        .collect();
    assert_eq!(sources, [vec!["a"; 15], vec!["b"; 5]].concat());
    assert!(pending_a.0.is_empty() && pending_b.0.is_empty());
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn joining_writer_does_not_close_seconds_it_did_not_sample() {
    let store = Store::new();
    let policy = Policy {
        flush_interval: Duration::from_secs(60),
        ..policy(DAY_MS, 30 * DAY_MS)
    };
    let mut a = store.writer(0).await;
    let mut pending_a = Pending::default();
    let flushed = a.flush(&mut pending_a, &policy, 200 * SECOND_MS).await;
    assert!(flushed.unwrap());

    // The flush at 200s leaves the watermark at 195s after the 5s grace.
    // Only `a` has samples for [195s, 220s), before `b` starts.
    let mut b = store.writer(220 * SECOND_MS).await;
    let mut pending_b = Pending::default();
    for second in 195..250 {
        let at = second * SECOND_MS;
        pending_a.admit(vec![observation(1, at, &format!("a@{second}"))], 0);
        if second >= 220 {
            pending_b.admit(vec![observation(1, at, &format!("b@{second}"))], 0);
        }
    }

    let flushed = b.flush(&mut pending_b, &policy, 250 * SECOND_MS).await;
    assert!(!flushed.unwrap(), "must wait for the longer running writer");
    let contents = store.contents().await;
    assert_eq!(watermark(&contents), [195 * SECOND_MS]);
    assert_eq!(counted(&contents, Resolution::Minute), []);

    let flushed = a.flush(&mut pending_a, &policy, 250 * SECOND_MS).await;
    assert!(flushed.unwrap());
    let contents = store.contents().await;
    assert_eq!(counted(&contents, Resolution::Hour).len(), 245 - 195);

    // The watermark is past `b`'s start, so `b` flushes like any other.
    let flushed = b.flush(&mut pending_b, &policy, 255 * SECOND_MS).await;
    assert!(flushed.unwrap());
    let contents = store.contents().await;
    assert_eq!(watermark(&contents), [250 * SECOND_MS]);
    assert_eq!(counted(&contents, Resolution::Hour).len(), 250 - 195);

    // Without another writer, a new one takes over after two flush intervals.
    let mut c = store.writer(300 * SECOND_MS).await;
    let mut pending_c = Pending::default();
    let flushed = c.flush(&mut pending_c, &policy, 424 * SECOND_MS).await;
    assert!(!flushed.unwrap());
    let flushed = c.flush(&mut pending_c, &policy, 425 * SECOND_MS).await;
    assert!(flushed.unwrap());
    assert_eq!(watermark(&store.contents().await), [420 * SECOND_MS]);
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn watermark_survives_clock_rollback_and_restart() {
    let store = Store::new();
    let policy = policy(DAY_MS, 30 * DAY_MS);
    let mut writer = store.writer(0).await;
    let mut pending = Pending::default();
    assert!(
        writer
            .flush(&mut pending, &policy, 100 * SECOND_MS)
            .await
            .unwrap()
    );
    drop(writer);

    // A new writer whose clock is behind must not reopen closed seconds.
    let mut writer = store.writer(0).await;
    let closed = writer.control.watermark(SCOPE).unwrap();
    assert_eq!(closed, 95 * SECOND_MS);
    let late = pending.admit(vec![observation(1, 60 * SECOND_MS, "x@60")], closed);
    assert_eq!(late, 1);
    // Bypass admission, as a sample would that was admitted before a restart.
    pending.admit(vec![observation(1, 60 * SECOND_MS, "x@60")], 0);
    pending.admit(vec![observation(1, 96 * SECOND_MS, "x@96")], 0);
    assert!(
        writer
            .flush(&mut pending, &policy, 70 * SECOND_MS)
            .await
            .unwrap()
    );
    let contents = store.contents().await;
    assert_eq!(watermark(&contents), [closed]);
    assert_eq!(counted(&contents, Resolution::Minute), []);

    assert!(
        writer
            .flush(&mut pending, &policy, 200 * SECOND_MS)
            .await
            .unwrap()
    );
    let contents = store.contents().await;
    assert_eq!(counted(&contents, Resolution::Hour), [("x".to_owned(), 96)]);
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn scan_survives_writer_ticks() {
    let store = Store::new();
    let mut writer = store.writer(0).await;
    let mut pending = Pending::default();
    let config = Arc::new(mz_dyncfgs::all_dyncfgs());
    let policy = Policy::new(&config);
    // Initialize the minute frontier at zero, then let one minute expire.
    let now = policy.minute_retention_ms;
    assert!(writer.flush(&mut pending, &policy, now).await.unwrap());

    // Hold the scan at reader acquisition while the writer keeps ticking.
    let (release, wait) = oneshot::channel();
    let mut wait = Some(wait);
    let (_tx, rx) = mpsc::channel(1);
    let (shutdown, shutdown_rx) = oneshot::channel();
    let (tick, mut ticks) = mpsc::unbounded_channel();
    let mut task = Task {
        read_handle_fn: move || {
            wait.take()
                .expect("scan restarted")
                .map(Result::unwrap)
                .boxed()
        },
        rx,
        shutdown_rx,
        pending,
        now: NowFn::from(move || {
            tick.send(()).unwrap();
            now + MINUTE_MS
        }),
        config,
        metrics: FreshnessHistogramMetrics::new(&MetricsRegistry::new()),
    };
    let mut gc = Gc::Idle;
    let control = async {
        for _ in 0..3 {
            ticks.recv().await.unwrap();
        }
        let (_, read) = store.open().await;
        assert!(release.send(read).is_ok(), "scan was cancelled");
        // Wait for the staged batch to commit on a subsequent tick.
        loop {
            ticks.recv().await.unwrap();
            if frontiers(&store.contents().await, Resolution::Minute) == [MINUTE_MS] {
                break;
            }
        }
        shutdown.send(()).unwrap();
    };
    tokio::time::timeout(Duration::from_secs(30), async {
        let (result, ()) = tokio::join!(task.drive(&mut writer, &mut gc), control);
        result.unwrap();
    })
    .await
    .unwrap();
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn longer_retention_pauses_only_the_affected_resolution() {
    let store = Store::new();
    let mut writer = store.writer(0).await;
    let mut pending = Pending::default();
    let initial = policy(HOUR_MS, 2 * HOUR_MS);
    assert!(
        writer
            .flush(&mut pending, &initial, 2 * HOUR_MS)
            .await
            .unwrap()
    );

    // The minute frontier is at 1h. Extending retention moves the cutoff
    // back to zero, but cannot recover the first hour.
    let extended = policy(3 * HOUR_MS, 2 * HOUR_MS);
    writer.sync().await.unwrap();
    assert_eq!(writer.control.frontier(Resolution::Minute), Some(HOUR_MS));
    assert_eq!(writer.gc_window(&extended, 2 * HOUR_MS), None);

    // Hourly GC can still advance while minute GC waits.
    let (window, mut batch) = store
        .scan(&mut writer, &extended, 3 * HOUR_MS)
        .await
        .unwrap();
    assert_eq!(window.resolution, Resolution::Hour);
    assert!(matches!(
        writer.commit_gc(&window, &mut batch).await.unwrap(),
        GcCommit::Committed
    ));
    writer.sync().await.unwrap();
    assert_eq!(writer.gc_window(&extended, 3 * HOUR_MS), None);

    let window = writer
        .gc_window(&extended, 4 * HOUR_MS + MINUTE_MS)
        .unwrap();
    assert_eq!(window.resolution, Resolution::Minute);
    assert_eq!((window.start, window.end), (HOUR_MS, HOUR_MS + MINUTE_MS));
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn expiration_retracts_each_window_once() {
    let store = Store::new();
    let policy = policy(MINUTE_MS, 30 * DAY_MS);
    let mut a = store.writer(0).await;
    let mut pending = Pending::default();
    // At minute five only the last minute is still within retention.
    // The hour containing all five observations is still open.
    for minute in 0..5 {
        let at = minute * MINUTE_MS + 30 * SECOND_MS;
        pending.admit(
            vec![observation(1, at, &format!("a@{}", at / SECOND_MS))],
            0,
        );
        let now = at + ADMISSION_GRACE_MS + SECOND_MS;
        assert!(a.flush(&mut pending, &policy, now).await.unwrap());
    }
    let now = 5 * MINUTE_MS;
    assert!(a.flush(&mut pending, &policy, now).await.unwrap());
    assert_eq!(
        counted(&store.contents().await, Resolution::Minute).len(),
        5
    );

    // Both writers independently stage retractions for the first four minutes.
    let mut b = store.writer(now).await;
    let window = a.gc_window(&policy, now).unwrap();
    assert_eq!((window.start, window.end), (0, 4 * MINUTE_MS));
    assert_eq!(b.gc_window(&policy, now), Some(window));
    let mut batches = Vec::new();
    for writer in [&a, &b] {
        let (_, read) = store.open().await;
        let builder = TimestamplessUpdateBuilder::new(writer.write);
        let stats = Arc::clone(&store.stats);
        let batch = gc::build(window, read, writer.gc_as_of(), builder, stats)
            .await
            .unwrap();
        batches.push(writer.write.batch_from_transmittable_batch(batch));
    }
    let mut batch_b = batches.pop().unwrap();
    let mut batch_a = batches.pop().unwrap();
    // Move the upper without moving the GC frontier. Writer `a` can
    // retry its batch, but its commit must invalidate `b`'s batch.
    b.heartbeat(now + SECOND_MS).await.unwrap();
    assert!(matches!(
        a.commit_gc(&window, &mut batch_a).await.unwrap(),
        GcCommit::Committed
    ));
    assert!(matches!(
        b.commit_gc(&window, &mut batch_b).await.unwrap(),
        GcCommit::Superseded
    ));
    batch_b.delete().await;

    let contents = store.contents().await;
    // Expiring minute counts must leave the hour counts intact.
    let seconds = |resolution| -> Vec<u64> {
        let counted = counted(&contents, resolution);
        let mut seconds: Vec<_> = counted.into_iter().map(|(_, second)| second).collect();
        seconds.sort();
        seconds
    };
    assert_eq!(seconds(Resolution::Minute), [270]);
    assert_eq!(seconds(Resolution::Hour), [30, 90, 150, 210, 270]);
    assert_eq!(frontiers(&contents, Resolution::Minute), [4 * MINUTE_MS]);
    a.sync().await.unwrap();
    assert_eq!(a.gc_window(&policy, now), None);
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn duplicate_and_unknown_control_rows_do_not_stop_the_writer() {
    let store = Store::new();
    let policy = policy(DAY_MS, 30 * DAY_MS);
    let watermark_row = |closed_before_ms| {
        let scope = SCOPE.to_owned();
        Record::Watermark {
            scope,
            closed_before_ms,
        }
        .to_row()
    };
    let mut unknown = Row::default();
    unknown.packer().extend(
        Record::Frontier {
            resolution: Resolution::Hour,
            start_ms: 0,
        }
        .to_row()
        .iter()
        .enumerate()
        .map(|(i, datum)| {
            if i == 0 {
                Datum::String("from_the_future")
            } else {
                datum
            }
        }),
    );
    store
        .append_raw(vec![
            (watermark_row(50 * SECOND_MS), 1),
            (watermark_row(80 * SECOND_MS), 2),
            (unknown.clone(), 1),
        ])
        .await;

    let mut writer = store.writer(0).await;
    assert_eq!(writer.control.watermark(SCOPE), Some(80 * SECOND_MS));
    let mut pending = Pending::default();
    pending.admit(vec![observation(1, 70 * SECOND_MS, "x@70")], 0);
    pending.admit(vec![observation(1, 90 * SECOND_MS, "x@90")], 0);
    assert!(
        writer
            .flush(&mut pending, &policy, 100 * SECOND_MS)
            .await
            .unwrap()
    );

    let rows = store.rows().await;
    assert_eq!(rows.get(&unknown), Some(&1));
    let contents: Contents = rows
        .into_iter()
        .filter_map(|(row, diff)| Some((Record::from_row(&row)?, diff)))
        .collect();
    assert_eq!(watermark(&contents), [95 * SECOND_MS]);
    assert!(contents.values().all(|diff| *diff == 1));
    assert_eq!(
        counted(&contents, Resolution::Minute),
        [("x".to_owned(), 90)]
    );
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn task_commits_what_it_is_sent_and_stays_quiet_when_read_only() {
    let store = Arc::new(Store::new());
    let clock = Arc::new(AtomicU64::new(100 * SECOND_MS));
    let run = |read_only| {
        let store = Arc::clone(&store);
        let clock = Arc::clone(&clock);
        async move {
            let (write, _) = store.open().await;
            let read_fn = {
                let store = Arc::clone(&store);
                move || {
                    let store = Arc::clone(&store);
                    async move { store.open().await.1 }.boxed()
                }
            };
            let config = mz_dyncfgs::all_dyncfgs();
            let mut updates = mz_dyncfg::ConfigUpdates::default();
            updates.add(&FRESHNESS_HISTOGRAM_FLUSH_INTERVAL, Duration::ZERO);
            updates.apply(&config);
            spawn(
                write,
                read_fn,
                read_only,
                NowFn::from(move || clock.load(Ordering::SeqCst)),
                Arc::new(config),
                FreshnessHistogramMetrics::new(&MetricsRegistry::new()),
            )
        }
    };

    let (sender, task, shutdown) = run(true).await;
    sender.send(vec![observation(1, 90 * SECOND_MS, "r@90")]);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    shutdown.send(()).unwrap();
    task.await;
    let (mut write, _) = store.open().await;
    let upper = write.fetch_recent_upper().await.clone();
    assert_eq!(upper, Antichain::from_elem(Timestamp::MIN));

    let (sender, task, shutdown) = run(false).await;
    sender.send(vec![observation(1, 90 * SECOND_MS, "w@90")]);
    tokio::time::timeout(Duration::from_secs(30), async {
        while counted(&store.contents().await, Resolution::Hour).is_empty() {
            // A writer that just started leaves the watermark alone for a
            // while, measured on this clock.
            clock.fetch_add(SECOND_MS, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    shutdown.send(()).unwrap();
    task.await;
    let contents = store.contents().await;
    assert_eq!(
        counted(&contents, Resolution::Minute),
        [("w".to_owned(), 90)]
    );
}

#[derive(Clone, Debug)]
enum Command {
    /// A writer samples an object, `ago_ms` before its current time.
    Observe {
        writer: usize,
        object: u64,
        ago_ms: u64,
    },
    Advance {
        ms: u64,
    },
    Flush {
        writer: usize,
    },
    /// A writer stages an expiration window, unless it already has one staged.
    GcScan {
        writer: usize,
    },
    /// A writer tries once to commit what it staged. Any number of other
    /// commands can run between the scan and this.
    GcCommit {
        writer: usize,
    },
}

fn command() -> impl Strategy<Value = Command> {
    let observe = (0..2usize, 0..2u64, 0..90 * SECOND_MS).prop_map(|(writer, object, ago_ms)| {
        Command::Observe {
            writer,
            object,
            ago_ms,
        }
    });
    Union::new_weighted(vec![
        (6, observe.boxed()),
        (
            3,
            (0..40 * SECOND_MS)
                .prop_map(|ms| Command::Advance { ms })
                .boxed(),
        ),
        (1, Just(Command::Advance { ms: HOUR_MS }).boxed()),
        (
            3,
            (0..2usize)
                .prop_map(|writer| Command::Flush { writer })
                .boxed(),
        ),
        (
            2,
            (0..2usize)
                .prop_map(|writer| Command::GcScan { writer })
                .boxed(),
        ),
        (
            2,
            (0..2usize)
                .prop_map(|writer| Command::GcCommit { writer })
                .boxed(),
        ),
    ])
}

/// What must hold for the shard after any interleaving of two writers.
#[derive(Default)]
struct Invariants {
    /// Which writer's sample was counted for an object-second.
    winners: BTreeMap<(Resolution, String, u64), String>,
    watermark: u64,
    frontiers: BTreeMap<Resolution, u64>,
}

impl Invariants {
    fn check(&mut self, contents: &Contents, policy: &Policy, max_now: u64) {
        let mut present = BTreeSet::new();
        for (record, diff) in contents {
            assert_eq!(*diff, 1, "{record:?}");
            let Record::Count {
                resolution,
                period_start_ms,
                object_id,
                labels,
                ..
            } = record
            else {
                continue;
            };
            let (source, second) = labels["source"].split_once('@').unwrap();
            let second: u64 = second.parse().unwrap();
            assert_eq!(
                *period_start_ms,
                resolution.period_start(second * SECOND_MS)
            );
            let key = (*resolution, object_id.clone(), second);
            assert!(present.insert(key.clone()), "counted twice: {key:?}");
            let winner = self.winners.entry(key).or_insert_with(|| source.to_owned());
            assert_eq!(winner, source, "an accepted sample was replaced");
        }

        let watermarks = watermark(contents);
        assert!(watermarks.len() <= 1, "{watermarks:?}");
        let watermark = watermarks.first().copied().unwrap_or(0);
        assert!(watermark >= self.watermark, "the watermark regressed");
        self.watermark = watermark;

        for resolution in Resolution::ALL {
            let frontiers = frontiers(contents, resolution);
            assert!(frontiers.len() <= 1, "{frontiers:?}");
            let frontier = frontiers.first().copied().unwrap_or(0);
            let previous = self.frontiers.insert(resolution, frontier).unwrap_or(0);
            assert!(frontier >= previous, "a frontier regressed");
            assert!(
                frontier <= policy.retained_from(resolution, max_now),
                "retracted an unexpired period"
            );
        }

        for (key, _) in &self.winners {
            let (resolution, object_id, second) = key;
            let period_start = resolution.period_start(second * SECOND_MS);
            let expired = period_start < self.frontiers[resolution];
            assert_eq!(
                present.contains(key),
                !expired,
                "{key:?} with frontier {}",
                self.frontiers[resolution]
            );
            // Both resolutions count the same samples.
            for other in Resolution::ALL {
                let other_start = other.period_start(second * SECOND_MS);
                if !expired && other_start >= self.frontiers[&other] {
                    let other_key = (other, object_id.clone(), *second);
                    assert!(present.contains(&other_key), "{key:?} without {other:?}");
                }
            }
        }
    }
}

struct Participant {
    writer: Writer<'static>,
    pending: Pending,
    staged: Option<(gc::Window, StagedBatch)>,
    /// How far this writer's clock is behind.
    skew: u64,
}

async fn run(commands: &[Command]) {
    let store = Store::new();
    let policy = policy(2 * MINUTE_MS, 2 * HOUR_MS);
    let mut now = 10 * DAY_MS;
    let mut participants = Vec::new();
    for skew in [0, 7 * SECOND_MS] {
        participants.push(Participant {
            writer: store.writer(now - skew).await,
            pending: Pending::default(),
            staged: None,
            skew,
        });
    }
    let mut invariants = Invariants::default();
    let mut samples = 0;
    for command in commands {
        match command.clone() {
            Command::Observe {
                writer,
                object,
                ago_ms,
            } => {
                let p = &mut participants[writer];
                let at = now - p.skew - ago_ms;
                samples += 1;
                // Unique per sample, so that no two samples make the same row.
                let source = format!("{writer}.{samples}@{}", at / SECOND_MS);
                let watermark = p.writer.control.watermark(SCOPE).unwrap_or(0);
                p.pending
                    .admit(vec![observation(object, at, &source)], watermark);
            }
            Command::Advance { ms } => now += ms,
            Command::Flush { writer } => {
                let p = &mut participants[writer];
                let now = now - p.skew;
                p.writer.flush(&mut p.pending, &policy, now).await.unwrap();
            }
            Command::GcScan { writer } => {
                let p = &mut participants[writer];
                if p.staged.is_none() {
                    let now = now - p.skew;
                    p.staged = store.scan(&mut p.writer, &policy, now).await;
                }
            }
            Command::GcCommit { writer } => {
                let p = &mut participants[writer];
                if let Some((window, mut batch)) = p.staged.take() {
                    match p.writer.commit_gc(&window, &mut batch).await.unwrap() {
                        GcCommit::Committed => {}
                        GcCommit::Superseded => batch.delete().await,
                        GcCommit::Retry => p.staged = Some((window, batch)),
                    }
                }
            }
        }
        if matches!(command, Command::Flush { .. } | Command::GcCommit { .. }) {
            invariants.check(&store.contents().await, &policy, now);
        }
    }
    for participant in participants {
        if let Some((_, batch)) = participant.staged {
            batch.delete().await;
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[mz_ore::test]
    #[cfg_attr(miri, ignore)]
    fn interleaved_writers_keep_the_shard_consistent(
        commands in prop::collection::vec(command(), 1..60)
    ) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(run(&commands));
    }
}
