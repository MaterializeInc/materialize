// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Generated schedules exercise the real Persist CAS protocol against an
//! unbounded acceptance journal. The oracle has neither receipts nor caches.
//!
//! Use PROPTEST_CASES for larger campaigns and PROPTEST_RNG_SEED for replay.
//! Proptest persists failing seeds and shrinks the generated command histories.

use super::*;
use std::collections::BTreeSet;
use std::sync::Arc;

use mz_ore::cast::CastLossy;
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
use mz_repr::{GlobalId, Timestamp};
use mz_storage_client::client::TimestamplessUpdateBuilder;
use mz_storage_client::healthcheck::WALLCLOCK_GLOBAL_LAG_HISTOGRAM_RAW_DESC;
use mz_storage_client::lag_histogram::HistogramObservation;
use mz_storage_types::sources::SourceData;
use proptest::prelude::*;
use proptest::strategy::Union;
use timely::progress::Antichain;

const WIDTHS: [u64; 2] = [MINUTE_MS, DAY_MS];
const KINDS: [&str; 2] = ["minute", "day"];
const FRONTIERS: [&str; 2] = ["minute_frontier", "day_frontier"];

#[derive(Clone, Debug)]
struct Observation {
    object: u8,
    second: u64,
    lag: Option<u64>,
    label: bool,
}

impl Observation {
    fn row(&self) -> Row {
        HistogramObservation {
            object_id: GlobalId::User(u64::from(self.object)),
            observed_at: self.second * 1000,
            lag_ms: self.lag,
            labels: self.labels(),
        }
        .into_row()
    }

    fn labels(&self) -> BTreeMap<&'static str, String> {
        BTreeMap::from([("workload_class", self.label.to_string())])
    }
}

fn observation() -> impl Strategy<Value = Observation> {
    (
        0u8..3,
        Union::new(vec![
            prop::sample::select(vec![0, 1, 58, 59, 60, 61, 659, 660, 661, 86399, 86400]).boxed(),
            (0u64..86401).boxed(),
        ]),
        prop::option::of(Union::new(vec![
            (0u64..600001).boxed(),
            prop::sample::select(vec![0, 1, 4999, 5000, 5001, 599999, 600000, u64::MAX]).boxed(),
        ])),
        any::<bool>(),
    )
        .prop_map(|(object, second, lag, label)| Observation {
            object,
            second,
            lag,
            label,
        })
}

fn default_policy() -> Policy {
    Policy {
        minute_retention_ms: DAY_MS,
        daily_retention_ms: 30 * DAY_MS,
        acceptance_ms: 10 * MINUTE_MS,
        subdivisions: 16,
        max_ms: 600_000,
    }
}

#[derive(Clone, Debug)]
enum Command {
    Prepare(usize, Vec<Observation>),
    Fresh(usize, Vec<Observation>),
    Replay(usize),
    Commit(usize),
    Sync(usize),
    Restart(usize),
    Clock(usize, u64),
    Configure(usize, Policy),
    StageGc(usize),
    CommitGc(usize),
}

fn command() -> impl Strategy<Value = Command> {
    Union::new_weighted(vec![
        (
            5,
            (0usize..3, prop::collection::vec(observation(), 0..8))
                .prop_map(|(w, batch)| Command::Prepare(w, batch))
                .boxed(),
        ),
        (
            5,
            (0usize..3, prop::collection::vec(observation(), 1..8))
                .prop_map(|(w, batch)| Command::Fresh(w, batch))
                .boxed(),
        ),
        (4, (0usize..3).prop_map(Command::Commit).boxed()),
        (2, (0usize..3).prop_map(Command::Replay).boxed()),
        (2, (0usize..3).prop_map(Command::Sync).boxed()),
        (1, (0usize..3).prop_map(Command::Restart).boxed()),
        (
            3,
            (
                0usize..3,
                Union::new(vec![
                    (0u64..2 * DAY_MS).boxed(),
                    prop::sample::select(vec![
                        0,
                        MINUTE_MS - 1,
                        MINUTE_MS,
                        MINUTE_MS + 1,
                        11 * MINUTE_MS - 1,
                        11 * MINUTE_MS,
                        11 * MINUTE_MS + 1,
                        DAY_MS - 1,
                        DAY_MS,
                        31 * DAY_MS - 1,
                        31 * DAY_MS,
                    ])
                    .boxed(),
                ]),
            )
                .prop_map(|(w, time)| Command::Clock(w, time))
                .boxed(),
        ),
        (
            2,
            (
                0usize..3,
                prop::sample::select(vec![0, MINUTE_MS, DAY_MS, u64::MAX]),
                prop::sample::select(vec![0, DAY_MS, 30 * DAY_MS]),
                prop::sample::select(vec![0, 10 * MINUTE_MS, DAY_MS]),
                prop::sample::select(vec![1, 16, 32]),
                prop::sample::select(vec![5000, 600_000]),
            )
                .prop_map(
                    |(
                        w,
                        minute_retention_ms,
                        daily_retention_ms,
                        acceptance_ms,
                        subdivisions,
                        max_ms,
                    )| {
                        Command::Configure(
                            w,
                            Policy {
                                minute_retention_ms,
                                daily_retention_ms,
                                acceptance_ms,
                                subdivisions,
                                max_ms,
                            },
                        )
                    },
                )
                .boxed(),
        ),
        (3, (0usize..3).prop_map(Command::StageGc).boxed()),
        (3, (0usize..3).prop_map(Command::CommitGc).boxed()),
    ])
}

fn schedule() -> impl Strategy<Value = Vec<Command>> {
    Union::new(vec![
        seeded_schedule().boxed(),
        prop::collection::vec(command(), 1..120).boxed(),
    ])
}

fn seeded_schedule() -> impl Strategy<Value = Vec<Command>> {
    (
        prop::collection::vec(observation(), 1..8),
        any::<bool>(),
        prop::collection::vec(command(), 0..80),
    )
        .prop_map(|(mut batch, reverse, tail)| {
            // Guarantee contested contributions and GC in every case, then
            // explore generated schedules both before and after daily expiry.
            for sample in &mut batch {
                sample.second %= 58;
            }
            let mut other = batch.clone();
            for sample in &mut other {
                sample.label = !sample.label;
                sample.lag = Some(5000);
            }
            // Shared identities plus a private slot for each writer exercise
            // merging a partially accepted batch, not just rejecting duplicates.
            let mut private = batch[0].clone();
            private.second = 58;
            batch.push(private.clone());
            private.second = 59;
            other.push(private);
            let (a, b) = if reverse { (1, 0) } else { (0, 1) };
            let mut gc_policy = default_policy();
            gc_policy.minute_retention_ms = 0;
            let mut daily_policy = default_policy();
            daily_policy.minute_retention_ms = u64::MAX;
            let mut competing_policy = default_policy();
            competing_policy.subdivisions = 1;
            competing_policy.max_ms = 5000;
            let mut commands = vec![
                Command::Configure(1, competing_policy),
                Command::Clock(0, MINUTE_MS),
                Command::Clock(1, MINUTE_MS),
                Command::Prepare(0, batch),
                Command::Prepare(1, other),
                Command::Commit(a),
                Command::Commit(b),
                Command::Sync(b),
                Command::Replay(b),
                Command::Commit(b),
                // Reopen after a successful commit and replay without relying
                // on any volatile acknowledgement or deduplication state.
                Command::Restart(a),
                Command::Replay(a),
                Command::Commit(a),
                Command::Clock(a, 11 * MINUTE_MS),
                Command::Sync(a),
                Command::Prepare(a, vec![]),
                Command::Commit(a),
                Command::Configure(0, gc_policy.clone()),
                Command::Configure(1, gc_policy),
                Command::Clock(0, 11 * MINUTE_MS),
                Command::Clock(1, 11 * MINUTE_MS),
                Command::StageGc(0),
                Command::StageGc(1),
                Command::Clock(2, 11 * MINUTE_MS),
                Command::Sync(2),
                Command::Prepare(
                    2,
                    vec![Observation {
                        object: 2,
                        second: 660,
                        lag: Some(1),
                        label: false,
                    }],
                ),
                Command::Commit(2),
                Command::CommitGc(a),
                Command::Sync(a),
                Command::CommitGc(a),
                Command::Sync(b),
                Command::CommitGc(b),
                Command::Sync(a),
                Command::Replay(a),
                Command::Commit(a),
            ];
            let split = tail.len() / 2;
            commands.extend_from_slice(&tail[..split]);
            commands.extend([
                // Isolate daily expiration from the minute backlog.
                Command::Configure(a, daily_policy),
                Command::Clock(a, 31 * DAY_MS - 1),
                Command::Sync(a),
                Command::Prepare(a, vec![]),
                Command::Commit(a),
                Command::StageGc(a),
                Command::Clock(a, 31 * DAY_MS),
                Command::StageGc(a),
                Command::CommitGc(a),
            ]);
            commands.extend_from_slice(&tail[split..]);
            commands
        })
}

struct Accepted {
    observation: Observation,
    bounds: (Option<u64>, Option<u64>),
    included: [bool; 2],
}

#[derive(Default)]
struct Model {
    journal: BTreeMap<(u8, u64), Accepted>,
    cutoff: u64,
    frontiers: [u64; 2],
}

// Enumerating the mathematical boundaries is deliberately independent of the
// production binary search and its rounding/duplicate-bound handling.
fn bounds(lag: Option<u64>, policy: &Policy) -> (Option<u64>, Option<u64>) {
    let Some(lag) = lag else {
        return (None, None);
    };
    let max = policy.max_ms.max(5000);
    if lag >= max {
        return (Some(max), None);
    }
    let subdivisions = policy.subdivisions.clamp(1, 256);
    let mut edges = BTreeSet::from([0, 1, 5000, max]);
    for n in 0..=64 * subdivisions {
        edges.insert(
            u64::cast_lossy(2f64.powf(f64::from(n) / f64::from(subdivisions)).ceil()).min(max),
        );
    }
    (
        edges.range(..=lag).next_back().copied(),
        edges
            .range((std::ops::Bound::Excluded(lag), std::ops::Bound::Unbounded))
            .next()
            .copied(),
    )
}

impl Model {
    fn accept(&mut self, observations: Vec<Observation>, policy: &Policy, now: u64) {
        self.cutoff = self
            .cutoff
            .max(now.saturating_sub(policy.acceptance_ms) / MINUTE_MS * MINUTE_MS);
        for observation in observations {
            let at = observation.second * 1000;
            if at > now || at / MINUTE_MS * MINUTE_MS < self.cutoff {
                continue;
            }
            let key = (observation.object, observation.second);
            self.journal.entry(key).or_insert_with(|| Accepted {
                bounds: bounds(observation.lag, policy),
                included: [
                    ((at / MINUTE_MS + 1) * MINUTE_MS).saturating_add(policy.minute_retention_ms)
                        > now,
                    ((at / DAY_MS + 1) * DAY_MS).saturating_add(policy.daily_retention_ms) > now,
                ],
                observation,
            });
        }
    }

    fn window(&self, policy: &Policy, now: u64) -> Option<gc::Window> {
        for tier in 0..2 {
            let retention = [policy.minute_retention_ms, policy.daily_retention_ms][tier];
            let eligible_end = (now.saturating_sub(retention) / WIDTHS[tier] * WIDTHS[tier])
                .min(self.cutoff / WIDTHS[tier] * WIDTHS[tier]);
            let end = eligible_end.min(self.frontiers[tier] + [60 * MINUTE_MS, DAY_MS][tier]);
            if self.frontiers[tier] < end {
                return Some(gc::Window {
                    kind: KINDS[tier],
                    frontier_kind: FRONTIERS[tier],
                    start: self.frontiers[tier],
                    end,
                });
            }
        }
        None
    }

    fn check(&self, rows: BTreeMap<Row, i64>) {
        let mut histograms = BTreeMap::new();
        let mut receipts = BTreeSet::new();
        let mut receipt_keys = BTreeSet::new();
        let mut controls = BTreeMap::new();
        for (row, diff) in rows {
            assert!(diff > 0, "negative persisted multiplicity: {row:?}");
            let d: Vec<_> = row.iter().collect();
            match d[0].unwrap_str() {
                "minute" | "day" => {
                    histograms.insert(row, diff);
                }
                "receipt" => {
                    assert_eq!(diff, 1);
                    let start = millis(d[1]);
                    assert_eq!(millis(d[2]), start + MINUTE_MS);
                    assert!(receipt_keys.insert((d[3].unwrap_str().to_owned(), start)));
                    let bits = d[7].unwrap_uint64();
                    assert_ne!(bits, 0);
                    assert_eq!(bits >> 60, 0);
                    for slot in 0..60 {
                        if bits & (1 << slot) != 0 {
                            assert!(
                                receipts
                                    .insert((d[3].unwrap_str().to_owned(), start / 1000 + slot))
                            );
                        }
                    }
                }
                kind => {
                    assert_eq!(diff, 1);
                    assert!(controls.insert(kind.to_owned(), millis(d[1])).is_none());
                }
            }
        }
        assert_eq!(
            controls,
            BTreeMap::from([
                ("cutoff".into(), self.cutoff),
                (FRONTIERS[0].into(), self.frontiers[0]),
                (FRONTIERS[1].into(), self.frontiers[1]),
            ])
        );
        let expected_receipts: BTreeSet<_> = self
            .journal
            .values()
            .filter(|a| a.observation.second * 1000 / MINUTE_MS * MINUTE_MS >= self.cutoff)
            .map(|a| (format!("u{}", a.observation.object), a.observation.second))
            .collect();
        assert_eq!(receipts, expected_receipts);
        let mut expected = BTreeMap::new();
        for accepted in self.journal.values() {
            let observation = &accepted.observation;
            let object = format!("u{}", observation.object);
            let labels = observation.labels();
            for tier in 0..2 {
                let start = observation.second * 1000 / WIDTHS[tier] * WIDTHS[tier];
                if !accepted.included[tier] || start < self.frontiers[tier] {
                    continue;
                }
                let mut row = Row::default();
                let mut packer = row.packer();
                packer.extend([
                    Datum::String(KINDS[tier]),
                    timestamp(start),
                    timestamp(start + WIDTHS[tier]),
                    Datum::String(&object),
                    accepted.bounds.0.map(Datum::UInt64).unwrap_or(Datum::Null),
                    accepted.bounds.1.map(Datum::UInt64).unwrap_or(Datum::Null),
                ]);
                packer.push_dict(labels.iter().map(|(k, v)| (*k, Datum::String(v))));
                packer.push(Datum::Null);
                *expected.entry(row).or_insert(0) += 1;
            }
        }
        assert_eq!(
            histograms, expected,
            "persisted counts differ from the acceptance journal"
        );
    }
}

struct Pending {
    mutation: Mutation,
    observations: Vec<Observation>,
    policy: Policy,
    time: u64,
}

struct Writer {
    write: WriteHandle,
    cache: ControlCache,
    seen_upper: Timestamp,
    now: u64,
    policy: Policy,
    last: Vec<Observation>,
    pending: Option<Pending>,
    gc: Option<(gc::Window, PersistBatch)>,
}

struct Store {
    cfg: PersistConfig,
    blob: Arc<dyn Blob>,
    consensus: Arc<dyn Consensus>,
    metrics: Arc<Metrics>,
    runtime: Arc<IsolatedRuntime>,
    stats: Arc<PartStatsMetrics>,
    shard: ShardId,
}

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
        let write = client
            .open_writer::<SourceData, (), Timestamp, i64>(
                self.shard,
                Arc::new(WALLCLOCK_GLOBAL_LAG_HISTOGRAM_RAW_DESC.clone()),
                Arc::new(UnitSchema),
                Diagnostics::for_tests(),
            )
            .await
            .unwrap();
        let read = client
            .open_leased_reader::<SourceData, (), Timestamp, i64>(
                self.shard,
                Arc::new(WALLCLOCK_GLOBAL_LAG_HISTOGRAM_RAW_DESC.clone()),
                Arc::new(UnitSchema),
                Diagnostics::for_tests(),
                true,
            )
            .await
            .unwrap();
        (write, read)
    }

    async fn writer(&self) -> Writer {
        let (mut write, read) = self.open().await;
        let cache = ControlCache::new(&mut write, read, 0, &self.stats)
            .await
            .unwrap();
        let seen_upper = write
            .fetch_recent_upper()
            .await
            .as_option()
            .copied()
            .unwrap();
        Writer {
            write,
            cache,
            seen_upper,
            now: 0,
            policy: default_policy(),
            last: vec![],
            pending: None,
            gc: None,
        }
    }
}

impl Writer {
    async fn sync(&mut self, stats: &PartStatsMetrics) {
        sync_current(&mut self.cache, &mut self.write, stats)
            .await
            .unwrap();
        self.seen_upper = self
            .write
            .fetch_recent_upper()
            .await
            .as_option()
            .copied()
            .unwrap();
        assert_eq!(self.cache.progress, self.seen_upper);
    }

    fn prepare(&mut self, observations: Vec<Observation>) {
        let rows: Vec<_> = observations.iter().map(Observation::row).collect();
        let mutation = self.cache.prepare(&rows, &self.policy, self.now).unwrap();
        assert_eq!(mutation.expected, self.seen_upper);
        if !observations.is_empty() {
            self.last = observations.clone();
        }
        self.pending = Some(Pending {
            mutation,
            observations,
            policy: self.policy.clone(),
            time: self.now,
        });
    }
}

async fn run(commands: &[Command]) {
    let store = Store::new();
    let mut writers = vec![
        store.writer().await,
        store.writer().await,
        store.writer().await,
    ];
    let (mut observer, mut reader) = store.open().await;
    writers[0].sync(&store.stats).await;
    assert!(
        writers[0]
            .cache
            .prepare(&[], &default_policy(), 0)
            .unwrap()
            .commit(&mut writers[0].write, 0)
            .await
            .unwrap()
    );
    for writer in &mut writers {
        writer.sync(&store.stats).await;
    }
    let mut model = Model::default();
    for command in commands {
        match command {
            Command::Clock(w, time) => writers[*w].now = *time,
            Command::Configure(w, policy) => writers[*w].policy = policy.clone(),
            Command::Prepare(w, observations) => writers[*w].prepare(observations.clone()),
            Command::Fresh(w, observations) => {
                let mut observations = observations.clone();
                for observation in &mut observations {
                    observation.second = (writers[*w].now / 1000)
                        .saturating_add(observation.second % 3)
                        .saturating_sub(1);
                }
                writers[*w].prepare(observations);
            }
            Command::Replay(w) => {
                let last = writers[*w].last.clone();
                writers[*w].prepare(last);
            }
            Command::Sync(w) => writers[*w].sync(&store.stats).await,
            Command::Restart(w) => {
                let old = &mut writers[*w];
                if let Some((_, batch)) = old.gc.take() {
                    batch.delete().await;
                }
                let mut new = store.writer().await;
                new.now = old.now;
                new.policy = old.policy.clone();
                new.last = old.last.clone();
                writers[*w] = new;
            }
            Command::Commit(w) => {
                let writer = &mut writers[*w];
                if let Some(pending) = writer.pending.take() {
                    let upper = observer
                        .fetch_recent_upper()
                        .await
                        .as_option()
                        .copied()
                        .unwrap();
                    let should_commit = pending.mutation.expected == upper;
                    let committed = pending
                        .mutation
                        .commit(&mut writer.write, writer.now)
                        .await
                        .unwrap();
                    assert_eq!(committed, should_commit);
                    if committed {
                        model.accept(pending.observations, &pending.policy, pending.time);
                    }
                }
            }
            Command::StageGc(w) => {
                let writer = &mut writers[*w];
                if let Some((_, batch)) = writer.gc.take() {
                    batch.delete().await;
                }
                // Acquire a read hold before selecting the snapshot timestamp.
                let (_, read) = store.open().await;
                writer.sync(&store.stats).await;
                let window = writer.cache.gc_window(&writer.policy, writer.now);
                assert_eq!(window, model.window(&writer.policy, writer.now));
                if let Some(window) = window {
                    let (_, batch) = gc::build(
                        window.clone(),
                        read,
                        writer.seen_upper.step_back().unwrap(),
                        TimestamplessUpdateBuilder::new(&writer.write),
                        Arc::clone(&store.stats),
                    )
                    .await
                    .unwrap();
                    writer.gc = Some((window, writer.write.batch_from_transmittable_batch(batch)));
                }
            }
            Command::CommitGc(w) => {
                let writer = &mut writers[*w];
                if let Some((window, mut batch)) = writer.gc.take() {
                    let upper = observer
                        .fetch_recent_upper()
                        .await
                        .as_option()
                        .copied()
                        .unwrap();
                    let result =
                        commit_gc(&window, &mut batch, &writer.cache, &mut writer.write).await;
                    let tier = usize::from(window.kind == "day");
                    if writer.cache.frontier(window.frontier_kind) != Some(window.start) {
                        assert!(result.is_err());
                        batch.delete().await;
                    } else if writer.seen_upper != upper {
                        assert!(!result.unwrap());
                        writer.gc = Some((window, batch));
                    } else {
                        assert!(result.unwrap());
                        assert_eq!(model.frontiers[tier], window.start);
                        assert!(window.end > window.start && window.end <= model.cutoff);
                        model.frontiers[tier] = window.end;
                    }
                }
            }
        }
        let upper = observer
            .fetch_recent_upper()
            .await
            .as_option()
            .copied()
            .unwrap();
        let rows = reader
            .snapshot_and_fetch(Antichain::from_elem(upper.step_back().unwrap()))
            .await
            .unwrap();
        let mut consolidated = BTreeMap::new();
        for ((row, ()), _, diff) in rows {
            *consolidated.entry(row.0.unwrap()).or_insert(0) += diff;
        }
        consolidated.retain(|_, diff| *diff != 0);
        model.check(consolidated);
    }
    for writer in writers {
        if let Some((_, batch)) = writer.gc {
            batch.delete().await;
        }
    }
}

proptest! {
    #[mz_ore::test]
    #[cfg_attr(miri, ignore)]
    fn generated_writer_histories(commands in schedule()) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2).enable_all().build().unwrap();
        runtime.block_on(run(&commands));
    }
}
