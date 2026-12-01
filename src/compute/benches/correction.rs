// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Micro-benchmark comparing `CorrectionV1` and `CorrectionV2` on hydration-style
//! workloads, i.e., workloads where the input catches up with the current time by
//! passing through many distinct timestamps.
//!
//! The scenario this models: an MV sink restarts with an old as-of and the desired
//! input replays through `T` distinct timestamps while persist writes (and thus
//! `advance_since`/`updates_before` calls) trail behind. Reads and since advancement
//! must only do work proportional to the drained slice, otherwise the catch-up
//! degenerates into quadratic behavior in `T`.
//!
//! Run with:
//!
//! ```text
//! cargo bench -p mz-compute --features bench --bench correction
//! ```

use mz_alloc_default as _;
use std::hint::black_box;
use std::time::Duration;

use criterion::measurement::WallTime;
use criterion::{
    BatchSize, BenchmarkGroup, BenchmarkId, Criterion, criterion_group, criterion_main,
};
use mz_compute::sink::correction::CorrectionV1;
use mz_compute::sink::correction_v2::CorrectionV2;
use mz_ore::metrics::MetricsRegistry;
use mz_persist_client::cfg::PersistConfig;
use mz_persist_client::metrics::{Metrics, SinkMetrics};
use mz_repr::{Datum, Diff, Row, Timestamp};
use mz_timely_util::pool_config;
use timely::progress::Antichain;

/// Default value of `compute_correction_v2_chain_proportionality`.
const CHAIN_PROPORTIONALITY: f64 = 3.0;
/// Default value of `compute_correction_v2_chunk_size`.
const CHUNK_SIZE: usize = 2 * 1024 * 1024;
/// Default value of `consolidating_vec_growth_dampener`.
const GROWTH_DAMPENER: usize = 1;

/// Number of updates inserted per distinct timestamp.
const UPDATES_PER_TS: u64 = 16;

/// Time offset of far-future retractions in the temporal-filter pattern.
const TEMPORAL_OFFSET: u64 = 1 << 40;

#[derive(Clone, Copy)]
enum Version {
    V1,
    V2,
}

impl Version {
    fn name(self) -> &'static str {
        match self {
            Self::V1 => "v1",
            Self::V2 => "v2",
        }
    }
}

/// Local dispatch over the correction buffer implementations.
///
/// The production `Correction` enum only contains v1 and v2, so the bench carries its own.
enum Corr {
    V1(CorrectionV1<Row>),
    V2(CorrectionV2<Row>),
}

impl Corr {
    fn insert(&mut self, updates: &mut Vec<(Row, Timestamp, Diff)>) {
        match self {
            Self::V1(c) => c.insert(updates),
            Self::V2(c) => c.insert(updates),
        }
    }

    fn insert_negated(&mut self, updates: &mut Vec<(Row, Timestamp, Diff)>) {
        match self {
            Self::V1(c) => c.insert_negated(updates),
            Self::V2(c) => c.insert_negated(updates),
        }
    }

    fn updates_before(
        &mut self,
        upper: &Antichain<Timestamp>,
    ) -> Box<dyn Iterator<Item = (Row, Timestamp, Diff)> + '_> {
        match self {
            Self::V1(c) => Box::new(c.updates_before(upper)),
            Self::V2(c) => Box::new(c.updates_before(upper)),
        }
    }

    fn advance_since(&mut self, since: Antichain<Timestamp>) {
        match self {
            Self::V1(c) => c.advance_since(since),
            Self::V2(c) => c.advance_since(since),
        }
    }

    fn consolidate_at_since(&mut self) {
        match self {
            Self::V1(c) => c.consolidate_at_since(),
            Self::V2(c) => c.consolidate_at_since(),
        }
    }
}

/// Buffer-pool configuration applied to the process pool for a run.
///
/// V2 offers every minted chunk to the pool, which decides whether the body stays in a resident
/// slot or is evicted to its compressed tier and on to swap. V1 has no chunks and is unaffected.
#[derive(Clone, Copy)]
enum Spill {
    /// No pool installed: every chunk stays resident. The production default.
    Off,
    /// A budget in bytes, large enough that nothing is evicted. Isolates the per-chunk insert
    /// and read-back cost from the cost of actually spilling.
    Resident,
    /// A budget in mebibytes, tight enough to force eviction during the run.
    Budget(usize),
}

impl Spill {
    fn name(self) -> String {
        match self {
            Self::Off => "spill_off".to_string(),
            Self::Resident => "pool_resident".to_string(),
            Self::Budget(mib) => format!("pool_{mib}mib"),
        }
    }

    /// Install this configuration on the process pool.
    ///
    /// The pool is a process singleton that later applies retune in place, which is also how
    /// production drives it, so sweeping budgets in one process is legitimate. `Off` leaves the
    /// pool uninstalled by clearing the spill gate: an installed pool cannot be uninstalled.
    fn apply(self) {
        let budget_bytes = match self {
            Self::Off => {
                mz_timely_util::columnar::chunk::set_sink_spill_enabled(false);
                return;
            }
            Self::Resident => usize::MAX / 2,
            Self::Budget(mib) => mib * 1024 * 1024,
        };
        mz_timely_util::columnar::chunk::set_sink_spill_enabled(true);
        let applied = pool_config::apply_pool_config(
            pool_config::PoolPagerConfig {
                budget_bytes,
                spill_threads: 2,
                eager_backing: false,
                rss_target_bytes: 0,
                adaptive: None,
                file_release_interval: std::time::Duration::ZERO,
                file_release_bytes: 0,
            },
            pool_config::ExtentBackend::Swap,
        );
        assert!(applied, "pool reservation failed");
    }
}

/// The shape of the update stream fed into the correction buffer.
#[derive(Clone, Copy)]
enum Pattern {
    /// Every timestamp appends new, distinct rows. Nothing consolidates away.
    Append,
    /// Every timestamp updates the same set of keys: an addition for the new value and a
    /// retraction of the previous one. Retraction-heavy, consolidates down to a small set.
    Upsert,
    /// Every timestamp appends new rows accompanied by their far-future retractions, and deletes
    /// the previous timestamp's rows, retracting now and re-adding the far-future retraction at a
    /// slightly different future time. Models an MV behind a temporal filter (e.g. a last-30-days
    /// view): an ever-growing mass of far-future updates that never participates in reads.
    TemporalFilter,
}

impl Pattern {
    fn name(self) -> &'static str {
        match self {
            Self::Append => "append",
            Self::Upsert => "upsert",
            Self::TemporalFilter => "temporal_filter",
        }
    }
}

fn sink_metrics() -> SinkMetrics {
    let registry = MetricsRegistry::new();
    let metrics = Metrics::new(&PersistConfig::new_for_tests(), &registry);
    metrics.sink.clone()
}

fn make_correction(version: Version, metrics: &SinkMetrics) -> Corr {
    make_correction_with(version, metrics, CHUNK_SIZE)
}

/// Construct a correction buffer with an explicit `compute_correction_v2_chunk_size`.
///
/// The setting sizes V2's staging vector, so it controls how many updates accumulate before a
/// chain is minted and pushed into the bucket chain. V1 ignores it.
fn make_correction_with(version: Version, metrics: &SinkMetrics, chunk_size: usize) -> Corr {
    let worker_metrics = metrics.for_worker(0);
    match version {
        Version::V1 => Corr::V1(CorrectionV1::new(
            metrics.clone(),
            worker_metrics,
            GROWTH_DAMPENER,
        )),
        Version::V2 => Corr::V2(CorrectionV2::new(
            metrics.clone(),
            worker_metrics,
            None,
            CHAIN_PROPORTIONALITY,
            chunk_size,
        )),
    }
}

fn row(key: u64, value: u64) -> Row {
    let payload = format!("payload-{value:016}");
    Row::pack_slice(&[Datum::UInt64(key), Datum::String(&payload)])
}

/// Generate one batch of updates per distinct timestamp `0..num_ts`.
fn make_batches(num_ts: u64, pattern: Pattern) -> Vec<Vec<(Row, Timestamp, Diff)>> {
    (0..num_ts)
        .map(|t| {
            let time = Timestamp::from(t);
            match pattern {
                Pattern::Append => (0..UPDATES_PER_TS)
                    .map(|i| (row(t * UPDATES_PER_TS + i, t), time, Diff::ONE))
                    .collect(),
                Pattern::Upsert => (0..UPDATES_PER_TS / 2)
                    .flat_map(|key| {
                        let addition = (row(key, t), time, Diff::ONE);
                        let retraction = t
                            .checked_sub(1)
                            .map(|prev| (row(key, prev), time, -Diff::ONE));
                        std::iter::once(addition).chain(retraction)
                    })
                    .collect(),
                Pattern::TemporalFilter => (0..UPDATES_PER_TS / 4)
                    .flat_map(|i| {
                        let key = t * (UPDATES_PER_TS / 4) + i;
                        // New row, plus its retraction when the temporal filter window closes.
                        let this = [
                            (row(key, t), time, Diff::ONE),
                            (
                                row(key, t),
                                Timestamp::from(t + TEMPORAL_OFFSET),
                                -Diff::ONE,
                            ),
                        ];
                        // Delete the previous timestamp's row: retract it now and cancel its
                        // window-close retraction. The cancellation lands at a different future
                        // time than the original retraction, so the far-future mass grows.
                        let prev = t.checked_sub(1).map(|p| {
                            let key = p * (UPDATES_PER_TS / 4) + i;
                            [
                                (row(key, p), time, -Diff::ONE),
                                (row(key, p), Timestamp::from(t + TEMPORAL_OFFSET), Diff::ONE),
                            ]
                        });
                        this.into_iter().chain(prev.into_iter().flatten())
                    })
                    .collect(),
            }
        })
        .collect()
}

/// Fill a fresh correction buffer with all batches, mimicking desired input that has
/// run far ahead of persist writes.
fn filled_correction(
    version: Version,
    metrics: &SinkMetrics,
    batches: &[Vec<(Row, Timestamp, Diff)>],
) -> Corr {
    let mut correction = make_correction(version, metrics);
    for batch in batches {
        correction.insert(&mut batch.clone());
    }
    correction
}

impl Corr {
    /// Emulate one `write_batches` write: read the updates before `upper` and feed back their
    /// negations, like the persist input does.
    fn write_step(&mut self, upper: &Antichain<Timestamp>) -> usize {
        let mut written: Vec<_> = self.updates_before(upper).collect();
        let count = written.len();
        self.insert_negated(&mut written);
        count
    }

    /// Read and count the updates before `upper`, without persist feedback.
    fn read_count(&mut self, upper: &Antichain<Timestamp>) -> usize {
        self.updates_before(upper).count()
    }
}

/// Drain the correction buffer one timestamp at a time, like the `write_batches`
/// operator does when persist writes catch up step by step.
///
/// `updates_before` does not remove updates from the buffer. In the real sink, written
/// updates come back through the persist input and are removed by `insert_negated`. We
/// model that feedback here, otherwise the buffer re-emits all previous updates on every
/// step and clone costs drown out the structure-management costs we want to measure.
fn drain_stepwise(mut correction: Corr, num_ts: u64) -> Corr {
    for t in 0..num_ts {
        let upper = Antichain::from_elem(Timestamp::from(t + 1));
        let count = correction.write_step(&upper);
        black_box(count);
        correction.advance_since(upper);
    }
    correction
}

/// Advance the since across all buffered times at once, then consolidate and drain.
/// This exercises `Cursor::advance_by` with many distinct times below the since.
fn advance_jump(mut correction: Corr, num_ts: u64) -> Corr {
    correction.advance_since(Antichain::from_elem(Timestamp::from(num_ts)));
    correction.consolidate_at_since();
    let upper = Antichain::from_elem(Timestamp::from(num_ts + 1));
    let count = correction.read_count(&upper);
    black_box(count);
    correction
}

fn bench_scenario<F>(
    group: &mut BenchmarkGroup<WallTime>,
    metrics: &SinkMetrics,
    pattern: Pattern,
    num_ts: u64,
    routine: F,
) where
    F: Fn(Corr, u64) -> Corr,
{
    let batches = make_batches(num_ts, pattern);
    for version in [Version::V1, Version::V2] {
        group.bench_function(BenchmarkId::new(version.name(), num_ts), |b| {
            b.iter_batched(
                || filled_correction(version, metrics, &batches),
                |correction| routine(correction, num_ts),
                BatchSize::PerIteration,
            )
        });
    }
}

/// Configure a benchmark group for short wall-clock time.
///
/// The interesting effects here are order-of-magnitude differences between implementations, so we
/// trade statistical rigor for execution speed.
fn configure(group: &mut BenchmarkGroup<WallTime>) {
    group
        .sample_size(10)
        .warm_up_time(Duration::from_millis(500))
        .measurement_time(Duration::from_secs(2));
}

fn bench_correction(c: &mut Criterion) {
    let metrics = sink_metrics();
    let num_ts_values = [1024, 4096, 16384];

    // The spill gate is process-global, so the baseline groups run with it explicitly off.
    Spill::Off.apply();

    for pattern in [Pattern::Append, Pattern::Upsert, Pattern::TemporalFilter] {
        let mut group = c.benchmark_group(format!("correction_drain_stepwise/{}", pattern.name()));
        configure(&mut group);
        for num_ts in num_ts_values {
            bench_scenario(&mut group, &metrics, pattern, num_ts, drain_stepwise);
        }
        group.finish();

        let mut group = c.benchmark_group(format!("correction_advance_jump/{}", pattern.name()));
        configure(&mut group);
        for num_ts in num_ts_values {
            bench_scenario(&mut group, &metrics, pattern, num_ts, advance_jump);
        }
        group.finish();

        let mut group = c.benchmark_group(format!("correction_insert/{}", pattern.name()));
        configure(&mut group);
        for num_ts in num_ts_values {
            let batches = make_batches(num_ts, pattern);
            for version in [Version::V1, Version::V2] {
                group.bench_function(BenchmarkId::new(version.name(), num_ts), |b| {
                    b.iter_batched(
                        || (make_correction(version, &metrics), batches.clone()),
                        |(mut correction, mut batches)| {
                            for batch in &mut batches {
                                correction.insert(batch);
                            }
                            correction
                        },
                        BatchSize::PerIteration,
                    )
                });
            }
        }
        group.finish();
    }
}

/// Sweep the spill configurations against V2's insert and drain paths.
///
/// Fixed at one pattern and size: the question is how each configuration shifts the per-chunk
/// cost, not how that cost scales.
fn bench_spill(c: &mut Criterion) {
    let metrics = sink_metrics();
    let num_ts = 16384;
    let pattern = Pattern::Append;
    let batches = make_batches(num_ts, pattern);

    let mut group = c.benchmark_group(format!("correction_spill/{}", pattern.name()));
    configure(&mut group);
    for spill in [
        Spill::Off,
        Spill::Resident,
        Spill::Budget(256),
        Spill::Budget(64),
        Spill::Budget(16),
    ] {
        spill.apply();

        group.bench_function(
            BenchmarkId::new(format!("insert/{}", spill.name()), num_ts),
            |b| {
                b.iter_batched(
                    || (make_correction(Version::V2, &metrics), batches.clone()),
                    |(mut correction, mut batches)| {
                        for batch in &mut batches {
                            correction.insert(batch);
                        }
                        correction
                    },
                    BatchSize::PerIteration,
                )
            },
        );

        group.bench_function(
            BenchmarkId::new(format!("drain/{}", spill.name()), num_ts),
            |b| {
                b.iter_batched(
                    || filled_correction(Version::V2, &metrics, &batches),
                    |correction| drain_stepwise(correction, num_ts),
                    BatchSize::PerIteration,
                )
            },
        );
    }
    group.finish();

    Spill::Off.apply();
}

/// Sweep `compute_correction_v2_chunk_size` against V2's insert and drain paths.
///
/// NOTE: the largest sizes here exceed the whole workload, so nothing ships during insert and
/// the work moves to drain. Read the two halves of a large size's result together, or the
/// insert number reads as a speedup that is really deferred work.
fn bench_chunk_size(c: &mut Criterion) {
    let metrics = sink_metrics();
    let num_ts = 16384;
    let pattern = Pattern::Append;
    let batches = make_batches(num_ts, pattern);

    Spill::Off.apply();

    let mut group = c.benchmark_group(format!("correction_chunk_size/{}", pattern.name()));
    configure(&mut group);
    for chunk_size in [
        8 * 1024,
        64 * 1024,
        256 * 1024,
        1024 * 1024,
        4 * 1024 * 1024,
        16 * 1024 * 1024,
        64 * 1024 * 1024,
    ] {
        let label = format!("{}KiB", chunk_size / 1024);

        group.bench_function(BenchmarkId::new(format!("insert/{label}"), num_ts), |b| {
            b.iter_batched(
                || {
                    (
                        make_correction_with(Version::V2, &metrics, chunk_size),
                        batches.clone(),
                    )
                },
                |(mut correction, mut batches)| {
                    for batch in &mut batches {
                        correction.insert(batch);
                    }
                    correction
                },
                BatchSize::PerIteration,
            )
        });

        group.bench_function(BenchmarkId::new(format!("drain/{label}"), num_ts), |b| {
            b.iter_batched(
                || {
                    let mut correction = make_correction_with(Version::V2, &metrics, chunk_size);
                    for batch in &batches {
                        correction.insert(&mut batch.clone());
                    }
                    correction
                },
                |correction| drain_stepwise(correction, num_ts),
                BatchSize::PerIteration,
            )
        });
    }
    group.finish();
}

criterion_group!(benches, bench_correction, bench_spill, bench_chunk_size);
criterion_main!(benches);
