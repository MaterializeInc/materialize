// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License in the LICENSE file at the
// root of this repository, or online at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A budget for the buffer pool that grows into the heap's headroom.
//!
//! The pool's budget is otherwise a fixed share of RAM, which has to leave
//! room for the memory the pool cannot see, chiefly arrangements. A fixed
//! share makes a consumer whose data would fit in RAM evict anyway. This
//! controller instead reads how much the heap holds, the memory outside the
//! pool, and lets the pool's RSS target grow to `target × RAM − heap`, between
//! the configured target as a floor and `ceiling × RAM`.
//!
//! The budget follows the RSS target, below it by the slack the pool admits
//! above its budget, its warm slots, and the compressed tier's capacity at the
//! floors. Without the slack, the pool runs over the target whenever eviction
//! lags inserts, and at a target near RAM that overshoot is what the kernel
//! swaps.
//!
//! Growing only the RSS target, with the budget at its floor, leaves MV sinks
//! where they were: their chunks are stored unencoded and skip the compressed
//! tier, so past the budget they still page out. On staging, a sink under that
//! scheme wrote as much to its extents as under the static budget.
//!
//! The pool has to give memory back by evicting it when the heap grows, and
//! eviction runs at a bounded rate. Memory it cannot evict in time the kernel
//! swaps instead, whatever pages it picks. So the target stays no further
//! above the floor than the spill threads can evict within the shed window,
//! and grows no faster than they evict. It shrinks at once, when the heap
//! grows or the rate falls. The eviction rate depends on the replica's disk
//! and on what else shares it, so the controller measures it (see
//! [`ShedRate`]).
//!
//! The pool's slots and extents are mappings of its own, so the global
//! allocator does not count them. Its typed chunks keep their bodies on the
//! heap, and the controller subtracts the pool's count of them from the heap
//! reading. Pool chunks that fall back to the heap count twice, which errs
//! toward a smaller budget.
//!
//! TODO: remove once arrangements allocate through the pool, which makes the
//! pool's own accounting cover the memory this reads from the allocator.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use mz_ore::cast::{CastFrom, CastLossy};
use mz_ore::pool::{self, Pool};

use super::PoolPagerConfig;

/// How often the controller reads the heap and retunes the pool.
const INTERVAL: Duration = Duration::from_millis(250);

/// Bytes per second the pool is assumed to evict at until it has measured its
/// own rate. On staging, an MV sink spilling on M.1-medium wrote extents at
/// about 600 MB/s with two spill threads. The threads share one disk, so this
/// does not scale with the thread count.
const DEFAULT_SHED_BYTES_PER_SEC: usize = 512 << 20;

/// Settings for the adaptive budget. See the module docs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct AdaptiveBudget {
    /// Physical RAM the fractions resolve against.
    pub ram_bytes: usize,
    /// Share of RAM the heap and the pool together may keep resident.
    pub target_fraction: f64,
    /// Largest share of RAM the pool's RSS target may grow to.
    pub ceiling_fraction: f64,
    /// How long the pool may take to give its memory above the floor back.
    pub shed_window: Duration,
}

/// What the controller works from: the configured budget and RSS target as
/// floors, and the adaptive settings.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Params {
    floor_budget: usize,
    floor_rss: usize,
    adaptive: AdaptiveBudget,
}

/// What [`configure`] hands the controller.
#[derive(Debug)]
struct Shared {
    /// The controller's parameters, `None` while the budget is static.
    params: Option<Params>,
    /// How often [`configure`] has reset the pool to its floors or its static
    /// limits. The controller starts over from the floors when this moves,
    /// which it may do without the controller ever seeing `params` at `None`.
    resets: u64,
    /// Limits a reset left for the controller to apply. While this is set,
    /// workers leave applying limits to the controller.
    pending: Option<(usize, usize)>,
}

static SHARED: Mutex<Shared> = Mutex::new(Shared {
    params: None,
    resets: 0,
    pending: None,
});

/// Whether the controller thread is running.
static RUNNING: AtomicBool = AtomicBool::new(false);

/// Reads the bytes the heap holds, registered by the binary that owns the
/// allocator. See [`set_heap_source`].
static HEAP_SOURCE: OnceLock<fn() -> Option<usize>> = OnceLock::new();

/// The budget last applied to the process pool, for metrics.
pub(super) static BUDGET_BYTES: AtomicU64 = AtomicU64::new(0);
/// The RSS target last applied to the process pool, for metrics.
pub(super) static RSS_TARGET_BYTES: AtomicU64 = AtomicU64::new(0);
/// The heap bytes the controller last read, zero while it is not running.
pub(super) static HEAP_BYTES: AtomicU64 = AtomicU64::new(0);
/// The eviction rate the controller last used, zero while it is not running.
pub(super) static SHED_BYTES_PER_SEC: AtomicU64 = AtomicU64::new(0);

/// Buckets of the heap-growth histogram. Bucket `i` below the last counts
/// periods whose growth was at most `64 MiB << i`, and the last is `+Inf`.
pub(super) const HEAP_GROWTH_BUCKETS: usize = 12;
/// Per-bucket counts of [`HeapGrowth`] periods, by their largest rise.
pub(super) static HEAP_GROWTH: [AtomicU64; HEAP_GROWTH_BUCKETS] =
    [const { AtomicU64::new(0) }; HEAP_GROWTH_BUCKETS];

/// Tracks the largest rise of the heap over any 10 s span, and reports it
/// every 10 s.
///
/// The pool has to evict what the heap takes from it, so how fast the heap
/// grows within seconds decides whether eviction keeps up. Scrapes a minute
/// apart cannot tell a step spread over that minute from one that lands in a
/// few seconds.
#[derive(Debug, Default)]
struct HeapGrowth {
    /// Readings over the last window, oldest first.
    readings: std::collections::VecDeque<usize>,
    /// The largest rise seen this period.
    period_max: usize,
    /// Readings taken this period.
    period_len: usize,
}

impl HeapGrowth {
    /// Readings in 10 s, at one per [`INTERVAL`].
    const READINGS: usize = 40;

    /// Records a reading and returns the period's largest rise when the
    /// reading closes it. A rise is measured from the lowest reading in the
    /// window before it, so one that straddles two periods counts in full in
    /// the later one.
    fn record(&mut self, heap: usize) -> Option<usize> {
        if self.readings.len() > Self::READINGS {
            self.readings.pop_front();
        }
        let low = self.readings.iter().copied().min().unwrap_or(heap);
        self.readings.push_back(heap);
        self.period_max = self.period_max.max(heap.saturating_sub(low));
        self.period_len += 1;
        if self.period_len < Self::READINGS {
            return None;
        }
        self.period_len = 0;
        Some(std::mem::take(&mut self.period_max))
    }

    /// Forgets the readings, for a gap in them.
    fn clear(&mut self) {
        *self = Self::default();
    }
}

/// The [`HEAP_GROWTH`] bucket that counts a rise of `growth` bytes.
fn growth_bucket(growth: usize) -> usize {
    (0..HEAP_GROWTH_BUCKETS - 1)
        .find(|i| growth <= 64 << 20 << i)
        .unwrap_or(HEAP_GROWTH_BUCKETS - 1)
}

/// Registers how the process reads the bytes its heap holds. The first
/// registration wins. Without one the adaptive budget stays at its floor.
pub fn set_heap_source(source: fn() -> Option<usize>) {
    let _ = HEAP_SOURCE.set(source);
}

/// Applies `cfg`'s budget and RSS target to `pool`, directly or by handing
/// them to the controller as floors.
pub(super) fn configure(pool: &Pool, cfg: &PoolPagerConfig) {
    configure_in(
        &SHARED,
        RUNNING.load(Ordering::Relaxed),
        cfg,
        |budget, rss| apply(pool, budget, rss),
    );
    if cfg.adaptive.is_some() {
        start();
    }
}

/// As [`configure`], against `shared` and with `apply` applying limits to the
/// pool, while the controller is or is not `running`.
fn configure_in(
    shared: &Mutex<Shared>,
    running: bool,
    cfg: &PoolPagerConfig,
    apply: impl FnOnce(usize, usize),
) {
    let mut shared = shared.lock().expect("lock poisoned");
    // A reset from the adaptive limits can evict most of the pool, and the
    // thread that applies it runs the enforcement pass, which on a worker
    // stalls its dataflows until the pass ends. So while the controller runs,
    // it applies resets on its own thread.
    match cfg.adaptive {
        None => {
            let limits = (cfg.budget_bytes, cfg.rss_target_bytes);
            if shared.params.take().is_some() {
                shared.resets += 1;
                if running {
                    shared.pending = Some(limits);
                }
            }
            if let Some(pending) = shared.pending.as_mut() {
                *pending = limits;
                return;
            }
            // Every worker applies the same configuration, and the first to
            // apply a shrink runs the enforcement pass. Under the lock, the
            // other workers would wait that pass out.
            drop(shared);
            apply(limits.0, limits.1);
        }
        Some(adaptive) => {
            let new = Params {
                floor_budget: cfg.budget_bytes,
                floor_rss: cfg.rss_target_bytes,
                adaptive,
            };
            // Starting from the floors keeps the pool inside its configured
            // budget until the first heap reading.
            if shared.params.is_none() {
                shared.resets += 1;
                let floors = (new.floor_budget, new.floor_rss);
                if running {
                    shared.pending = Some(floors);
                } else {
                    apply(floors.0, floors.1);
                }
            }
            shared.params = Some(new);
        }
    }
}

/// Applies the limits a reset left to the controller, if any, and returns
/// whether there were any.
fn apply_pending(shared: &Mutex<Shared>, apply: impl FnOnce(usize, usize)) -> bool {
    let Some(limits) = shared.lock().expect("lock poisoned").pending else {
        return false;
    };
    // Outside the lock, which workers take to apply a configuration.
    apply(limits.0, limits.1);
    let mut shared = shared.lock().expect("lock poisoned");
    // A reset meanwhile replaced the limits, and the next tick applies those.
    if shared.pending == Some(limits) {
        shared.pending = None;
    }
    true
}

/// Starts the controller thread once per process.
fn start() {
    static STARTED: OnceLock<()> = OnceLock::new();
    STARTED.get_or_init(|| {
        let spawned = std::thread::Builder::new()
            .name("pool-adaptive-budget".into())
            .spawn(run);
        match spawned {
            Ok(_) => RUNNING.store(true, Ordering::Relaxed),
            Err(err) => {
                tracing::warn!(%err, "adaptive pool budget unavailable; the budget stays at its floor")
            }
        }
    });
}

fn run() {
    let mut controller = Controller::default();
    let mut growth = HeapGrowth::default();
    let mut resets = 0;
    loop {
        std::thread::sleep(INTERVAL);
        let Some(pool) = super::global_pool_peek() else {
            continue;
        };
        if apply_pending(&SHARED, |budget, rss| apply(&pool, budget, rss)) {
            continue;
        }
        // Held through the reads and the apply, so a concurrent switch to the
        // static budget cannot be overwritten by a value computed before it.
        let shared = SHARED.lock().expect("lock poisoned");
        if shared.resets != resets {
            resets = shared.resets;
            controller.applied = None;
        }
        let Some(params) = shared.params else {
            // An interval spanning the time off would average over it.
            controller.shed.last = None;
            growth.clear();
            HEAP_BYTES.store(0, Ordering::Relaxed);
            SHED_BYTES_PER_SEC.store(0, Ordering::Relaxed);
            continue;
        };
        let stats = pool.stats();
        // Typed pool chunks keep their bodies on the heap. Counted there too,
        // they would shrink the budget by their own size and settle the pool
        // at about half the room it has.
        let typed = usize::cast_from(stats.typed_resident_bytes);
        let heap = HEAP_SOURCE
            .get()
            .and_then(|read| read())
            .map(|heap| heap.saturating_sub(typed));
        HEAP_BYTES.store(u64::cast_from(heap.unwrap_or(0)), Ordering::Relaxed);
        match heap {
            Some(heap) => {
                if let Some(rise) = growth.record(heap) {
                    HEAP_GROWTH[growth_bucket(rise)].fetch_add(1, Ordering::Relaxed);
                }
            }
            None => growth.clear(),
        }
        let next = controller.step(
            &params,
            heap,
            stats.spill_evicted_bytes,
            stats.spill_threads > 0 && stats.spill_evictions_in_flight >= stats.spill_threads,
            Instant::now(),
        );
        SHED_BYTES_PER_SEC.store(
            u64::cast_lossy(controller.shed.bytes_per_sec),
            Ordering::Relaxed,
        );
        if let Some((budget, rss_target)) = next {
            apply(&pool, budget, rss_target);
        }
    }
}

/// The controller's state between ticks.
#[derive(Debug, Default)]
struct Controller {
    /// The limits last applied, starting from the floors `configure` applies,
    /// and since when the target may have grown from them.
    applied: Option<((usize, usize), Instant)>,
    shed: ShedRate,
}

impl Controller {
    /// The limits to apply at `now`, if they moved enough to be worth it.
    fn step(
        &mut self,
        params: &Params,
        heap: Option<usize>,
        evicted: u64,
        saturated: bool,
        now: Instant,
    ) -> Option<(usize, usize)> {
        self.shed.observe(evicted, saturated, now);
        let rate = self.shed.bytes_per_sec;
        let (prev, since) = *self
            .applied
            .get_or_insert(((params.floor_budget, params.floor_rss), now));
        let target = match heap {
            Some(heap) => limits(params, heap, rate),
            None => (params.floor_budget, params.floor_rss),
        };
        let next = damped(params, target, prev.1, now.duration_since(since), rate);
        let step = step_bytes(params.adaptive.ram_bytes);
        if moved(prev, next, step) {
            self.applied = Some((next, now));
            Some(next)
        } else {
            // Growth may only accrue while the target is far enough above
            // the limits to move them, or the target would jump after a
            // quiet spell.
            if target.1 < prev.1.saturating_add(step) {
                self.applied = Some((prev, now));
            }
            None
        }
    }
}

/// Sets the budget before the RSS target: a shrinking budget evicts slots into
/// the compressed tier, which a shrinking target then pages out.
fn apply(pool: &Pool, budget: usize, rss_target: usize) {
    pool.set_budget(budget);
    pool.set_rss_target(rss_target);
    BUDGET_BYTES.store(u64::cast_from(budget), Ordering::Relaxed);
    RSS_TARGET_BYTES.store(u64::cast_from(rss_target), Ordering::Relaxed);
}

/// The eviction rate of the pool, smoothed over the controller's intervals in
/// which the spill threads were saturated.
///
/// Rates from other intervals measure how much there was to evict, not how
/// fast the pool can evict. An interval counts as saturated when at least one
/// eviction per spill thread was queued or running at both of its ends. Eager
/// backing does not count: idle threads take it on whenever there is anything
/// to back, so counting it would mark intervals saturated in which the
/// threads evicted little, and the rate would fall. Without spill threads no
/// interval is saturated, and the rate stays at [`DEFAULT_SHED_BYTES_PER_SEC`].
///
/// The rate counts the uncompressed bytes the spill threads evict, which is
/// the RAM they free. Compressed extent bytes would undercount compressible
/// chunks, and a lower rate lowers the ceiling at once, so the pool would
/// evict for no pressure. Inline evictions and inserts written straight to an
/// extent do not count either: they run on workers when the spill queue is
/// full, and a shrink cannot count on workers to evict for it.
///
/// A rate that falls and stays down is a real signal: on staging, spill
/// threads that had to swap chunk bodies back in before evicting them
/// sustained 60 to 180 MiB/s for minutes. Single intervals are noisy, so the
/// rate is smoothed over about [`ShedRate::WINDOW`]. With ±25% noise per
/// interval around 512 MiB/s on 128 GiB of RAM, that shrinks the target by
/// one step about once in five minutes, while a fall to 128 MiB/s brings it
/// down to what the threads can shed within two minutes.
#[derive(Debug)]
struct ShedRate {
    bytes_per_sec: f64,
    /// The bytes the spill threads had evicted at the last sample, whether
    /// that sample saw them saturated, and when it was taken.
    last: Option<(u64, bool, Instant)>,
}

impl Default for ShedRate {
    fn default() -> Self {
        ShedRate {
            bytes_per_sec: f64::cast_lossy(DEFAULT_SHED_BYTES_PER_SEC),
            last: None,
        }
    }
}

impl ShedRate {
    /// The saturated time over which the rate moves 63% of the way to what it
    /// measures.
    const WINDOW: Duration = Duration::from_secs(30);

    /// Records that the spill threads have evicted `evicted` bytes by `now`.
    fn observe(&mut self, evicted: u64, saturated: bool, now: Instant) {
        if let Some((prev_evicted, prev_saturated, prev_at)) = self.last {
            let secs = now.duration_since(prev_at).as_secs_f64();
            if prev_saturated && saturated && secs > 0.0 {
                let measured = f64::cast_lossy(evicted.saturating_sub(prev_evicted)) / secs;
                let weight = 1.0 - (-secs / Self::WINDOW.as_secs_f64()).exp();
                self.bytes_per_sec += weight * (measured - self.bytes_per_sec);
            }
        }
        self.last = Some((evicted, saturated, now));
    }
}

/// The budget and RSS target for a heap holding `heap` bytes, before damping,
/// with the ceiling capped by what the pool evicts at `shed` bytes per second
/// within the shed window.
fn limits(params: &Params, heap: usize, shed: f64) -> (usize, usize) {
    let ram = f64::cast_lossy(params.adaptive.ram_bytes);
    let sheddable = shed * params.adaptive.shed_window.as_secs_f64();
    let ceiling = usize::cast_lossy(ram * params.adaptive.ceiling_fraction)
        .min(
            params
                .floor_rss
                .saturating_add(usize::cast_lossy(sheddable)),
        )
        .max(params.floor_rss);
    let room = usize::cast_lossy(ram * params.adaptive.target_fraction).saturating_sub(heap);
    let rss = room.clamp(params.floor_rss, ceiling);
    (budget_for(params, rss), rss)
}

/// The budget under an RSS target of `rss`: the largest whose footprint
/// leaves the compressed tier the capacity it has at the floors, and never
/// below the floor.
fn budget_for(params: &Params, rss: usize) -> usize {
    let floor_footprint = pool::budget_footprint(u64::cast_from(params.floor_budget));
    let tier = u64::cast_from(params.floor_rss).saturating_sub(floor_footprint);
    let budget = pool::budget_with_footprint_within(u64::cast_from(rss).saturating_sub(tier));
    usize::cast_from(budget).max(params.floor_budget)
}

/// The limits to apply next, moving from an RSS target of `prev_rss` applied
/// `elapsed` ago towards `target`: a shrink at once, growth by at most what
/// the pool evicts at `shed` bytes per second in `elapsed`.
fn damped(
    params: &Params,
    target: (usize, usize),
    prev_rss: usize,
    elapsed: Duration,
    shed: f64,
) -> (usize, usize) {
    if target.1 <= prev_rss {
        return target;
    }
    let grown = shed * elapsed.as_secs_f64();
    let rss = target
        .1
        .min(prev_rss.saturating_add(usize::cast_lossy(grown)));
    (budget_for(params, rss), rss)
}

/// The smallest change worth applying: each shrink runs an enforcement pass,
/// so following every small swing of the heap would evict for nothing.
fn step_bytes(ram: usize) -> usize {
    (ram / 100).max(64 << 20)
}

/// Whether either limit moved by at least `step`.
fn moved(prev: (usize, usize), next: (usize, usize), step: usize) -> bool {
    prev.0.abs_diff(next.0) >= step || prev.1.abs_diff(next.1) >= step
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: usize = 1 << 30;

    /// A 100 GiB replica with budget 0.2 and RSS target 0.25 as floors,
    /// target 0.8 and ceiling 0.6, and a 30 s shed window.
    fn params() -> Params {
        Params {
            floor_budget: 20 * GIB,
            floor_rss: 25 * GIB,
            adaptive: AdaptiveBudget {
                ram_bytes: 100 * GIB,
                target_fraction: 0.8,
                ceiling_fraction: 0.6,
                shed_window: Duration::from_secs(30),
            },
        }
    }

    /// `gib` GiB per second.
    fn gib_per_sec(gib: f64) -> f64 {
        gib * f64::cast_lossy(GIB)
    }

    /// Shedding 60 GiB within the 30 s window leaves the ceiling in charge.
    fn shed() -> f64 {
        gib_per_sec(2.0)
    }

    #[mz_ore::test]
    fn sheds_cap_the_ceiling() {
        let (budget, rss) = limits(&params(), 0, gib_per_sec(0.5));
        assert_eq!(rss, 40 * GIB, "the floor plus 15 GiB shed in 30 s");
        assert_eq!(budget, budget_for(&params(), rss));
    }

    #[mz_ore::test]
    fn noise_around_a_steady_rate_holds_the_target() {
        let mut run = SheddingRun::new();
        run.saturated_for(Duration::from_secs(300), 512, 0.25);
        let since = run.applied.len();
        run.saturated_for(Duration::from_secs(600), 512, 0.25);
        // The floor plus 120 s at 512 MiB/s.
        let steady = run.params.floor_rss + 60 * GIB;
        let lowest = run.applied[since..]
            .iter()
            .map(|(_, (_, rss))| *rss)
            .min()
            .expect("the run applied limits");
        assert!(
            lowest + 2 * step_bytes(run.params.adaptive.ram_bytes) >= steady,
            "±25% noise around 512 MiB/s took the target to {} MiB, {} MiB below steady",
            lowest >> 20,
            (steady - lowest) >> 20
        );
    }

    #[mz_ore::test]
    fn a_sustained_drop_in_the_rate_shrinks() {
        let mut run = SheddingRun::new();
        run.saturated_for(Duration::from_secs(300), 512, 0.25);
        let before = run.rss();
        run.saturated_for(Duration::from_secs(120), 128, 0.25);
        // The floor plus 120 s at 128 MiB/s, with room for the smoothing.
        let sheddable = run.params.floor_rss + 15 * GIB;
        assert!(
            run.rss() < sheddable + sheddable / 10,
            "two minutes at 128 MiB/s left the target at {} GiB, down from {} GiB",
            run.rss() / GIB,
            before / GIB
        );
    }

    /// A controller on a 128 GiB replica at the default fractions, with an
    /// empty heap and saturated spill threads.
    struct SheddingRun {
        params: Params,
        controller: Controller,
        now: Instant,
        evicted: u64,
        /// The limits applied, and when.
        applied: Vec<(Instant, (usize, usize))>,
        /// State of the noise generator, an xorshift.
        seed: u64,
    }

    impl SheddingRun {
        fn new() -> Self {
            let ram = 128 * GIB;
            let params = Params {
                floor_budget: ram / 5,
                floor_rss: ram / 4,
                adaptive: AdaptiveBudget {
                    ram_bytes: ram,
                    target_fraction: 0.95,
                    ceiling_fraction: 0.9,
                    shed_window: Duration::from_secs(120),
                },
            };
            let now = Instant::now();
            SheddingRun {
                applied: vec![(now, (params.floor_budget, params.floor_rss))],
                params,
                controller: Controller::default(),
                now,
                evicted: 0,
                seed: 0x9E37_79B9_7F4A_7C15,
            }
        }

        /// Ticks for `duration` with the spill threads evicting `mib_per_sec`,
        /// each interval off by up to `noise` of it either way.
        fn saturated_for(&mut self, duration: Duration, mib_per_sec: u64, noise: f64) {
            let end = self.now + duration;
            while self.now < end {
                self.now += INTERVAL;
                self.seed ^= self.seed << 13;
                self.seed ^= self.seed >> 7;
                self.seed ^= self.seed << 17;
                let unit = f64::cast_lossy(self.seed >> 11) / f64::cast_lossy(1_u64 << 53);
                let rate = f64::cast_lossy(mib_per_sec << 20) * (1.0 + noise * (2.0 * unit - 1.0));
                self.evicted += u64::cast_lossy(rate * INTERVAL.as_secs_f64());
                let next =
                    self.controller
                        .step(&self.params, Some(0), self.evicted, true, self.now);
                if let Some(next) = next {
                    self.applied.push((self.now, next));
                }
            }
        }

        fn rss(&self) -> usize {
            self.applied.last().expect("starts at the floors").1.1
        }
    }

    #[mz_ore::test]
    fn grows_no_faster_than_it_sheds() {
        let params = params();
        let target = limits(&params, 0, shed());
        assert_eq!(
            damped(&params, target, 25 * GIB, Duration::from_secs(5), shed()).1,
            35 * GIB,
            "5 s at 2 GiB/s grows the target by 10 GiB"
        );
        assert_eq!(
            damped(&params, target, 25 * GIB, Duration::from_secs(60), shed()),
            target,
            "growth stops at the target"
        );
    }

    #[mz_ore::test]
    fn shrinks_at_once() {
        let params = params();
        let target = limits(&params, 70 * GIB, shed());
        assert_eq!(
            damped(&params, target, 60 * GIB, Duration::ZERO, shed()),
            (20 * GIB, 25 * GIB)
        );
    }

    #[mz_ore::test]
    fn growth_does_not_accrue_while_there_is_no_room() {
        assert_growth_starts_when_the_heap_empties(70 * GIB);
    }

    #[mz_ore::test]
    fn growth_does_not_accrue_within_a_step_of_the_target() {
        // A target half a step above the floor RSS.
        assert_growth_starts_when_the_heap_empties(80 * GIB - 25 * GIB - GIB / 2);
    }

    /// Holds the heap at `heap` bytes for a quiet spell in which the limits
    /// do not move, then empties it, and checks growth from then on stays
    /// within what the default rate allows since the heap emptied.
    fn assert_growth_starts_when_the_heap_empties(heap: usize) {
        let params = params();
        let mut controller = Controller::default();
        let start = Instant::now();
        let full = Some(heap);
        assert_eq!(controller.step(&params, full, 0, false, start), None);
        let quiet = start + Duration::from_secs(600);
        assert_eq!(controller.step(&params, full, 0, false, quiet), None);
        // The heap empties: growth starts from the floor and accrues at the
        // default rate from the last tick, not from the start.
        let mut at = quiet;
        let mut applied = None;
        while applied.is_none() {
            at += INTERVAL;
            applied = controller.step(&params, Some(0), 0, false, at);
        }
        let grown = applied.expect("applied").1 - 25 * GIB;
        let allowed =
            f64::cast_lossy(DEFAULT_SHED_BYTES_PER_SEC) * at.duration_since(quiet).as_secs_f64();
        assert!(
            f64::cast_lossy(grown) <= allowed,
            "grew {grown} bytes, more than the {allowed} the rate allows since growth began"
        );
    }

    #[mz_ore::test]
    fn shed_rate_starts_at_the_default() {
        let rate = ShedRate::default();
        assert_eq!(
            rate.bytes_per_sec,
            f64::cast_lossy(DEFAULT_SHED_BYTES_PER_SEC)
        );
    }

    #[mz_ore::test]
    fn shed_rate_learns_from_saturated_intervals() {
        let mut rate = ShedRate::default();
        let start = Instant::now();
        let mut written = 0;
        // Ten windows of saturation.
        for i in 0..=1200 {
            rate.observe(written, true, start + INTERVAL * i);
            written += u64::cast_from(GIB / 4);
        }
        let measured = rate.bytes_per_sec / gib_per_sec(1.0);
        assert!(
            (measured - 1.0).abs() < 0.01,
            "a GiB per second, measured {measured} GiB/s"
        );
    }

    #[mz_ore::test]
    fn shed_rate_ignores_unsaturated_intervals() {
        let mut rate = ShedRate::default();
        let start = Instant::now();
        // Saturated at only one end of each interval.
        for i in 0..=100 {
            rate.observe(u64::cast_from(i) * 1024, i % 2 == 0, start + INTERVAL * i);
        }
        assert_eq!(
            rate.bytes_per_sec,
            f64::cast_lossy(DEFAULT_SHED_BYTES_PER_SEC)
        );
    }

    #[mz_ore::test]
    fn grows_into_headroom() {
        let (budget, rss) = limits(&params(), 30 * GIB, shed());
        assert_eq!(rss, 50 * GIB, "target 80 GiB minus a 30 GiB heap");
        // At the floors, a 20 GiB budget's footprint is 23.5 GiB of the 25 GiB
        // RSS target, which leaves the tier 1.5 GiB.
        let footprint = pool::budget_footprint(u64::cast_from(budget));
        let tier = u64::cast_from(rss) - footprint;
        assert!(
            tier >= u64::cast_from(3 * GIB / 2) && tier < u64::cast_from(3 * GIB / 2) + 10,
            "the budget's footprint leaves the 1.5 GiB tier below the target, left {tier}"
        );
    }

    #[mz_ore::test]
    fn stops_at_the_ceiling() {
        let (budget, rss) = limits(&params(), 0, shed());
        assert_eq!(rss, 60 * GIB, "an empty heap still leaves 40% of RAM to it");
        assert_eq!(budget, budget_for(&params(), rss));
    }

    #[mz_ore::test]
    fn never_goes_below_the_floors() {
        for heap in [70 * GIB, 80 * GIB, 200 * GIB] {
            assert_eq!(
                limits(&params(), heap, shed()),
                (20 * GIB, 25 * GIB),
                "a {} GiB heap leaves the configured limits",
                heap / GIB
            );
        }
    }

    #[mz_ore::test]
    fn a_ceiling_below_the_floor_keeps_the_floor() {
        let mut params = params();
        params.adaptive.ceiling_fraction = 0.1;
        assert_eq!(limits(&params, 0, shed()), (20 * GIB, 25 * GIB));
    }

    #[mz_ore::test]
    fn small_moves_are_ignored() {
        let step = step_bytes(100 * GIB);
        assert_eq!(step, GIB);
        let prev = (40 * GIB, 45 * GIB);
        assert!(!moved(prev, (40 * GIB + step / 2, 45 * GIB), step));
        assert!(moved(prev, (40 * GIB - step, 45 * GIB), step));
        assert!(moved(prev, (40 * GIB, 45 * GIB + step), step));
        assert_eq!(step_bytes(GIB), 64 << 20, "small replicas step by 64 MiB");
    }

    #[mz_ore::test]
    fn the_budget_leaves_room_for_its_footprint_and_the_tier() {
        for ram_gib in [4, 16, 91, 235] {
            for floor_rss_pct in [25, 30] {
                let ram = ram_gib * GIB;
                let params = Params {
                    floor_budget: ram / 5,
                    floor_rss: ram / 100 * floor_rss_pct,
                    adaptive: AdaptiveBudget {
                        ram_bytes: ram,
                        ..params().adaptive
                    },
                };
                let tier = |budget: usize, rss: usize| {
                    u64::cast_from(rss)
                        .checked_sub(pool::budget_footprint(u64::cast_from(budget)))
                        .expect("the footprint fits the RSS target")
                };
                let at_floors = u64::cast_from(params.floor_rss)
                    .saturating_sub(pool::budget_footprint(u64::cast_from(params.floor_budget)));
                for rss_pct in [30, 50, 70, 90] {
                    let rss = ram / 100 * rss_pct;
                    let grown = tier(budget_for(&params, rss), rss);
                    assert!(
                        grown >= at_floors && grown < at_floors + 10,
                        "{ram_gib} GiB at RSS target {rss_pct}%: {grown} bytes of compressed \
                         tier, {at_floors} at the floors"
                    );
                }
            }
        }
    }

    /// A pool config at `budget` and `rss` GiB, adaptive or not.
    fn config(budget: usize, rss: usize, adaptive: bool) -> PoolPagerConfig {
        PoolPagerConfig {
            budget_bytes: budget * GIB,
            spill_threads: 2,
            eager_backing: false,
            rss_target_bytes: rss * GIB,
            adaptive: adaptive.then_some(params().adaptive),
            file_release_interval: Duration::ZERO,
            file_release_bytes: 0,
        }
    }

    fn worker_must_not_apply(budget: usize, rss: usize) {
        panic!("a worker applied ({budget}, {rss}) while the controller runs");
    }

    #[mz_ore::test]
    fn the_controller_applies_resets_while_it_runs() {
        let shared = Mutex::new(Shared {
            params: None,
            resets: 0,
            pending: None,
        });
        let mut applied = Vec::new();
        configure_in(&shared, false, &config(20, 25, true), |b, r| {
            applied.push((b, r))
        });
        assert_eq!(
            applied,
            [(20 * GIB, 25 * GIB)],
            "before the controller runs"
        );

        for _ in 0..4 {
            configure_in(&shared, true, &config(20, 25, false), worker_must_not_apply);
        }
        // A worker switches the budget off again, with other limits, while the
        // controller applies the first switch.
        let applying = apply_pending(&shared, |b, r| {
            applied.push((b, r));
            configure_in(&shared, true, &config(10, 12, false), worker_must_not_apply);
        });
        assert!(applying);
        assert!(apply_pending(&shared, |b, r| applied.push((b, r))));
        assert!(!apply_pending(&shared, worker_must_not_apply));
        assert_eq!(
            applied[1..],
            [(20 * GIB, 25 * GIB), (10 * GIB, 12 * GIB)],
            "the controller applies both, the later last"
        );

        configure_in(&shared, true, &config(8, 10, false), |b, r| {
            applied.push((b, r))
        });
        assert_eq!(
            applied.last(),
            Some(&(8 * GIB, 10 * GIB)),
            "once the budget is static, workers apply its limits"
        );
        configure_in(&shared, true, &config(20, 25, true), worker_must_not_apply);
        assert!(apply_pending(&shared, |b, r| applied.push((b, r))));
        assert_eq!(
            applied.last(),
            Some(&(20 * GIB, 25 * GIB)),
            "switching back on resets to the floors on the controller"
        );
    }

    /// Feeds `readings` to a fresh [`HeapGrowth`] and returns what each closed
    /// period reported.
    fn periods(readings: impl IntoIterator<Item = usize>) -> Vec<usize> {
        let mut growth = HeapGrowth::default();
        readings
            .into_iter()
            .filter_map(|heap| growth.record(heap))
            .collect()
    }

    #[mz_ore::test]
    fn a_rise_across_periods_counts_in_full_where_it_ends() {
        // Rises 1 GiB a reading from the 38th to the 43rd, across the end of
        // the first period at the 40th.
        let heap = |i: usize| (10 + i.clamp(37, 43) - 37) * GIB;
        assert_eq!(
            periods((1..=80).map(heap)),
            [3 * GIB, 6 * GIB],
            "the first period sees the rise so far, the second all of it"
        );
    }

    #[mz_ore::test]
    fn a_rise_leaves_the_window_after_10_s() {
        let heap = |i: usize| if i <= 40 { 10 * GIB } else { 20 * GIB };
        assert_eq!(
            periods((1..=120).map(heap)),
            [0, 10 * GIB, 0],
            "a flat heap after the step reports no rise"
        );
    }

    #[mz_ore::test]
    fn the_growth_buckets_double_from_64_mib() {
        let bucket = growth_bucket;
        assert_eq!(bucket(0), 0);
        assert_eq!(bucket(64 << 20), 0, "a bound is inclusive");
        assert_eq!(bucket((64 << 20) + 1), 1);
        assert_eq!(bucket(64 * GIB), HEAP_GROWTH_BUCKETS - 2);
        assert_eq!(
            bucket(64 * GIB + 1),
            HEAP_GROWTH_BUCKETS - 1,
            "past the last bound"
        );
    }
}
