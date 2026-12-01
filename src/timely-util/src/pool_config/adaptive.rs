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
//! By default only the RSS target grows and the budget stays at its floor, so
//! the added room holds the compressed tier: chunks evicted past the budget are
//! encoded as they are today, which keeps their compressed footprint, but stay
//! in RAM instead of paging out, so reading them back does not fault. With
//! `grow_budget`, the budget follows the RSS target down by the configured gap
//! instead, which also spares the encode but holds the added room
//! uncompressed.
//!
//! The pool has to give memory back by evicting it when the heap grows, and
//! eviction runs at a bounded rate. Memory it cannot evict in time the kernel
//! swaps instead, whatever pages it picks. So the ceiling is also capped at
//! what the spill threads can evict within the shed window, and the target
//! grows no faster than they evict. It shrinks at once.
//!
//! The pool's slots and extents are mappings of its own, so the global
//! allocator does not count them, and the heap reading excludes the pool.
//! Pool chunks that fall back to the heap count twice, which errs toward a
//! smaller budget.
//!
//! TODO: remove once arrangements allocate through the pool, which makes the
//! pool's own accounting cover the memory this reads from the allocator.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use mz_ore::cast::{CastFrom, CastLossy};
use mz_ore::pool::Pool;

use super::PoolPagerConfig;

/// How often the controller reads the heap and retunes the pool.
const INTERVAL: Duration = Duration::from_millis(250);

/// Bytes one spill thread evicts per second. On staging, an MV sink spilling
/// on M.1-medium wrote extents at about 600 MB/s with two spill threads.
const SHED_BYTES_PER_THREAD: usize = 256 << 20;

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
    /// Whether the budget grows with the RSS target, rather than staying at
    /// its floor while only the compressed tier grows.
    pub grow_budget: bool,
}

/// What the controller works from: the configured budget and RSS target as
/// floors, the rate the pool can evict at, and the adaptive settings.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Params {
    floor_budget: usize,
    floor_rss: usize,
    shed_bytes_per_sec: usize,
    adaptive: AdaptiveBudget,
}

/// The controller's parameters, `None` while the budget is static.
static PARAMS: Mutex<Option<Params>> = Mutex::new(None);

/// Reads the bytes the heap holds, registered by the binary that owns the
/// allocator. See [`set_heap_source`].
static HEAP_SOURCE: OnceLock<fn() -> Option<usize>> = OnceLock::new();

/// The budget last applied to the process pool, for metrics.
pub(super) static BUDGET_BYTES: AtomicU64 = AtomicU64::new(0);
/// The RSS target last applied to the process pool, for metrics.
pub(super) static RSS_TARGET_BYTES: AtomicU64 = AtomicU64::new(0);
/// The heap bytes the controller last read, zero while it is not running.
pub(super) static HEAP_BYTES: AtomicU64 = AtomicU64::new(0);

/// Registers how the process reads the bytes its heap holds. The first
/// registration wins. Without one the adaptive budget stays at its floor.
pub fn set_heap_source(source: fn() -> Option<usize>) {
    let _ = HEAP_SOURCE.set(source);
}

/// Applies `cfg`'s budget and RSS target to `pool`, directly or by handing
/// them to the controller as floors.
pub(super) fn configure(pool: &Pool, cfg: &PoolPagerConfig) {
    let mut params = PARAMS.lock().expect("lock poisoned");
    match cfg.adaptive {
        None => {
            *params = None;
            apply(pool, cfg.budget_bytes, cfg.rss_target_bytes);
        }
        Some(adaptive) => {
            // Without spill threads, workers evict inline at about one
            // thread's rate.
            let new = Params {
                floor_budget: cfg.budget_bytes,
                floor_rss: cfg.rss_target_bytes,
                shed_bytes_per_sec: SHED_BYTES_PER_THREAD.saturating_mul(cfg.spill_threads.max(1)),
                adaptive,
            };
            // Starting from the floors keeps the pool inside its configured
            // budget until the first heap reading.
            if params.is_none() {
                apply(pool, new.floor_budget, new.floor_rss);
            }
            *params = Some(new);
            start();
        }
    }
}

/// Starts the controller thread once per process.
fn start() {
    static STARTED: OnceLock<()> = OnceLock::new();
    STARTED.get_or_init(|| {
        let spawned = std::thread::Builder::new()
            .name("pool-adaptive-budget".into())
            .spawn(run);
        if let Err(err) = spawned {
            tracing::warn!(%err, "adaptive pool budget unavailable; the budget stays at its floor");
        }
    });
}

fn run() {
    // The limits last applied and when, starting from the floors `configure`
    // applies.
    let mut applied: Option<((usize, usize), Instant)> = None;
    loop {
        std::thread::sleep(INTERVAL);
        let Some(pool) = super::global_pool_peek() else {
            continue;
        };
        let heap = HEAP_SOURCE.get().and_then(|read| read());
        // Applied under the lock, so a concurrent switch to the static budget
        // cannot be overwritten by a value computed before it.
        let params = PARAMS.lock().expect("lock poisoned");
        let Some(params) = *params else {
            applied = None;
            HEAP_BYTES.store(0, Ordering::Relaxed);
            continue;
        };
        HEAP_BYTES.store(u64::cast_from(heap.unwrap_or(0)), Ordering::Relaxed);
        let now = Instant::now();
        let (prev, since) = *applied.get_or_insert(((params.floor_budget, params.floor_rss), now));
        let target = match heap {
            Some(heap) => limits(&params, heap),
            None => (params.floor_budget, params.floor_rss),
        };
        let next = damped(&params, target, prev.1, now.duration_since(since));
        if moved(prev, next, step_bytes(params.adaptive.ram_bytes)) {
            apply(&pool, next.0, next.1);
            applied = Some((next, now));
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

/// The budget and RSS target for a heap holding `heap` bytes, before damping,
/// with the ceiling capped by the shed window (see the module docs).
fn limits(params: &Params, heap: usize) -> (usize, usize) {
    let ram = f64::cast_lossy(params.adaptive.ram_bytes);
    let sheddable =
        f64::cast_lossy(params.shed_bytes_per_sec) * params.adaptive.shed_window.as_secs_f64();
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

/// The budget under an RSS target of `rss`: the floor, or with `grow_budget`
/// the configured gap that holds the compressed tier below `rss`, and never
/// below the floor.
fn budget_for(params: &Params, rss: usize) -> usize {
    if !params.adaptive.grow_budget {
        return params.floor_budget;
    }
    let tier = params.floor_rss.saturating_sub(params.floor_budget);
    rss.saturating_sub(tier).max(params.floor_budget)
}

/// The limits to apply next, moving from an RSS target of `prev_rss` applied
/// `elapsed` ago towards `target`: a shrink at once, growth by at most what
/// the spill threads evict in `elapsed`.
fn damped(
    params: &Params,
    target: (usize, usize),
    prev_rss: usize,
    elapsed: Duration,
) -> (usize, usize) {
    if target.1 <= prev_rss {
        return target;
    }
    let grown = f64::cast_lossy(params.shed_bytes_per_sec) * elapsed.as_secs_f64();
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

    /// The production defaults on a 100 GiB replica: budget 0.2 and RSS
    /// target 0.25 as floors, target 0.8 and ceiling 0.6. Spill threads that
    /// shed 2 GiB/s over a 30 s window leave the ceiling in charge. The budget
    /// grows, so the tests below see both limits move.
    fn params() -> Params {
        Params {
            floor_budget: 20 * GIB,
            floor_rss: 25 * GIB,
            shed_bytes_per_sec: 2 * GIB,
            adaptive: AdaptiveBudget {
                ram_bytes: 100 * GIB,
                target_fraction: 0.8,
                ceiling_fraction: 0.6,
                shed_window: Duration::from_secs(30),
                grow_budget: true,
            },
        }
    }

    #[mz_ore::test]
    fn by_default_only_the_compressed_tier_grows() {
        let mut params = params();
        params.adaptive.grow_budget = false;
        assert_eq!(limits(&params, 30 * GIB), (20 * GIB, 50 * GIB));
        assert_eq!(
            damped(
                &params,
                (20 * GIB, 50 * GIB),
                25 * GIB,
                Duration::from_secs(5)
            ),
            (20 * GIB, 35 * GIB),
        );
    }

    #[mz_ore::test]
    fn sheds_cap_the_ceiling() {
        let mut params = params();
        params.shed_bytes_per_sec = GIB / 2;
        let (budget, rss) = limits(&params, 0);
        assert_eq!(rss, 40 * GIB, "the floor plus 15 GiB shed in 30 s");
        assert_eq!(budget, 35 * GIB);
    }

    #[mz_ore::test]
    fn grows_no_faster_than_it_sheds() {
        let params = params();
        let target = limits(&params, 0);
        assert_eq!(
            damped(&params, target, 25 * GIB, Duration::from_secs(5)),
            (30 * GIB, 35 * GIB),
            "5 s at 2 GiB/s grows the target by 10 GiB"
        );
        assert_eq!(
            damped(&params, target, 25 * GIB, Duration::from_secs(60)),
            target,
            "growth stops at the target"
        );
    }

    #[mz_ore::test]
    fn shrinks_at_once() {
        let params = params();
        let target = limits(&params, 70 * GIB);
        assert_eq!(
            damped(&params, target, 60 * GIB, Duration::ZERO),
            (20 * GIB, 25 * GIB)
        );
    }

    #[mz_ore::test]
    fn grows_into_headroom() {
        let (budget, rss) = limits(&params(), 30 * GIB);
        assert_eq!(rss, 50 * GIB, "target 80 GiB minus a 30 GiB heap");
        assert_eq!(
            budget,
            45 * GIB,
            "the configured 5 GiB tier stays below the target"
        );
    }

    #[mz_ore::test]
    fn stops_at_the_ceiling() {
        let (budget, rss) = limits(&params(), 0);
        assert_eq!(rss, 60 * GIB, "an empty heap still leaves 40% of RAM to it");
        assert_eq!(budget, 55 * GIB);
    }

    #[mz_ore::test]
    fn never_goes_below_the_floors() {
        for heap in [70 * GIB, 80 * GIB, 200 * GIB] {
            assert_eq!(
                limits(&params(), heap),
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
        assert_eq!(limits(&params, 0), (20 * GIB, 25 * GIB));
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
}
