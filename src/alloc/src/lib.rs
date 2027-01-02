// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Chooses a global memory allocator based on Cargo features.
//!
//! With the `jemalloc` feature, Rust allocations go to jemalloc through the
//! sampling allocation tracker ([`mz_alloc_track`]), which provides the
//! heap profiles. On Linux with glibc, C allocations take the same path
//! through the `malloc` family defined in `c_malloc`.

#[cfg(all(
    feature = "jemalloc",
    not(miri),
    target_os = "linux",
    target_env = "gnu"
))]
mod c_malloc;
#[cfg(all(feature = "jemalloc", not(miri)))]
mod jemalloc_hooks;

use mz_ore::metrics::MetricsRegistry;

#[cfg(all(feature = "jemalloc", not(miri)))]
#[global_allocator]
static ALLOC: mz_alloc_track::TrackingAlloc<tikv_jemallocator::Jemalloc> =
    mz_alloc_track::TrackingAlloc(tikv_jemallocator::Jemalloc);

/// Registers metrics for the global allocator into the provided registry.
///
/// What metrics are registered varies by platform. Not all platforms use
/// allocators that support metrics.
#[cfg(any(not(feature = "jemalloc"), miri))]
#[allow(clippy::unused_async)]
pub async fn register_metrics_into(_: &MetricsRegistry) {
    // No-op on platforms that don't use jemalloc.
}

/// Registers metrics for the global allocator into the provided registry,
/// and its introspection hooks with [`mz_alloc_track`].
///
/// What metrics are registered varies by platform. Not all platforms use
/// allocators that support metrics.
#[cfg(all(feature = "jemalloc", not(miri)))]
pub async fn register_metrics_into(registry: &MetricsRegistry) {
    mz_alloc_track::register_allocator(jemalloc_hooks::HOOKS);
    mz_prof::jemalloc::JemallocMetrics::register_into(registry).await;
}

/// The bytes of physically resident pages the global allocator holds, or
/// `None` when the allocator does not report them.
#[cfg(any(not(feature = "jemalloc"), miri))]
pub fn heap_resident_bytes() -> Option<usize> {
    None
}

/// The bytes of physically resident pages the global allocator holds, or
/// `None` when the allocator does not report them.
///
/// Counts jemalloc's active pages and its metadata. Dirty pages, freed but
/// not yet purged, are resident too but left out: a caller that frees memory
/// and reads this would otherwise see the freed bytes for jemalloc's decay
/// time, about 10 s.
#[cfg(all(feature = "jemalloc", not(miri)))]
pub fn heap_resident_bytes() -> Option<usize> {
    mz_prof::jemalloc::JemallocStats::get()
        .ok()
        .map(|stats| stats.active.saturating_add(stats.metadata))
}

#[cfg(all(test, feature = "jemalloc", not(miri)))]
mod tests {
    use super::heap_resident_bytes;

    #[mz_ore::test]
    fn freed_memory_leaves_the_reading_at_once() {
        const BODY: usize = 2 << 20;
        const BODIES: usize = 128;
        // Live allocations between the bodies keep jemalloc from purging the
        // freed run as one extent, so its pages stay dirty.
        let mut live = Vec::with_capacity(BODIES);
        let mut bodies = Vec::with_capacity(BODIES);
        for i in 0..BODIES {
            bodies.push(vec![u8::try_from(i % 255).unwrap() + 1; BODY]);
            live.push(vec![1u8; 64 << 10]);
        }
        let holding = heap_resident_bytes().expect("jemalloc reports its stats");
        drop(std::hint::black_box(bodies));
        let freed = heap_resident_bytes().expect("jemalloc reports its stats");
        drop(std::hint::black_box(live));
        let fell = holding.saturating_sub(freed);
        assert!(
            fell >= BODY * (BODIES - 1),
            "freeing {} MiB lowered the reading by only {} MiB",
            (BODY * BODIES) >> 20,
            fell >> 20
        );
    }
}
