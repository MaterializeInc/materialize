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

//! Prometheus metrics for the process-wide buffer pool and columnar chunk
//! work.
//!
//! Installed once by compute init via [`register`]. All metrics are computed
//! gauges that peek at the pool's stats at scrape time, reporting zero until
//! something initializes the pool — a scrape must observe, not mmap the
//! pool's address space into every process that happens to be monitored.

use std::sync::OnceLock;

use mz_ore::metric;
use mz_ore::metrics::{ComputedUIntGauge, MakeCollectorOpts, MetricsRegistry};
use mz_ore::pool::{BackendKind, DEPTH_BANDS, READ_LATENCY_BUCKETS};

/// Install the buffer-pool metrics and the columnar chunk work counters into
/// `registry`. Idempotent. Repeated calls after the first one are no-ops.
pub fn register(registry: &MetricsRegistry) {
    static REGISTERED: OnceLock<()> = OnceLock::new();
    REGISTERED.get_or_init(|| {
        crate::columnar::chunk::metrics::register(registry);
        // Every name and help string is a literal at the `metric!` call so the
        // metrics-catalog scanner (`bin/gen-metrics-catalog`), which reads the
        // source rather than the expanded macro, can index them.
        //
        // These fields are exposed as computed gauges rather than counters
        // because the pool owns the atomics. Monotonic counters and
        // instantaneous levels are mixed under the one gauge type, so the
        // `_total` name suffix, not the metric type, marks a field as
        // monotonic.
        gauge(registry, metric!(name: "mz_column_pool_direct_extent_inserts_total", help: "Inserts written directly to an extent because resident admission was full."), |s| s.direct_extent_inserts);
        gauge(registry, metric!(name: "mz_column_pool_resident_bytes", help: "Uncompressed bytes resident in the buffer pool."), |s| s.resident_bytes);
        gauge(registry, metric!(name: "mz_column_pool_oversize_bytes", help: "Bytes held by oversize chunks that bypass pool paging."), |s| s.oversize_bytes);
        gauge(registry, metric!(name: "mz_column_pool_pinned_bytes", help: "Bytes of chunks lent out of their slots for reads in place, resident but not evictable."), |s| s.pinned_bytes);
        gauge(registry, metric!(name: "mz_column_pool_inserts_total", help: "Chunks inserted into the buffer pool."), |s| s.inserts);
        gauge(registry, metric!(name: "mz_column_pool_frees_total", help: "Chunks freed from the buffer pool."), |s| s.frees);
        gauge(registry, metric!(name: "mz_column_pool_writes_elided_total", help: "Backing writes elided: chunks freed while unbacked or while queued for a spill thread, dead before their compression completed."), |s| s.writes_elided);
        gauge(registry, metric!(name: "mz_column_pool_evictions_compress_total", help: "Evictions that compressed a chunk into a new extent."), |s| s.evictions_compress);
        gauge(registry, metric!(name: "mz_column_pool_evictions_cheap_total", help: "Evictions of already-backed chunks: physical pages released with no compression or extent write."), |s| s.evictions_cheap);
        gauge(registry, metric!(name: "mz_column_pool_extent_bytes_written_total", help: "Compressed bytes written into extents."), |s| s.extent_bytes_written);
        gauge(registry, metric!(name: "mz_column_pool_spill_scheduled_total", help: "Evictions handed to buffer-pool spill threads."), |s| s.spill_scheduled);
        gauge(registry, metric!(name: "mz_column_pool_spill_cancelled_total", help: "Compressions cancelled by a concurrent free, whatever their origin (budget eviction or eager backing), so this can exceed the scheduled count."), |s| s.spill_cancelled);
        gauge(registry, metric!(name: "mz_column_pool_spill_in_flight", help: "Spill entries queued or being processed."), |s| s.spill_in_flight);
        gauge(registry, metric!(name: "mz_column_pool_admissions_budget_total", help: "Evicted chunks re-admitted to compressed-but-resident by an admitting read out of free budget headroom."), |s| s.admissions_budget);
        gauge(registry, metric!(name: "mz_column_pool_admissions_steal_total", help: "Evicted chunks re-admitted by an admitting read stealing the slot of a clean backed victim of the same size class."), |s| s.admissions_steal);
        gauge(registry, metric!(name: "mz_column_pool_admissions_denied_total", help: "Admitting reads that found neither budget headroom nor a clean victim and were served as a plain decompress instead."), |s| s.admissions_denied);
        gauge(registry, metric!(name: "mz_column_pool_extent_pageout_incomplete_total", help: "Pageout passes whose residency observation found pages still resident. Climbing steadily means pages cannot be moved out of RAM."), |s| s.extent_pageout_incomplete);
        gauge(registry, metric!(name: "mz_column_pool_extent_arena_fallbacks_total", help: "Extent writes that fell back to the heap because their extent-arena class had no free slot. Heap-backed extents are never paged out."), |s| s.extent_arena_fallbacks);
        gauge(registry, metric!(name: "mz_column_pool_slot_exhausted_fallbacks_total", help: "Inserts that fell back to unpageable heap chunks because their size class had no free slot."), |s| s.slot_exhausted_fallbacks);
        gauge(registry, metric!(name: "mz_column_pool_oversize_payloads_total", help: "Inserts that went to unpageable heap chunks because the payload was larger than the largest size class."), |s| s.oversize_payloads);
        gauge(registry, metric!(name: "mz_column_pool_live_chunks", help: "Live pool chunks, whatever their residency: for backlog-shaped consumers, the un-drained backlog in chunks."), |s| s.live_chunks);
        gauge(registry, metric!(name: "mz_column_pool_warm_bytes", help: "Class bytes of free slots kept warm for fault-free reuse; RSS exceeds resident bytes by up to this bounded amount."), |s| s.warm_bytes);
        gauge(registry, metric!(name: "mz_column_pool_warm_reuses_total", help: "Slot allocations served from the warm list: no page faults, no kernel page zeroing."), |s| s.warm_reuses);
        gauge(registry, metric!(name: "mz_column_pool_eager_backs_total", help: "Chunks eagerly compressed to compressed-but-resident by idle spill threads; their later eviction is a pure page release."), |s| s.eager_backs);
        gauge(registry, metric!(name: "mz_column_pool_extent_resident_bytes", help: "Allocation bytes of compressed extents currently resident (the compressed-but-resident tier), bounded by the pool RSS target."), |s| s.extent_resident_bytes);
        gauge(registry, metric!(name: "mz_column_pool_extent_unreclaimable_bytes", help: "Allocation bytes of resident extents the RSS target cannot push out (retry-capped and heap-fallback extents). Climbing steadily means pages cannot be moved out of RAM."), |s| s.extent_unreclaimable_bytes);
        gauge(registry, metric!(name: "mz_column_pool_extent_pageouts_total", help: "Extents pushed out of RAM by RSS-target enforcement, to the swap device or the file store."), |s| s.extent_pageouts);
        gauge(registry, metric!(name: "mz_column_pool_extent_demotions_elided_total", help: "Extents freed while resident in a reclaimable arena slot, so the free needed no swap or file I/O."), |s| s.extent_demotions_elided);
        gauge(registry, metric!(name: "mz_column_pool_extent_file_bytes", help: "Slot bytes of live extents demoted to the file store."), |s| s.extent_file_bytes);
        gauge(registry, metric!(name: "mz_column_pool_extent_file_allocated_bytes", help: "Bytes the file store holds on the filesystem: slots in use plus free slots whose blocks were not punched."), |s| s.extent_file_allocated_bytes);
        gauge(registry, metric!(name: "mz_column_pool_extent_file_capacity_bytes", help: "The file store's effective capacity in bytes."), |s| s.extent_file_capacity_bytes);
        gauge(registry, metric!(name: "mz_column_pool_extent_file_writes_total", help: "Demotion writes that reached the file store without error, including those whose chunk was freed before the demotion committed."), |s| s.extent_file_writes);
        gauge(registry, metric!(name: "mz_column_pool_extent_file_writes_inline_total", help: "File store demotion writes run by inline enforcement rather than spill threads."), |s| s.extent_file_writes_inline);
        gauge(registry, metric!(name: "mz_column_pool_extent_file_write_bytes_identity_total", help: "Page-rounded bytes of file store demotion writes of uncompressed extents."), |s| s.extent_file_write_bytes_identity);
        gauge(registry, metric!(name: "mz_column_pool_extent_file_write_bytes_compressed_total", help: "Page-rounded bytes of file store demotion writes of compressed extents."), |s| s.extent_file_write_bytes_compressed);
        gauge(registry, metric!(name: "mz_column_pool_extent_file_reads_total", help: "Reads of extents demoted to the file store."), |s| s.extent_file_reads);
        gauge(registry, metric!(name: "mz_column_pool_extent_file_read_bytes_total", help: "Page-rounded bytes transferred by file store reads."), |s| s.extent_file_read_bytes);
        gauge(registry, metric!(name: "mz_column_pool_extent_file_repeat_reads_total", help: "File store reads of extents already read since their demotion."), |s| s.extent_file_repeat_reads);
        gauge(registry, metric!(name: "mz_column_pool_extent_file_full_total", help: "Demotion passes that left an extent in RAM because the file store was full or had writes disabled."), |s| s.extent_file_full);
        gauge(registry, metric!(name: "mz_column_pool_extent_file_write_errors_total", help: "File store I/O errors, after which demotion writes are disabled."), |s| s.extent_file_write_errors);
        gauge(registry, metric!(name: "mz_column_pool_extent_file_holes_punched_bytes_total", help: "Bytes of free file store slots returned to the filesystem."), |s| s.extent_file_holes_punched_bytes);
        read_latency_gauges(registry);
        band_gauges(registry);
        backend_gauges(registry);
        let _gauge: ComputedUIntGauge = registry.register_computed_gauge(
            metric!(
                name: "mz_column_pool_backend_fallback",
                help: "1 if the buffer pool was configured for the file store and installed on swap instead, else 0. Covers installation only: a store that later disables writes on an I/O error reports through mz_column_pool_extent_file_write_errors_total.",
            ),
            || u64::from(crate::pool_config::file_backend_fell_back()),
        );
        adaptive_gauges(registry);
    });
}

/// Registers the budget and RSS target last applied to the pool, and the heap
/// bytes and eviction rate the adaptive budget last used.
fn adaptive_gauges(registry: &MetricsRegistry) {
    use crate::pool_config::adaptive::{
        BUDGET_BYTES, HEAP_BYTES, RSS_TARGET_BYTES, SHED_BYTES_PER_SEC,
    };
    use std::sync::atomic::Ordering::Relaxed;
    let _gauge: ComputedUIntGauge = registry.register_computed_gauge(
        metric!(
            name: "mz_column_pool_budget_bytes",
            help: "The resident-bytes budget last applied to the buffer pool, configured or adaptive.",
        ),
        || BUDGET_BYTES.load(Relaxed),
    );
    let _gauge: ComputedUIntGauge = registry.register_computed_gauge(
        metric!(
            name: "mz_column_pool_rss_target_bytes",
            help: "The RSS target last applied to the buffer pool, configured or adaptive.",
        ),
        || RSS_TARGET_BYTES.load(Relaxed),
    );
    let _gauge: ComputedUIntGauge = registry.register_computed_gauge(
        metric!(
            name: "mz_column_pool_adaptive_heap_bytes",
            help: "The heap bytes outside the buffer pool that the adaptive budget last read, 0 while the budget is static.",
        ),
        || HEAP_BYTES.load(Relaxed),
    );
    let _gauge: ComputedUIntGauge = registry.register_computed_gauge(
        metric!(
            name: "mz_column_pool_adaptive_shed_bytes_per_second",
            help: "The rate the adaptive budget last assumed the buffer pool evicts at, measured while its spill threads are saturated, 0 while the budget is static.",
        ),
        || SHED_BYTES_PER_SEC.load(Relaxed),
    );
    heap_growth_gauges(registry);
}

/// Registers the adaptive budget's heap-growth histogram as one computed
/// gauge per bucket, like [`read_latency_gauges`]. Each 10 s period counts
/// once, under the largest rise of the heap over any 10 s span that ended in
/// it. Bucket `i` below the last holds rises of at most `64 MiB << i`.
fn heap_growth_gauges(registry: &MetricsRegistry) {
    use crate::pool_config::adaptive::{HEAP_GROWTH, HEAP_GROWTH_BUCKETS};
    use std::sync::atomic::Ordering::Relaxed;
    const BOUNDS: [&str; HEAP_GROWTH_BUCKETS] = [
        "67108864",
        "134217728",
        "268435456",
        "536870912",
        "1073741824",
        "2147483648",
        "4294967296",
        "8589934592",
        "17179869184",
        "34359738368",
        "68719476736",
        "+Inf",
    ];
    for (bucket, le) in BOUNDS.into_iter().enumerate() {
        let _gauge: ComputedUIntGauge = registry.register_computed_gauge(
            metric!(
                name: "mz_column_pool_adaptive_heap_growth_bucket",
                help: "Cumulative count of 10 s periods, while the adaptive budget runs, whose largest rise of the heap over any 10 s span was at most `le` bytes.",
                const_labels: {"le" => le}
            ),
            move || HEAP_GROWTH[..=bucket].iter().map(|c| c.load(Relaxed)).sum(),
        );
    }
}

/// Registers one computed gauge over a [`mz_ore::pool::PoolStats`] field.
/// Peeks at the process-wide pool at scrape time. Reports zero until something
/// initializes the pool, or if its reservation failed.
fn gauge(
    registry: &MetricsRegistry,
    opts: MakeCollectorOpts,
    field: impl Fn(&mz_ore::pool::PoolStats) -> u64 + Send + Sync + 'static,
) {
    let _gauge: ComputedUIntGauge = registry.register_computed_gauge(opts, move || {
        crate::pool_config::global_pool_peek()
            .map(|pool| field(&pool.stats()))
            .unwrap_or(0)
    });
}

/// Registers the file store's read-latency histogram as one computed gauge
/// per bucket, since the registry has no computed histogram. Each gauge
/// carries an `le` label, the bucket's upper bound in seconds, and counts the
/// reads under that bound, so the series aggregate like the buckets of a
/// Prometheus histogram. Bucket `i` below the last holds reads under
/// `32 µs << i`, and the last bucket is `+Inf`.
fn read_latency_gauges(registry: &MetricsRegistry) {
    const BOUNDS: [&str; READ_LATENCY_BUCKETS] = [
        "0.000032", "0.000064", "0.000128", "0.000256", "0.000512", "0.001024", "0.002048",
        "0.004096", "0.008192", "0.016384", "0.032768", "0.065536", "+Inf",
    ];
    for (bucket, le) in BOUNDS.into_iter().enumerate() {
        let _gauge: ComputedUIntGauge = registry.register_computed_gauge(
            metric!(
                name: "mz_column_pool_extent_file_read_latency_bucket",
                help: "Cumulative count of file store reads that took less than `le` seconds.",
                const_labels: {"le" => le}
            ),
            move || {
                crate::pool_config::global_pool_peek()
                    .map(|pool| {
                        pool.stats().extent_file_read_latency[..=bucket]
                            .iter()
                            .sum()
                    })
                    .unwrap_or(0)
            },
        );
    }
}

/// Registers the extent traffic split by the chunk's depth band, one gauge per
/// band and direction. The `depth_band` label is the band's depth, and the
/// last band, labeled with a `+`, holds every deeper chunk.
fn band_gauges(registry: &MetricsRegistry) {
    const LABELS: [&str; DEPTH_BANDS] = ["0", "1", "2", "3+"];
    for (band, label) in LABELS.into_iter().enumerate() {
        gauge(
            registry,
            metric!(
                name: "mz_column_pool_band_extent_bytes_written_total",
                help: "Compressed bytes written into extents by chunks of the labeled depth band.",
                const_labels: {"depth_band" => label}
            ),
            move |s| s.extent_bytes_written_by_band[band],
        );
        gauge(
            registry,
            metric!(
                name: "mz_column_pool_band_extent_bytes_read_total",
                help: "Compressed bytes of extents read back while their chunk was evicted, by the chunk's depth band.",
                const_labels: {"depth_band" => label}
            ),
            move |s| s.extent_bytes_read_by_band[band],
        );
    }
}

/// Registers `mz_column_pool_backend`, one gauge per backend kind that reads
/// 1 for the kind the pool runs on and 0 otherwise, including before the pool
/// exists.
fn backend_gauges(registry: &MetricsRegistry) {
    let kinds = [
        ("swap", BackendKind::Swap),
        ("file_direct", BackendKind::FileDirect),
        ("file_buffered", BackendKind::FileBuffered),
    ];
    for (label, kind) in kinds {
        let _gauge: ComputedUIntGauge = registry.register_computed_gauge(
            metric!(
                name: "mz_column_pool_backend",
                help: "The extent store the buffer pool runs on: 1 for the labeled backend, 0 for the others.",
                const_labels: {"backend" => label}
            ),
            move || {
                let active = crate::pool_config::global_pool_peek()
                    .is_some_and(|pool| pool.backend_kind() == kind);
                u64::from(active)
            },
        );
    }
}
