// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Dyncfgs used by the compute layer.

use std::time::Duration;

use mz_dyncfg::{Config, ConfigSet, ParameterScope};

/// Whether rendering should collapse error multiplicities to one where it arranges errors.
///
/// Error semantics depend only on whether an error is present, so its multiplicity carries no
/// information a consumer reads. Left uncollapsed, a shared collection contributes its errors once
/// per plan path that reads it, and because those factors apply again at each level of sharing they
/// compound multiplicatively until the `Diff` overflows.
///
/// Governs sharing within a dataflow only. Sharing across objects is bounded unconditionally, by
/// normalizing at every boundary another dataflow can read, so what this flag decides is never
/// durable state and two replicas rendering under different values still write the same thing.
/// Environment-scoped for now because nothing needs finer granularity, not because finer would be
/// unsafe.
pub const ENABLE_ERROR_DISTINCT: Config<bool> = Config::new(
    "enable_compute_error_distinct",
    true,
    "Whether compute rendering should collapse error multiplicities to one where it arranges \
     errors.",
    ParameterScope::Environment,
);

/// Use the chunked merge batcher code path at arrange sites. When `true`,
/// arrange operators batch through `ChunkBatcher` over
/// `ColumnChunk` (in `mz_timely_util::columnar::chunk`) and build batches
/// with `RowRowColPagedBuilder` (in `mz_row_spine`) behind
/// `UnchunkBuilder`: columnar-native chains whose bodies the process buffer
/// pool can spill (gated by [`ENABLE_COLUMN_PAGED_BATCHER_SPILL`]). Read at
/// operator construction time. Flips take effect on dataflows created after
/// the change.
///
/// Takes precedence over [`ENABLE_COLUMNAR_MERGE_BATCHER`]: both select
/// columnar chains, and this one additionally makes them spillable. With
/// both `false` the arrange sites use the columnation `Col2ValBatcher` /
/// `RowRowBuilder` path. See
/// `mz_compute::extensions::arrange::ArrangementBatcher` for the resolution.
///
/// Disabled by default while the new path is stabilizing.
/// `DifferentialJoinHydration*` feature-benchmark scenarios opt in
/// explicitly so the spill path is measured.
pub const ENABLE_COLUMN_PAGED_BATCHER: Config<bool> = Config::new(
    "enable_column_paged_batcher",
    false,
    "Use the columnar-native chunked merge batcher at arrange sites, whose chunk bodies the \
     process buffer pool can spill. Takes precedence over enable_columnar_merge_batcher; \
     with both false, arranges use the columnation `Col2ValBatcher` / `RowRowBuilder` path.",
    ParameterScope::Replica,
);

/// Use the resident columnar merge batcher at arrange sites. When `true`,
/// arrange operators use `Col2ValColBatcher` (in `mz_timely_util::columnar`)
/// and `RowRowColPagedBuilder` (in `mz_row_spine`): the same `Column` chains
/// and the same builder as the chunked arm, merged by `ColumnMerger` with
/// no spill budget. When `false` (the default), the arrange sites
/// use the columnation `Col2ValBatcher` / `RowRowBuilder` path. Read at
/// operator construction time. Flips take effect on dataflows created after
/// the change.
///
/// This is the columnation-versus-columnar axis on its own, so the two paths
/// can be compared without spilling in the measurement. It is ignored while
/// [`ENABLE_COLUMN_PAGED_BATCHER`] is `true`.
pub const ENABLE_COLUMNAR_MERGE_BATCHER: Config<bool> = Config::new(
    "enable_columnar_merge_batcher",
    false,
    "Use the resident columnar merge batcher at arrange sites, instead of the columnation \
     one. Ignored when enable_column_paged_batcher is true.",
    ParameterScope::Replica,
);

/// Store the accumulable reduce's accumulators in columnar form.
///
/// The accumulable reduce keeps one accumulator per aggregate in the diff of its
/// input arrangement. When `true`, that arrangement holds its diffs in a columnar
/// container, which lays the accumulators out by variant so each pays only for its
/// own fields. When `false`, the diffs live in a columnation stack at the width of
/// the largest variant. The default is `true`. Read at operator construction time,
/// so flips take effect on dataflows created after the change.
pub const ENABLE_COLUMNAR_ACCUMULABLE_DIFF: Config<bool> = Config::new(
    "enable_columnar_accumulable_diff",
    true,
    "Store the accumulable reduce's accumulators in a columnar arrangement diff, laid out by \
     variant, instead of a columnation stack of fixed-width accumulator enums.",
    ParameterScope::Replica,
);

/// Allow chunk bodies to spill to the process buffer pool under memory
/// pressure. Sets the compute chunk spill gate
/// (`mz_timely_util::columnar::chunk::ComputeSpill`), which every compute
/// chunk batcher reads. With the gate clear every compute chunk stays
/// resident regardless of budget.
///
/// This flag (or the storage-side `enable_upsert_paged_spill`, or
/// [`ENABLE_CORRECTION_V2_SPILL`]) also gates installation of the process
/// buffer pool (`mz_ore::pool`): the first configuration tick with any of
/// these gates on reserves the pool's virtual
/// address space and spawns its spill threads. Turning the gates back off
/// stops retuning but does not tear the installed pool down.
///
/// Off by default, even when the batcher path itself is on, so the
/// no-pressure case stays a pure resident operation. Tune the budget via
/// [`COLUMN_PAGED_BATCHER_BUDGET_FRACTION`].
pub const ENABLE_COLUMN_PAGED_BATCHER_SPILL: Config<bool> = Config::new(
    "enable_column_paged_batcher_spill",
    false,
    "Allow chunk bodies to spill to the process buffer pool under memory pressure. Only \
     meaningful for arrange sites when `enable_column_paged_batcher = true`.",
    ParameterScope::Replica,
);

/// Whether the buffer pool may use the scratch directory as its extent
/// store. Takes effect only at pool installation, see `apply_pool_config` in
/// `mz_timely_util::pool_config`.
pub const ENABLE_COLUMN_PAGED_BATCHER_FILE_EXTENTS: Config<bool> = Config::new(
    "enable_column_paged_batcher_file_extents",
    false,
    "Use the scratch directory as the buffer pool's extent store when one exists. \
     Read once at pool installation.",
    ParameterScope::Replica,
);

/// How often the buffer pool's spill threads release free extent slots of
/// the file store back to the filesystem. The default follows
/// [`LGALLOC_BACKGROUND_INTERVAL`].
pub const COLUMN_PAGED_BATCHER_FILE_RELEASE_INTERVAL: Config<Duration> = Config::new(
    "column_paged_batcher_file_release_interval",
    Duration::from_secs(1),
    "Interval at which the buffer pool releases free file store slots to the filesystem. \
     Zero disables the release.",
    ParameterScope::Replica,
);

/// The most bytes of free file store slots the buffer pool releases per
/// extent class and [`COLUMN_PAGED_BATCHER_FILE_RELEASE_INTERVAL`]. Zero
/// disables the release, so the store keeps freed slots allocated until an
/// allocation needs their room. The default follows
/// [`LGALLOC_SLOW_CLEAR_BYTES`].
pub const COLUMN_PAGED_BATCHER_FILE_RELEASE_BYTES: Config<usize> = Config::new(
    "column_paged_batcher_file_release_bytes",
    128 << 20,
    "Bytes of free file store slots the buffer pool releases per extent class and interval. \
     Zero disables the release.",
    ParameterScope::Replica,
);

/// The youngest chunk generation whose spilled bodies are compressed.
///
/// A chunk at generational depth `d` is rewritten with frequency
/// proportional to `2^-d` under geometric merging, so compressing shallow
/// generations buys pool bytes back for only a short stay at a guaranteed
/// near-term codec round-trip. Generations below the floor spill under the
/// identity codec: fully budgeted and backed, with encode and decode
/// reduced to copies. The default exempts only fresh (depth 0) chunks. A
/// chunk that outlives a merge untouched ages a generation regardless, and
/// an identity-coded body at or past the floor is re-spilled compressed at
/// its next survival, so key-disjoint input cannot hold its backlog
/// uncompressed indefinitely. Lowering this at runtime therefore migrates
/// bodies that already spilled, rather than applying only to new ones.
/// `0` compresses every spilled body.
pub const COLUMN_CHUNK_COMPRESS_MIN_DEPTH: Config<u32> = Config::new(
    "column_chunk_compress_min_depth",
    1,
    "The youngest chunk generation whose spilled bodies are lz4-compressed in the buffer \
     pool; younger generations store uncompressed. 0 compresses every spilled body.",
    ParameterScope::Replica,
);

/// Resident-bytes budget fraction for chunk spilling. The buffer pool
/// (`mz_ore::pool`) multiplies it against physical RAM, since a resident
/// budget must derive from memory that can be resident and the announced
/// limit includes swap on swap-provisioned nodes.
///
/// The default of `0.20` is the budget the chunked upsert-v2 stash ran with
/// in production on swap-provisioned replicas. Set lower to spill more
/// aggressively under pressure. The computed budget is floored at 128 MiB so
/// the no-pressure case doesn't page per chunk. Ignored while every spill
/// gate ([`ENABLE_COLUMN_PAGED_BATCHER_SPILL`], [`ENABLE_CORRECTION_V2_SPILL`],
/// and storage's `enable_upsert_paged_spill`) is off.
pub const COLUMN_PAGED_BATCHER_BUDGET_FRACTION: Config<f64> = Config::new(
    "column_paged_batcher_budget_fraction",
    0.2,
    "Budget fraction for chunk spilling: the buffer pool multiplies it against physical \
     RAM. Total pool budget = max(ram * fraction, 128 MiB).",
    ParameterScope::Replica,
);

/// Buffer-pool spill threads performing eviction I/O (lz4 compression plus
/// the synchronous-reclaim `MADV_PAGEOUT`) off the threads that trip the
/// budget, as a fraction of the process's timely workers, rounded down to a
/// power of two (`mz_timely_util::pool_config::spill_threads_for_workers`).
/// Any positive fraction spawns at least one thread. Zero evicts inline on the
/// calling thread, which measurably convoys workers behind eviction I/O at
/// hydration eviction rates.
///
/// The default of `0.5` gives 1 thread below 4 workers, then 2, 4, 8 and 16
/// threads from 4, 8, 16 and 32 workers. These are the per-size counts
/// production ran the chunked upsert-v2 stash with. Hydration sweeps on a
/// 62-worker replica convoyed all workers at 2 and 4 threads.
///
/// Thread spawning is once per process: raising the value later has no effect
/// beyond re-enabling, and lowering it to zero falls back to inline eviction
/// while spawned threads idle.
pub const COLUMN_PAGED_BATCHER_SPILL_WORKER_FRACTION: Config<f64> = Config::new(
    "column_paged_batcher_spill_worker_fraction",
    0.5,
    "Buffer-pool spill threads for off-worker eviction I/O, as a fraction of the process's \
     timely workers, rounded down to a power of two and at least 1; 0 evicts inline on the \
     caller.",
    ParameterScope::Replica,
);

/// Eagerly compress unbacked buffer-pool chunks to `BackedResident` on idle
/// spill threads (write-behind). The chunk stays readable in its slot while
/// a compressed extent accumulates on the swap device, so budget-driven
/// eviction becomes a pure page release instead of a compression. Trades
/// background CPU (compression of chunks that may die before pressure
/// reaches them) for near-free pressure response.
pub const COLUMN_PAGED_BATCHER_EAGER_BACKING: Config<bool> = Config::new(
    "column_paged_batcher_eager_backing",
    false,
    "Eagerly compress buffer-pool chunks to compressed-but-resident on idle spill threads, so \
     budget-driven eviction is a pure page release. Only meaningful with spill workers.",
    ParameterScope::Replica,
);

/// Ceiling on the buffer pool's total RSS, as a fraction of *physical RAM*
/// (never the announced limit, which includes swap on swap-provisioned
/// nodes). The compressed-but-resident extent tier is the headroom above the
/// slot budget and warm cap: chunks evicted from the budget stay in RAM
/// compressed (~5.6x denser; reads decompress without faulting) until this
/// ceiling forces the oldest extents out to the swap device via
/// `MADV_PAGEOUT`. Zero collapses the tier: extents page out as soon as
/// they are written.
///
/// With the 0.20 budget default this leaves at most 5% of RAM, less the warm
/// cap, for the compressed tier, so most budget evictions page out to the
/// swap device promptly. Three quarters of RAM stay available for everything
/// else in the process.
pub const COLUMN_PAGED_BATCHER_POOL_RSS_TARGET_FRACTION: Config<f64> = Config::new(
    "column_paged_batcher_pool_rss_target_fraction",
    0.25,
    "Ceiling on the buffer pool's total RSS as a fraction of physical RAM; the headroom above \
     the slot budget holds compressed-but-resident extents. Zero pages extents out immediately.",
    ParameterScope::Replica,
);

/// Let the buffer pool's budget and RSS target grow into the heap's headroom.
///
/// A fixed budget has to leave room for arrangements, which the pool cannot
/// see, so a spill consumer whose data would fit in RAM evicts anyway. With
/// this on, the pool's RSS target follows
/// [`COLUMN_PAGED_BATCHER_ADAPTIVE_TARGET_FRACTION`] of RAM less the heap the
/// allocator reports, capped at [`COLUMN_PAGED_BATCHER_ADAPTIVE_CEILING_FRACTION`].
/// [`COLUMN_PAGED_BATCHER_BUDGET_FRACTION`] and
/// [`COLUMN_PAGED_BATCHER_POOL_RSS_TARGET_FRACTION`] become floors. Builds
/// without jemalloc report no heap and stay at the floors.
pub const COLUMN_PAGED_BATCHER_ADAPTIVE_BUDGET: Config<bool> = Config::new(
    "column_paged_batcher_adaptive_budget",
    false,
    "Let the buffer pool's budget grow into the heap's headroom, with the configured budget and \
     RSS target as floors.",
    ParameterScope::Replica,
);

/// Share of physical RAM the heap and the buffer pool together may keep
/// resident under [`COLUMN_PAGED_BATCHER_ADAPTIVE_BUDGET`]. The rest is margin
/// for memory neither reports, and for heap growth between readings.
pub const COLUMN_PAGED_BATCHER_ADAPTIVE_TARGET_FRACTION: Config<f64> = Config::new(
    "column_paged_batcher_adaptive_target_fraction",
    0.8,
    "With the adaptive pool budget, the share of physical RAM the heap and the buffer pool \
     together may keep resident.",
    ParameterScope::Replica,
);

/// Largest share of physical RAM the buffer pool's RSS target may grow to
/// under [`COLUMN_PAGED_BATCHER_ADAPTIVE_BUDGET`].
pub const COLUMN_PAGED_BATCHER_ADAPTIVE_CEILING_FRACTION: Config<f64> = Config::new(
    "column_paged_batcher_adaptive_ceiling_fraction",
    0.6,
    "With the adaptive pool budget, the largest share of physical RAM the buffer pool's RSS \
     target may grow to.",
    ParameterScope::Replica,
);

/// Under [`COLUMN_PAGED_BATCHER_ADAPTIVE_BUDGET`], the time the buffer pool
/// may take to evict the memory it holds above its configured RSS target. The
/// pool never grows past what its spill threads can evict in this window.
pub const COLUMN_PAGED_BATCHER_ADAPTIVE_SHED_WINDOW: Config<Duration> = Config::new(
    "column_paged_batcher_adaptive_shed_window",
    Duration::from_secs(30),
    "With the adaptive pool budget, the time the buffer pool may take to evict the memory it \
     holds above its configured RSS target.",
    ParameterScope::Replica,
);

/// Under [`COLUMN_PAGED_BATCHER_ADAPTIVE_BUDGET`], how far ahead the buffer
/// pool holds back room for a growing heap, at the heap's current rate of
/// growth. Zero holds back nothing.
pub const COLUMN_PAGED_BATCHER_ADAPTIVE_GROWTH_LOOKAHEAD: Config<Duration> = Config::new(
    "column_paged_batcher_adaptive_growth_lookahead",
    Duration::ZERO,
    "With the adaptive pool budget, how far ahead the buffer pool holds back room for a growing \
     heap, at the heap's current rate of growth.",
    ParameterScope::Replica,
);

/// Whether rendering should use `mz_join_core` rather than DD's `JoinCore::join_core`.
pub const ENABLE_MZ_JOIN_CORE: Config<bool> = Config::new(
    "enable_mz_join_core",
    true,
    "Whether compute should use `mz_join_core` rather than DD's `JoinCore::join_core` to render \
     linear joins.",
    ParameterScope::Environment,
);

/// Use sync Timely operators with Tokio tasks for the MV sink.
pub const ENABLE_SYNC_MV_SINK: Config<bool> = Config::new(
    "enable_compute_sync_mv_sink",
    false,
    "Use sync Timely operators with Tokio tasks for the MV sink.",
    ParameterScope::Environment,
);

/// The size of a worker's updates for one batch interval below which the MV sink coalesces them
/// with the other workers in its process into a single shared batch. Past it, the worker writes
/// its own batch. Zero disables sharing.
pub const MV_SINK_SHARED_BATCH_MAX_BYTES: Config<usize> = Config::new(
    "compute_mv_sink_shared_batch_max_bytes",
    1024 * 1024,
    "The size of a worker's updates for one batch interval below which the MV sink coalesces \
     them into a batch shared by the workers in one process. Zero disables sharing.",
    ParameterScope::Environment,
);

/// Whether rendering should use the new MV sink correction buffer implementation.
pub const ENABLE_CORRECTION_V2: Config<bool> = Config::new(
    "enable_compute_correction_v2",
    true,
    "Whether compute should use the new MV sink correction buffer implementation.",
    ParameterScope::Environment,
);

/// The size factor of subsequent chains in the correction V2 buffer.
pub const CORRECTION_V2_CHAIN_PROPORTIONALITY: Config<f64> = Config::new(
    "compute_correction_v2_chain_proportionality",
    3.0,
    "The size factor of subsequent chains in the correction V2 buffer.",
    ParameterScope::Replica,
);

/// The byte size of the correction V2 buffer's staging area.
pub const CORRECTION_V2_CHUNK_SIZE: Config<usize> = Config::new(
    "compute_correction_v2_chunk_size",
    2 * 1024 * 1024,
    "The byte size of the staging area in the correction V2 buffer, heap bytes of the staged \
     updates included, which sets how much it accumulates before minting a chain (the name \
     predates that meaning; chunk bodies themselves are fixed at the columnar ship size).",
    ParameterScope::Replica,
);

/// Allow the correction V2 buffer's chunk bodies to spill to the process
/// buffer pool under memory pressure.
///
/// A gate of its own, so enabling the arrange or upsert spill flags does not
/// move the MV sinks' memory behavior. Turning it on also installs the pool,
/// budgeted by [`COLUMN_PAGED_BATCHER_BUDGET_FRACTION`]. Takes effect for
/// chunks minted after the next configuration tick.
pub const ENABLE_CORRECTION_V2_SPILL: Config<bool> = Config::new(
    "enable_compute_correction_v2_spill",
    false,
    "Allow the MV sink correction V2 buffer's chunk bodies to spill to the process buffer pool \
     under memory pressure.",
    ParameterScope::Replica,
);

/// The youngest correction V2 chunk generation whose spilled bodies are
/// lz4-compressed in the buffer pool. MV sinks take it in place of
/// [`COLUMN_CHUNK_COMPRESS_MIN_DEPTH`], so tuning one leaves the other's
/// consumers alone. Applies to chunks minted after the next configuration tick.
///
/// Compression trades CPU for pool bytes, and that trade differs by replica.
/// Hydrating an MV over `SELECT * FROM lineitem` (TPC-H SF30) on a 2-worker
/// replica whose memory nearly fit the correction buffer took 714 s at depth 1
/// and 533 s with compression off, the uncompressed run peaking 4.5 GiB higher
/// in RSS. Larger replicas were not measured.
pub const CORRECTION_V2_COMPRESS_MIN_DEPTH: Config<u32> = Config::new(
    "compute_correction_v2_compress_min_depth",
    1,
    "The youngest MV sink correction chunk generation whose spilled bodies are \
     lz4-compressed in the buffer pool; younger generations store uncompressed. \
     0 compresses every spilled body.",
    ParameterScope::Replica,
);

/// The summary to apply to the frontier in temporal bucketing in compute.
pub const TEMPORAL_BUCKETING_SUMMARY: Config<Duration> = Config::new(
    "compute_temporal_bucketing_summary",
    Duration::from_secs(2),
    "The summary to apply to frontiers in temporal bucketing in compute.",
    ParameterScope::Environment,
);

/// The yielding behavior with which linear joins should be rendered.
pub const LINEAR_JOIN_YIELDING: Config<&str> = Config::new(
    "linear_join_yielding",
    "work:1000000,time:100",
    "The yielding behavior compute rendering should apply for linear join operators. Either \
     'work:<amount>' or 'time:<milliseconds>' or 'work:<amount>,time:<milliseconds>'. Note \
     that omitting one of 'work' or 'time' will entirely disable join yielding by time or \
     work, respectively, rather than falling back to some default.",
    ParameterScope::Replica,
);

/// Enable lgalloc.
pub const ENABLE_LGALLOC: Config<bool> = Config::new(
    "enable_lgalloc",
    true,
    "Enable lgalloc.",
    ParameterScope::Replica,
);

/// Enable lgalloc's eager memory return/reclamation feature.
pub const ENABLE_LGALLOC_EAGER_RECLAMATION: Config<bool> = Config::new(
    "enable_lgalloc_eager_reclamation",
    true,
    "Enable lgalloc's eager return behavior.",
    ParameterScope::Replica,
);

/// The interval at which the background thread wakes.
pub const LGALLOC_BACKGROUND_INTERVAL: Config<Duration> = Config::new(
    "lgalloc_background_interval",
    Duration::from_secs(1),
    "Scheduling interval for lgalloc's background worker.",
    ParameterScope::Replica,
);

/// Enable lgalloc's eager memory return/reclamation feature.
pub const LGALLOC_FILE_GROWTH_DAMPENER: Config<usize> = Config::new(
    "lgalloc_file_growth_dampener",
    2,
    "Lgalloc's file growth dampener parameter.",
    ParameterScope::Replica,
);

/// Enable lgalloc's eager memory return/reclamation feature.
pub const LGALLOC_LOCAL_BUFFER_BYTES: Config<usize> = Config::new(
    "lgalloc_local_buffer_bytes",
    64 << 20,
    "Lgalloc's local buffer bytes parameter.",
    ParameterScope::Replica,
);

/// The bytes to reclaim (slow path) per size class, for each background thread activation.
pub const LGALLOC_SLOW_CLEAR_BYTES: Config<usize> = Config::new(
    "lgalloc_slow_clear_bytes",
    128 << 20,
    "Clear byte size per size class for every invocation",
    ParameterScope::Replica,
);

/// Interval to run the memory limiter. A zero duration disables the limiter.
pub const MEMORY_LIMITER_INTERVAL: Config<Duration> = Config::new(
    "memory_limiter_interval",
    Duration::from_secs(10),
    "Interval to run the memory limiter. A zero duration disables the limiter.",
    ParameterScope::Replica,
);

/// Bias to the memory limiter usage factor.
pub const MEMORY_LIMITER_USAGE_BIAS: Config<f64> = Config::new(
    "memory_limiter_usage_bias",
    1.,
    "Multiplicative bias to the memory limiter's limit.",
    ParameterScope::Replica,
);

/// Burst factor to memory limit.
pub const MEMORY_LIMITER_BURST_FACTOR: Config<f64> = Config::new(
    "memory_limiter_burst_factor",
    0.,
    "Multiplicative burst factor to the memory limiter's limit.",
    ParameterScope::Replica,
);

/// Enable lgalloc for columnation.
pub const ENABLE_COLUMNATION_LGALLOC: Config<bool> = Config::new(
    "enable_columnation_lgalloc",
    true,
    "Enable allocating regions from lgalloc.",
    ParameterScope::Replica,
);

/// The interval at which the compute server performs maintenance tasks.
pub const COMPUTE_SERVER_MAINTENANCE_INTERVAL: Config<Duration> = Config::new(
    "compute_server_maintenance_interval",
    Duration::from_millis(10),
    "The interval at which the compute server performs maintenance tasks. Zero enables maintenance on every iteration.",
    ParameterScope::Replica,
);

/// Maximum number of in-flight bytes emitted by persist_sources feeding dataflows.
pub const DATAFLOW_MAX_INFLIGHT_BYTES: Config<Option<usize>> = Config::new(
    "compute_dataflow_max_inflight_bytes",
    None,
    "The maximum number of in-flight bytes emitted by persist_sources feeding \
     compute dataflows in non-cc clusters.",
    ParameterScope::Replica,
);

/// The "physical backpressure" of `compute_dataflow_max_inflight_bytes_cc` has
/// been replaced in cc replicas by persist lgalloc and we intend to remove it
/// once everything has switched to cc. In the meantime, this is a CYA to turn
/// it back on if absolutely necessary.
pub const DATAFLOW_MAX_INFLIGHT_BYTES_CC: Config<Option<usize>> = Config::new(
    "compute_dataflow_max_inflight_bytes_cc",
    None,
    "The maximum number of in-flight bytes emitted by persist_sources feeding \
     compute dataflows in cc clusters.",
    ParameterScope::Replica,
);

/// The term `n` in the growth rate `1 + 1/(n + 1)` for `ConsolidatingVec`.
/// The smallest value `0` corresponds to the greatest allowed growth, of doubling.
pub const CONSOLIDATING_VEC_GROWTH_DAMPENER: Config<usize> = Config::new(
    "consolidating_vec_growth_dampener",
    1,
    "Dampener in growth rate for consolidating vector size",
    ParameterScope::Replica,
);

/// The number of dataflows that may hydrate concurrently.
///
/// Enforced in `environmentd`, by the controller's per-replica hydration
/// interceptor withholding `Schedule` commands, rather than by the replica. The
/// interceptor resolves it from the configuration commands it observes, which
/// are already specialized for its replica, so the limit still follows the
/// replica's scoped override.
pub const HYDRATION_CONCURRENCY: Config<usize> = Config::new(
    "compute_hydration_concurrency",
    4,
    "Controls how many compute dataflows may hydrate concurrently.",
    ParameterScope::Replica,
);

/// See `src/storage-operators/src/s3_oneshot_sink/parquet.rs` for more details.
pub const COPY_TO_S3_PARQUET_ROW_GROUP_FILE_RATIO: Config<usize> = Config::new(
    "copy_to_s3_parquet_row_group_file_ratio",
    20,
    "The ratio (defined as a percentage) of row-group size to max-file-size. \
        Must be <= 100.",
    ParameterScope::Environment,
);

/// See `src/storage-operators/src/s3_oneshot_sink/parquet.rs` for more details.
pub const COPY_TO_S3_ARROW_BUILDER_BUFFER_RATIO: Config<usize> = Config::new(
    "copy_to_s3_arrow_builder_buffer_ratio",
    150,
    "The ratio (defined as a percentage) of arrow-builder size to row-group size. \
        Must be >= 100.",
    ParameterScope::Environment,
);

/// The size of each part in the multi-part upload to use when uploading files to S3.
pub const COPY_TO_S3_MULTIPART_PART_SIZE_BYTES: Config<usize> = Config::new(
    "copy_to_s3_multipart_part_size_bytes",
    1024 * 1024 * 8,
    "The size of each part in a multipart upload to S3.",
    ParameterScope::Environment,
);

/// Main switch to enable or disable replica expiration.
///
/// Changes affect existing replicas only after restart.
///
/// The env-wide kill switch for the feature, read in `environmentd` when
/// specializing `CreateInstance` for a replica. [`COMPUTE_REPLICA_EXPIRATION_OFFSET`]
/// is the replica-scoped half of the pair.
pub const ENABLE_COMPUTE_REPLICA_EXPIRATION: Config<bool> = Config::new(
    "enable_compute_replica_expiration",
    true,
    "Main switch to disable replica expiration.",
    ParameterScope::Environment,
);

/// The maximum lifetime of a replica configured as an offset to the replica start time.
/// Used in temporal filters to drop diffs generated at timestamps beyond the expiration time.
///
/// A zero duration implies no expiration. Changing this value does not affect existing replicas,
/// even when they are restarted.
pub const COMPUTE_REPLICA_EXPIRATION_OFFSET: Config<Duration> = Config::new(
    "compute_replica_expiration_offset",
    Duration::ZERO,
    "The expiration time offset for replicas. Zero disables expiration.",
    ParameterScope::Replica,
);

/// When enabled, applies the column demands from a MapFilterProject onto the RelationDesc used to
/// read out of Persist. This allows Persist to prune unneeded columns as a performance
/// optimization.
pub const COMPUTE_APPLY_COLUMN_DEMANDS: Config<bool> = Config::new(
    "compute_apply_column_demands",
    true,
    "When enabled, passes applys column demands to the RelationDesc used to read out of Persist.",
    ParameterScope::Environment,
);

/// The amount of output the flat-map operator produces before yielding. Set to a high value to
/// avoid yielding, or to a low value to yield frequently.
pub const COMPUTE_FLAT_MAP_FUEL: Config<usize> = Config::new(
    "compute_flat_map_fuel",
    1_000_000,
    "The amount of output the flat-map operator produces before yielding.",
    ParameterScope::Replica,
);

/// Whether to apply logical backpressure in compute dataflows.
pub const ENABLE_COMPUTE_LOGICAL_BACKPRESSURE: Config<bool> = Config::new(
    "enable_compute_logical_backpressure",
    false,
    "When enabled, compute dataflows will apply logical backpressure.",
    ParameterScope::Replica,
);

/// Maximal number of capabilities retained by the logical backpressure operator.
///
/// Selecting this value is subtle. If it's too small, it'll diminish the effectiveness of the
/// logical backpressure operators. If it's too big, we can slow down hydration and cause state
/// in the operator's implementation to build up.
///
/// The default value represents a compromise between these two extremes. We retain some metrics
/// for 30 days, and the metrics update every minute. The default is exactly this number.
pub const COMPUTE_LOGICAL_BACKPRESSURE_MAX_RETAINED_CAPABILITIES: Config<Option<usize>> =
    Config::new(
        "compute_logical_backpressure_max_retained_capabilities",
        Some(30 * 24 * 60),
        "The maximum number of capabilities retained by the logical backpressure operator.",
        ParameterScope::Replica,
    );

/// The slack to round observed timestamps up to.
///
/// The default corresponds to Mz's default tick interval, but does not need to do so. Ideally,
/// it is not smaller than the tick interval, but it can be larger.
pub const COMPUTE_LOGICAL_BACKPRESSURE_INFLIGHT_SLACK: Config<Duration> = Config::new(
    "compute_logical_backpressure_inflight_slack",
    Duration::from_secs(1),
    "Round observed timestamps to slack.",
    ParameterScope::Replica,
);

/// Enable per-column dictionary compression for row containers in arrangements.
///
/// The `_alpha` suffix is load-bearing: this feature is not yet considered
/// production-ready, and the name is meant to make that unmissable at the
/// `ALTER SYSTEM SET` call site rather than relying on out-of-band warnings.
///
/// Disposition: added 2026-06-09; solicit feedback for one month and remove in
/// the absence of a positive response.
pub const ENABLE_ARRANGEMENT_DICTIONARY_COMPRESSION_ALPHA: Config<bool> = Config::new(
    "enable_arrangement_dictionary_compression_alpha",
    true,
    "Enable arrangement dictionary compression (alpha; not yet production-ready).",
    ParameterScope::Replica,
);

/// Whether to enable the peek response stash, for sending back large peek
/// responses. The response stash will only be used for results that exceed
/// `compute_peek_response_stash_threshold_bytes`.
pub const ENABLE_PEEK_RESPONSE_STASH: Config<bool> = Config::new(
    "enable_compute_peek_response_stash",
    true,
    "Whether to enable the peek response stash, for sending back large peek responses. Will only be used for results that exceed compute_peek_response_stash_threshold_bytes.",
    ParameterScope::Environment,
);

/// The threshold for peek response size above which we should use the peek
/// response stash. Only used if the peek response stash is enabled _and_ if the
/// query is "streamable" (roughly: doesn't have an ORDER BY).
pub const PEEK_RESPONSE_STASH_THRESHOLD_BYTES: Config<usize> = Config::new(
    "compute_peek_response_stash_threshold_bytes",
    1024 * 10, /* 10KB */
    "The threshold above which to use the peek response stash, for sending back large peek responses.",
    ParameterScope::Environment,
);

/// The size at which a peek bound for the stash hands its accumulated rows to the upload, once
/// the first batch at [`PEEK_RESPONSE_STASH_THRESHOLD_BYTES`] has decided that the answer is not
/// an inline one.
///
/// Kept apart from the threshold because they answer different questions: the threshold sizes
/// what an inline answer may hold, this sizes one hand-over. Each hand-over costs a round trip
/// through the blocking pool, and a scan retains up to this much between them.
pub const PEEK_RESPONSE_STASH_BATCH_BYTES: Config<usize> = Config::new(
    "compute_peek_response_stash_batch_bytes",
    1024 * 1024,
    "The size in bytes at which a peek bound for the peek response stash hands its rows to the upload, after the first batch at the stash threshold.",
    ParameterScope::Replica,
);

/// The target number of maximum runs in the batches written to the stash.
///
/// Setting this reasonably low will make it so batches get consolidated/sorted
/// concurrently with data being written. Which will in turn make it so that we
/// have to do less work when reading/consolidating those batches in
/// `environmentd`.
pub const PEEK_RESPONSE_STASH_BATCH_MAX_RUNS: Config<usize> = Config::new(
    "compute_peek_response_stash_batch_max_runs",
    // The lowest possible setting, do as much work as possible on the
    // `clusterd` side.
    2,
    "The target number of maximum runs in the batches written to the stash.",
    ParameterScope::Environment,
);

/// The target size for batches of rows we read out of the peek stash.
pub const PEEK_RESPONSE_STASH_READ_BATCH_SIZE_BYTES: Config<usize> = Config::new(
    "compute_peek_response_stash_read_batch_size_bytes",
    1024 * 1024 * 100, /* 100mb */
    "The target size for batches of rows we read out of the peek stash.",
    ParameterScope::Environment,
);

/// The memory budget for consolidating stashed peek responses in
/// `environmentd`.
pub const PEEK_RESPONSE_STASH_READ_MEMORY_BUDGET_BYTES: Config<usize> = Config::new(
    "compute_peek_response_stash_read_memory_budget_bytes",
    1024 * 1024 * 64, /* 64mb */
    "The memory budget for consolidating stashed peek responses in environmentd.",
    ParameterScope::Environment,
);

/// Whether compute should stop peeks that iterate over too many rows.
pub const ENABLE_PEEK_ROW_ITERATION_LIMIT: Config<bool> = Config::new(
    "enable_compute_peek_row_iteration_limit",
    false,
    "Whether compute should stop peeks that exceed compute_peek_row_iteration_limit.",
    ParameterScope::Environment,
);

/// The maximum number of rows a peek may iterate over on each worker.
///
/// The count spans a peek's whole walk of its arrangement, rows written to the peek stash
/// included, because a peek walks its arrangement once and the count travels with that walk.
pub const PEEK_ROW_ITERATION_LIMIT: Config<usize> = Config::new(
    "compute_peek_row_iteration_limit",
    1000,
    "The maximum number of rows a peek may iterate over on each worker when enable_compute_peek_row_iteration_limit is enabled. The count spans the peek's whole walk, rows written to the peek stash included.",
    ParameterScope::Environment,
);

/// Whether a fast-path index peek may move its walk off the timely worker for latency.
///
/// Off, a peek walks on the worker that owns it until it answers, delaying every other message
/// that worker serves. On, a peek that outruns [`INDEX_PEEK_INLINE_BUDGET`] finishes away from it.
///
/// This gates latency offload only. A peek whose rows outgrow an inline answer is offloaded either
/// way, because the driver that writes to the peek stash is the offloaded one. Off means an ordinary
/// peek runs where it used to, not that none leaves the worker.
pub const ENABLE_INDEX_PEEK_OFFLOAD: Config<bool> = Config::new(
    "enable_compute_index_peek_offload",
    true,
    "Whether a fast-path index peek may move its walk off the timely worker.",
    ParameterScope::Replica,
);

/// How far one peek may walk on the worker before it is offloaded, in consumed cursor positions.
///
/// A peek that exceeds it has been measured expensive, not predicted to be, so a point lookup over
/// a skewed hot key offloads without a special case.
///
/// Counted in cursor positions, not rows returned: the result iterator steps the cursor without
/// returning anything whenever the MFP rejects a row, so a selective filter over a large
/// arrangement would never spend a row-counted budget. No wall-clock component, since under memory
/// pressure a time bound anti-correlates with progress, one major fault consuming a whole slice.
///
/// Zero walks one position, not none: a peek granted no fuel would suspend having walked nowhere
/// and be offloaded for it.
pub const INDEX_PEEK_INLINE_BUDGET: Config<usize> = Config::new(
    "compute_index_peek_inline_budget",
    1024,
    "How far one index peek may walk on the timely worker, in consumed cursor positions, before it is offloaded.",
    ParameterScope::Replica,
);

/// What all peeks together may spend in one worker activation, in consumed cursor positions.
///
/// Every activation visits every pending peek, so a per-peek budget with no aggregate lets N
/// pending peeks cost N times [`INDEX_PEEK_INLINE_BUDGET`] in one pass, unbounded in N. Peeks that
/// get no turn are served first on the next activation.
///
/// Raising the ratio to the inline budget drains a burst in fewer activations, lowering it caps
/// how long one activation withholds the worker.
pub const INDEX_PEEK_ACTIVATION_BUDGET: Config<usize> = Config::new(
    "compute_index_peek_activation_budget",
    8 * 1024,
    "What all index peeks together may spend in one timely worker activation, in consumed cursor positions.",
    ParameterScope::Replica,
);

/// How often an offloaded scan checks for cancellation and re-reads its configuration, in
/// consumed cursor positions.
///
/// At a plausible 100ns to 1us per position this bounds cancellation latency to single-digit
/// milliseconds. Larger than [`INDEX_PEEK_INLINE_BUDGET`] because an offloaded scan is off the
/// worker's critical path, so its slices answer to cancellation latency, not to the worker's
/// availability. A check is a few loads and no hand-off, so a finer granularity costs little.
///
/// An upper bound, not a period: a walk bound for the peek stash suspends once its accumulation
/// crosses `peek_response_stash_threshold_bytes`, by far the smaller trigger at that threshold's
/// default, and unspent fuel is not carried over.
pub const INDEX_PEEK_YIELD_GRANULARITY: Config<usize> = Config::new(
    "compute_index_peek_yield_granularity",
    10000,
    "How often an offloaded index peek scan checks for cancellation, in consumed cursor positions.",
    ParameterScope::Replica,
);

/// How many offloaded index peek scans may run at once, as a fraction of the timely workers a
/// compute runtime runs.
///
/// A fraction so the bound scales with the replica instead of being retuned per size. `1.0` admits
/// one scan per worker, `0.5` one per two workers, and the bound is never below one scan.
///
/// The default admits four per worker because a scan holds its permit while it waits on its
/// peek-stash upload, which is I/O rather than CPU. At one per worker, stash-heavy replicas queued
/// scans behind uploads. At four per worker the wait disappeared with no increase in timely step
/// duration.
///
/// Per compute runtime, not global: a process running a maintenance and an interactive runtime
/// admits it once per runtime.
///
/// This bounds running scans only. Scans that do not fit queue, costing a queue entry holding a
/// suspended scan instead of a thread. Queue depth is a signal to alert on, not a second bound,
/// since capping it would mean failing peeks.
pub const INDEX_PEEK_PERMIT_FRACTION: Config<f64> = Config::new(
    "compute_index_peek_permit_fraction",
    4.0,
    "How many offloaded index peek scans may run at once in one compute runtime, as a fraction of \
     the timely workers it runs. Never below one scan.",
    ParameterScope::Replica,
);

/// The collection interval for the Prometheus metrics introspection source.
///
/// Set to zero to disable scraping and retract any existing data.
pub const COMPUTE_PROMETHEUS_INTROSPECTION_SCRAPE_INTERVAL: Config<Duration> = Config::new(
    "compute_prometheus_introspection_scrape_interval",
    Duration::from_secs(10),
    "The collection interval for the Prometheus metrics introspection source. Set to zero to disable.",
    ParameterScope::Replica,
);

/// If set, skip fetching or processing the snapshot data for subscribes when possible.
///
/// Read twice. At plan time in `environmentd` it gates whether snapshot elision runs at all, and
/// at render time on the replica it gates whether an elided snapshot is honored. The replica-side
/// read only ever puts a snapshot back, never takes one away, so the two reads disagreeing costs
/// work rather than correctness.
///
/// Environment-scoped because the plan-time read has no replica in scope. Making it
/// cluster-coherent instead would need plan-time resolution of cluster overrides for
/// `OptimizerConfig` fields that are not `OptimizerFeatures`, which is the only place cluster
/// overrides are resolved today.
pub const SUBSCRIBE_SNAPSHOT_OPTIMIZATION: Config<bool> = Config::new(
    "compute_subscribe_snapshot_optimization",
    true,
    "If set, skip fetching or processing the snapshot data for subscribes when possible.",
    ParameterScope::Environment,
);

/// Temporary flag to de-risk the rollout of a release-blocker fix.
///
/// TODO: Remove after one, or a couple, releases.
pub const MV_SINK_ADVANCE_PERSIST_FRONTIERS: Config<bool> = Config::new(
    "compute_mv_sink_advance_persist_frontiers",
    true,
    "Whether the MV sink's write operator advances its internal persist frontiers to the as_of.",
    ParameterScope::Environment,
);

/// Whether the MV sink drops its first batch into a new shard from the correction buffer once
/// the append succeeds, and skips that batch's persist feedback.
pub const MV_SINK_ELIDE_FIRST_BATCH_FEEDBACK: Config<bool> = Config::new(
    "compute_mv_sink_elide_first_batch_feedback",
    false,
    "Whether the MV sink drops its first batch into a new shard from the correction buffer \
     once appended, instead of holding it until the persist feedback cancels it.",
    ParameterScope::Replica,
);

/// Adds the full set of all compute `Config`s.
pub fn all_dyncfgs(configs: ConfigSet) -> ConfigSet {
    configs
        .add(&ENABLE_ERROR_DISTINCT)
        .add(&ENABLE_MZ_JOIN_CORE)
        .add(&ENABLE_SYNC_MV_SINK)
        .add(&MV_SINK_SHARED_BATCH_MAX_BYTES)
        .add(&ENABLE_CORRECTION_V2)
        .add(&CORRECTION_V2_CHAIN_PROPORTIONALITY)
        .add(&CORRECTION_V2_CHUNK_SIZE)
        .add(&ENABLE_CORRECTION_V2_SPILL)
        .add(&CORRECTION_V2_COMPRESS_MIN_DEPTH)
        .add(&TEMPORAL_BUCKETING_SUMMARY)
        .add(&LINEAR_JOIN_YIELDING)
        .add(&ENABLE_LGALLOC)
        .add(&LGALLOC_BACKGROUND_INTERVAL)
        .add(&LGALLOC_FILE_GROWTH_DAMPENER)
        .add(&LGALLOC_LOCAL_BUFFER_BYTES)
        .add(&LGALLOC_SLOW_CLEAR_BYTES)
        .add(&MEMORY_LIMITER_INTERVAL)
        .add(&MEMORY_LIMITER_USAGE_BIAS)
        .add(&MEMORY_LIMITER_BURST_FACTOR)
        .add(&ENABLE_LGALLOC_EAGER_RECLAMATION)
        .add(&ENABLE_COLUMNATION_LGALLOC)
        .add(&COMPUTE_SERVER_MAINTENANCE_INTERVAL)
        .add(&DATAFLOW_MAX_INFLIGHT_BYTES)
        .add(&DATAFLOW_MAX_INFLIGHT_BYTES_CC)
        .add(&HYDRATION_CONCURRENCY)
        .add(&COPY_TO_S3_PARQUET_ROW_GROUP_FILE_RATIO)
        .add(&COPY_TO_S3_ARROW_BUILDER_BUFFER_RATIO)
        .add(&COPY_TO_S3_MULTIPART_PART_SIZE_BYTES)
        .add(&ENABLE_COMPUTE_REPLICA_EXPIRATION)
        .add(&COMPUTE_REPLICA_EXPIRATION_OFFSET)
        .add(&COMPUTE_APPLY_COLUMN_DEMANDS)
        .add(&COMPUTE_FLAT_MAP_FUEL)
        .add(&CONSOLIDATING_VEC_GROWTH_DAMPENER)
        .add(&ENABLE_COMPUTE_LOGICAL_BACKPRESSURE)
        .add(&COMPUTE_LOGICAL_BACKPRESSURE_MAX_RETAINED_CAPABILITIES)
        .add(&COMPUTE_LOGICAL_BACKPRESSURE_INFLIGHT_SLACK)
        .add(&ENABLE_ARRANGEMENT_DICTIONARY_COMPRESSION_ALPHA)
        .add(&ENABLE_PEEK_RESPONSE_STASH)
        .add(&PEEK_RESPONSE_STASH_THRESHOLD_BYTES)
        .add(&PEEK_RESPONSE_STASH_BATCH_BYTES)
        .add(&PEEK_RESPONSE_STASH_BATCH_MAX_RUNS)
        .add(&PEEK_RESPONSE_STASH_READ_BATCH_SIZE_BYTES)
        .add(&PEEK_RESPONSE_STASH_READ_MEMORY_BUDGET_BYTES)
        .add(&ENABLE_PEEK_ROW_ITERATION_LIMIT)
        .add(&PEEK_ROW_ITERATION_LIMIT)
        .add(&ENABLE_INDEX_PEEK_OFFLOAD)
        .add(&INDEX_PEEK_INLINE_BUDGET)
        .add(&INDEX_PEEK_ACTIVATION_BUDGET)
        .add(&INDEX_PEEK_YIELD_GRANULARITY)
        .add(&INDEX_PEEK_PERMIT_FRACTION)
        .add(&COMPUTE_PROMETHEUS_INTROSPECTION_SCRAPE_INTERVAL)
        .add(&SUBSCRIBE_SNAPSHOT_OPTIMIZATION)
        .add(&MV_SINK_ADVANCE_PERSIST_FRONTIERS)
        .add(&MV_SINK_ELIDE_FIRST_BATCH_FEEDBACK)
        .add(&ENABLE_COLUMN_PAGED_BATCHER)
        .add(&ENABLE_COLUMNAR_MERGE_BATCHER)
        .add(&ENABLE_COLUMNAR_ACCUMULABLE_DIFF)
        .add(&ENABLE_COLUMN_PAGED_BATCHER_SPILL)
        .add(&ENABLE_COLUMN_PAGED_BATCHER_FILE_EXTENTS)
        .add(&COLUMN_PAGED_BATCHER_FILE_RELEASE_INTERVAL)
        .add(&COLUMN_PAGED_BATCHER_FILE_RELEASE_BYTES)
        .add(&COLUMN_PAGED_BATCHER_BUDGET_FRACTION)
        .add(&COLUMN_PAGED_BATCHER_SPILL_WORKER_FRACTION)
        .add(&COLUMN_PAGED_BATCHER_EAGER_BACKING)
        .add(&COLUMN_PAGED_BATCHER_POOL_RSS_TARGET_FRACTION)
        .add(&COLUMN_PAGED_BATCHER_ADAPTIVE_BUDGET)
        .add(&COLUMN_PAGED_BATCHER_ADAPTIVE_TARGET_FRACTION)
        .add(&COLUMN_PAGED_BATCHER_ADAPTIVE_CEILING_FRACTION)
        .add(&COLUMN_PAGED_BATCHER_ADAPTIVE_SHED_WINDOW)
        .add(&COLUMN_PAGED_BATCHER_ADAPTIVE_GROWTH_LOOKAHEAD)
        .add(&COLUMN_CHUNK_COMPRESS_MIN_DEPTH)
}
