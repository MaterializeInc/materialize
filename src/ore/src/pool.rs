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

//! Prototype buffer pool for dataflow state. See
//! `doc/developer/design/20260610_buffer_managed_state.md`.
//!
//! The pool is the cache: size-class anonymous virtual-memory regions whose
//! slots hold resident chunks. Slots are scoped to residency — eviction
//! returns a chunk's slot to the free list along with its physical pages —
//! so slot demand tracks the resident set (bounded by the budget), not the
//! potentially unbounded live backlog. Reads are copy-out
//! ([`ChunkHandle::read_into`]): a resident slot is copied and an evicted
//! extent decompressed straight into the caller's buffer, all under the
//! chunk's state lock, and a read leaves residency untouched. The one
//! reference into pool memory that escapes is a [`SlotRead`], which borrows a
//! resident slot and is counted so that the slot outlives it. The backing is
//! the extent store of the design's Layer 1: a slot in a pool-owned
//! anonymous-memory extent arena holding the chunk's lz4-compressed bytes,
//! later paged to swap or demoted to file per the pool's [`ExtentBackend`].
//!
//! Memory descends a ladder of tiers, each with its own ceiling and each
//! cheaper to vacate than the one above:
//!
//! * **Slots** (uncompressed, free reads) — bounded by the budget; crossing
//!   it compresses the oldest chunks into extents and releases their slots.
//! * **Warm free slots** (pages kept for fault-free reuse) — bounded by the
//!   warm cap.
//! * **Compressed-resident extents** (reads decompress, no device) — bounded
//!   by the headroom the RSS target leaves above the first two; crossing it
//!   pushes the oldest extents to the swap device with `MADV_PAGEOUT`.
//! * **The swap device** (overflow). Reads fault and decompress. A pool
//!   built over [`ExtentBackend::File`] demotes extents to files in a
//!   scratch directory instead, and reads them back with `pread`.
//!
//! Residency is a state, not a type. It descends through eviction and
//! ascends through exactly one transition: an admitting read
//! ([`ChunkHandle::read_into_admit`]) lifts an evicted chunk back to
//! `BackedResident` when a slot is free within the budget or stealable from
//! a clean backed victim of the same class, never by evicting or
//! compressing anything. Plain reads ([`ChunkHandle::read_into`]) leave
//! residency untouched. Eviction I/O runs on spill threads when enabled —
//! `WriteInFlight` marks a chunk whose compression a spill thread owns — and
//! inline on the evicting caller otherwise. Chunks are immutable after
//! [`Pool::insert_with`], which is what makes a `BackedResident` slot always
//! identical to its extent and its eviction free of I/O.
//!
//! Freeing an `UnbackedResident` chunk is a pure memory operation — the
//! design's "never write dead data" win, surfaced as `writes_elided` in
//! [`PoolStats`]. Budget pressure evicts cold chunks via second-chance
//! FIFOs banded by the caller-supplied generational depth ([`ChunkHints`]).

mod extent;
mod file;
mod region;
#[cfg(test)]
mod testing;

use std::collections::VecDeque;
use std::ops::Range;
use std::path::PathBuf;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use crate::cast::CastFrom;
use crate::pool::extent::{Extent, ExtentArena, Scratch};
pub use crate::pool::file::READ_LATENCY_BUCKETS;
use crate::pool::file::{FileStore, IoMode, WriteError};
use crate::pool::region::{Region, SIZE_CLASSES};

/// Reports a slot or extent allocation of `len` payload bytes at `ptr` to
/// the allocation tracker, when compiled in.
#[inline]
fn track_alloc(ptr: *mut u8, len: usize, extent: bool) {
    #[cfg(feature = "alloc-track")]
    {
        use mz_alloc_track::{Space, on_alloc};
        on_alloc(
            ptr,
            len,
            if extent {
                Space::PoolExtent
            } else {
                Space::PoolSlot
            },
        );
    }
    #[cfg(not(feature = "alloc-track"))]
    let _ = (ptr, len, extent);
}

/// Reports the end of a slot or extent allocation at `ptr` to the allocation
/// tracker, when compiled in. Must precede returning the slot to its region.
#[inline]
fn track_free(ptr: *mut u8) {
    #[cfg(feature = "alloc-track")]
    mz_alloc_track::on_free(ptr, mz_alloc_track::FreeKind::Dealloc);
    #[cfg(not(feature = "alloc-track"))]
    let _ = ptr;
}

/// Virtual reservation per size class. Purely virtual: physical memory
/// materializes only for slots in use, and slots are scoped to residency,
/// so this must exceed the largest plausible *resident* set per class, the
/// budget plus in-flight slack, not the backlog. It is deliberately enormous
/// (address space costs nothing, and touched pages are bounded by peak
/// residency) so that no realistic budget, on any machine size, reaches the
/// heap-fallback path.
///
/// NOTE: Seen OoMs with Miri since it actually allocates the capacity.
const CLASS_CAPACITY_BYTES: usize = if cfg!(miri) { 16 << 20 } else { 1 << 40 };

/// Bytes per word of a chunk body. Chunk lengths are in `u64` words.
const WORD_BYTES: usize = std::mem::size_of::<u64>();

/// A chunk-provided transform between a chunk's body bytes and the stored
/// bytes its extent holds. The pool owns scheduling: spill threads, the
/// residency state machine, cancellation, and the ledger. It invokes the
/// codec on opaque bytes at the extent boundary, `encode` when backing a
/// chunk (on a spill thread, or inline under overload) and `decode` when
/// reading an evicted one, possibly under the chunk's state lock. The pool
/// itself has no opinion on the stored form: framing, compression, and
/// validation all belong to the codec.
///
/// Implementations must be pure transforms: no locking, no calls back into
/// the pool (the state lock may be held at `decode` sites), and no panic on
/// bytes their own `encode` produced. `decode` must exactly invert
/// `encode`, and `encode`'s output must never exceed
/// [`max_stored_len`]`(body.len())`, the bound the extent store's size
/// classes are provisioned to.
pub trait ExtentCodec: std::fmt::Debug + Send + Sync {
    /// Transforms `body` into its stored form, replacing `out`'s contents.
    /// `out`'s capacity is reused across calls; implementations size it
    /// themselves.
    fn encode(&self, body: &[u8], out: &mut Vec<u8>);

    /// Inverts [`ExtentCodec::encode`]: reconstructs into `body` exactly
    /// the bytes whose encoding produced `stored`. `body` is exactly the
    /// original body's length, and implementations must panic on a length
    /// mismatch rather than truncate or pad.
    fn decode(&self, stored: &[u8], body: &mut [u8]);

    /// Whether the stored form is the body itself, for splitting the pool's
    /// write-bytes counters by codec.
    fn is_identity(&self) -> bool {
        false
    }
}

/// The identity [`ExtentCodec`]: the stored form is the body. Encode and
/// decode are copies, and range reads copy the range directly, so a chunk
/// stored under this codec pays no compression work in either direction
/// while remaining fully budgeted and backed like any other extent.
#[derive(Debug)]
pub struct IdentityCodec;

/// The [`IdentityCodec`] instance to pass to [`Pool::insert_with`].
pub static IDENTITY_CODEC: IdentityCodec = IdentityCodec;

impl ExtentCodec for IdentityCodec {
    fn encode(&self, body: &[u8], out: &mut Vec<u8>) {
        out.clear();
        out.extend_from_slice(body);
    }

    fn decode(&self, stored: &[u8], body: &mut [u8]) {
        assert_eq!(stored.len(), body.len(), "identity stored form is the body");
        body.copy_from_slice(stored);
    }

    fn is_identity(&self) -> bool {
        true
    }
}

/// The extent store a pool is built over, fixed for the pool's lifetime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExtentBackend {
    /// Compressed extents in the arena, paged to the swap device.
    Swap,
    /// Compressed extents in the arena, demoted to files under `dir`.
    File {
        /// A directory on a disk-backed filesystem. The files have no name
        /// and vanish with the process.
        dir: PathBuf,
        /// Capacity of the files in bytes. `None` derives it from the
        /// volume's free space.
        capacity_bytes: Option<u64>,
    },
}

/// The store a pool actually runs on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackendKind {
    /// The swap device.
    Swap,
    /// Files with `O_DIRECT` I/O.
    FileDirect,
    /// Files with page-cache I/O, written back and dropped after each write.
    FileBuffered,
}

/// The extent store behind a [`PoolInner`].
#[derive(Debug)]
enum ExtentStore {
    Swap,
    File(Arc<FileStore>),
}

/// A chunk body the pool holds in its owner's in-memory form, serializing it
/// only when it has to leave that form: on eviction, on backing, and on a
/// copy-out read. Under budget a typed chunk therefore costs the pool its
/// bookkeeping and nothing else, and [`ChunkHandle::take_typed`] hands the
/// body back without a copy.
///
/// The body is immutable once inserted. Spill threads serialize and drop it
/// under the chunk's state lock, so it must be `Send`.
pub trait TypedBody: std::any::Any + Send + std::fmt::Debug {
    /// The serialized length in `u64` words. Must not change while the pool
    /// holds the body.
    fn words(&self) -> usize;

    /// Writes the serialized form into `dst`, which is exactly
    /// [`TypedBody::words`] long, overwriting all of it.
    fn serialize_into(&self, dst: &mut [u64]);

    /// The body as [`std::any::Any`], for the owner to downcast a borrow.
    fn as_any(&self) -> &dyn std::any::Any;

    /// The body as [`std::any::Any`], for the owner to downcast a take.
    fn into_any(self: Box<Self>) -> Box<dyn std::any::Any>;
}

/// The serialized form of a typed body, in a fresh buffer.
fn serialize_typed(body: &dyn TypedBody) -> Vec<u64> {
    let mut words = vec![0; body.words()];
    body.serialize_into(&mut words);
    words
}

/// The largest stored form [`ExtentCodec::encode`] may produce for a
/// `body_len`-byte body: an incompressible-input expansion matching lz4's
/// worst case plus a four-byte length prefix. The extent store's size-class
/// ladder is provisioned to this bound, so a codec that exceeds it can
/// strand payloads with no class to hold them (they degrade to unpageable
/// heap fallbacks).
pub fn max_stored_len(body_len: usize) -> usize {
    4 + body_len + body_len / 255 + 16
}

/// Advisory placement hints for a chunk, supplied at insert and immutable
/// thereafter (merges mint new chunks, so a chunk's generation never
/// changes). Hints steer policy — eviction order and write-behind
/// candidacy — never correctness: a mislabeled chunk performs worse, while
/// the budget and residency invariants hold regardless.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ChunkHints {
    /// Generational depth of the chunk in its producer's merge structure,
    /// 0 for the youngest generation (and the unannotated default). Deeper
    /// chunks are treated as colder: preferred write-behind candidates and
    /// preferred eviction victims, cheap to evict once backed.
    pub depth: u8,
}

/// Number of depth bands the eviction queues are split into; depths at or
/// beyond the last band share it.
pub const DEPTH_BANDS: usize = 4;

/// The eviction-queue band for a chunk of `depth`.
fn band(depth: u8) -> usize {
    usize::from(depth).min(DEPTH_BANDS - 1)
}

/// Resident bytes insertions may reserve above `budget` while enforcement
/// catches up. Slots can transiently hold this much past the budget, so the
/// RSS target reserves it too.
fn insert_slack(budget: u64) -> u64 {
    budget / 8
}

/// The most bytes warm free slots may hold under `budget`: an eighth of it,
/// clamped at 1 GiB. The fraction sizes fault amortization at small budgets;
/// the clamp keeps large budgets from parking gigabytes of idle warm slots no
/// fault rate could justify.
fn warm_cap(budget: u64) -> u64 {
    (budget / 8).min(WARM_CAP_MAX)
}

const WARM_CAP_MAX: u64 = 1 << 30;

/// The most bytes the pool's slots hold under `budget`: the budget, the slack
/// insertions may reserve above it while enforcement catches up, and the warm
/// cap. The RSS target holds all three ahead of the compressed tier, whose
/// capacity is what remains.
pub fn budget_footprint(budget: u64) -> u64 {
    budget + insert_slack(budget) + warm_cap(budget)
}

/// The largest budget whose [`budget_footprint`] fits in `bytes`.
pub fn budget_with_footprint_within(bytes: u64) -> u64 {
    // A budget of 8k + j bytes, j < 8, has a slack of k and, below the warm
    // cap's clamp, a warm cap of k.
    if bytes <= 10 * WARM_CAP_MAX {
        let k = bytes / 10;
        8 * k + (bytes - 10 * k).min(7)
    } else {
        let rest = bytes - WARM_CAP_MAX;
        let k = rest / 9;
        8 * k + (rest - 9 * k).min(7)
    }
}

/// Residency state of a chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Residency {
    /// Lives only in the pool; no extent copy exists. Freeing it never
    /// touches the backing store.
    UnbackedResident,
    /// Resident, and an identical extent copy exists; eviction releases
    /// physical pages without I/O.
    BackedResident,
    /// Resident and readable, with compression into an extent scheduled on a
    /// spill thread. Completion moves an evicting chunk to
    /// [`Residency::Evicted`] and an eagerly backed one to
    /// [`Residency::BackedResident`]; a free observed at dequeue cancels the
    /// write instead.
    WriteInFlight,
    /// Extent copy only. The chunk holds no slot. The extent itself may be
    /// in the arena (the compressed tier), on the swap device, or on file.
    /// Reads decompress the extent straight into the caller's
    /// buffer and leave the chunk evicted, except that an admitting read
    /// may lift it back to [`Residency::BackedResident`].
    Evicted,
    /// Larger than the largest size class; held as a plain heap allocation,
    /// always resident. A prototype limitation, not a design state.
    Oversize,
}

/// Snapshot of pool counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PoolStats {
    /// Chunks inserted.
    pub inserts: u64,
    /// Inserts written directly to an extent because resident admission was full.
    pub direct_extent_inserts: u64,
    /// Chunks freed (handle dropped).
    pub frees: u64,
    /// Backing writes elided: chunks dead before their compression
    /// completed, so no extent write happened. Covers chunks freed while
    /// `UnbackedResident` and chunks freed while queued for a spill thread
    /// that had not yet compressed them.
    pub writes_elided: u64,
    /// Evictions that compressed the chunk into a new extent.
    pub evictions_compress: u64,
    /// Evictions of `BackedResident` chunks: pure page release, no I/O.
    pub evictions_cheap: u64,
    /// Compressed bytes written into extents.
    pub extent_bytes_written: u64,
    /// `extent_bytes_written` split by the depth band of the chunk written.
    pub extent_bytes_written_by_band: [u64; DEPTH_BANDS],
    /// Compressed bytes of extents read back while their chunk was evicted,
    /// by the chunk's depth band.
    pub extent_bytes_read_by_band: [u64; DEPTH_BANDS],
    /// Evictions handed to spill threads.
    pub spill_scheduled: u64,
    /// Compressions cancelled because the chunk was freed while queued or
    /// in flight, whatever scheduled them. Eager-backing work counts here
    /// but never in `spill_scheduled`, so this can exceed that counter.
    pub spill_cancelled: u64,
    /// Entries currently queued for or being processed by spill threads.
    pub spill_in_flight: u64,
    /// The evictions among `spill_in_flight`. The rest is eager backing,
    /// which idle spill threads take on.
    pub spill_evictions_in_flight: u64,
    /// Spill threads taking evictions: those spawned, or zero while
    /// evictions run inline.
    pub spill_threads: u64,
    /// Uncompressed bytes of chunks that spill threads evicted, releasing
    /// their resident form.
    pub spill_evicted_bytes: u64,
    /// Inserts that fell back to the heap because their size class had no
    /// free slot (the live set outgrew the class reservation). Heap-backed
    /// chunks behave like oversize ones: always resident, never paged.
    pub slot_exhausted_fallbacks: u64,
    /// Inserts whose payload exceeded the largest size class and therefore
    /// went straight to a heap-backed oversize chunk.
    pub oversize_payloads: u64,
    /// Live size-classed chunks across all classes, whatever their residency.
    /// For backlog-shaped consumers this tracks the un-drained backlog in
    /// chunks.
    pub live_chunks: u64,
    /// Uncompressed bytes of currently resident chunks (including oversize).
    pub resident_bytes: u64,
    /// The part of `resident_bytes` held as typed bodies, which live on the
    /// global allocator's heap and not in the pool's own mappings. Counted
    /// at serialized size, which approximates the body's heap footprint.
    pub typed_resident_bytes: u64,
    /// Uncompressed bytes of live oversize chunks.
    pub oversize_bytes: u64,
    /// Class bytes of free slots currently kept warm (pages resident for
    /// fault-free reuse). Bounded by a fraction of the budget; RSS exceeds
    /// `resident_bytes` by up to this amount.
    pub warm_bytes: u64,
    /// Slot allocations served from the warm list: reuses that faulted no
    /// pages and skipped the kernel's page zeroing.
    pub warm_reuses: u64,
    /// Chunks eagerly compressed to `BackedResident` by idle spill threads
    /// (write-behind): still readable in their slots, with eviction
    /// pre-paid.
    pub eager_backs: u64,
    /// Evicted chunks re-admitted to `BackedResident` by an admitting read
    /// out of free budget headroom.
    pub admissions_budget: u64,
    /// Evicted chunks re-admitted to `BackedResident` by an admitting read
    /// stealing the slot of a clean backed victim of the same size class.
    /// The victim becomes `Evicted` with zero I/O and its extent intact.
    pub admissions_steal: u64,
    /// Admitting reads of evicted chunks served as a plain decompress
    /// instead: no budget headroom (or an exhausted size class), and no
    /// clean victim whose growth the budget could absorb.
    pub admissions_denied: u64,
    /// Allocation bytes of compressed extents currently resident — the
    /// compressed-but-resident middle tier. Bounded by the RSS target;
    /// exceeding it pages the oldest extents out to the swap device.
    pub extent_resident_bytes: u64,
    /// Allocation bytes of resident extents the RSS target cannot push out:
    /// retry-capped arena extents (the kernel declined the reclaim advice
    /// until the retry budget ran out) and heap-fallback extents. The
    /// compressed tier settles above its capacity by this amount.
    pub extent_unreclaimable_bytes: u64,
    /// Extents pushed out of RAM by RSS-target enforcement: to the swap
    /// device with the whole range observed nonresident afterwards, or
    /// demoted to file.
    pub extent_pageouts: u64,
    /// Pageout passes whose observation found some of the extent's pages
    /// still mapped: `MADV_PAGEOUT` may decline pages and still succeed, so
    /// the page table decides. The extent keeps its full resident
    /// accounting and is retried until its per-extent retry cap. Climbing
    /// steadily on a loaded pool means pages cannot actually be unmapped to
    /// the swap device (no swap, or a cgroup that cannot reclaim).
    pub extent_pageout_incomplete: u64,
    /// Extent writes that fell back to the heap because their extent-arena
    /// class had no free slot. Heap-backed extents stay readable but are
    /// never paged out, so their compressed bytes hold RAM until freed.
    pub extent_arena_fallbacks: u64,
    /// Extents freed while resident in a reclaimable arena slot, so the
    /// free needed no swap or file I/O. In swap mode this includes extents
    /// paged out and then read back before the free, since the read made
    /// them resident again.
    pub extent_demotions_elided: u64,
    /// Slot bytes of live extents demoted to file. The file fields stay zero
    /// on a swap-backed pool.
    pub extent_file_bytes: u64,
    /// Bytes the file store holds on the filesystem: slots in use plus free
    /// slots whose blocks were not punched.
    pub extent_file_allocated_bytes: u64,
    /// The file store's effective capacity in bytes.
    pub extent_file_capacity_bytes: u64,
    /// Demotion writes that reached the device without error, including
    /// those whose chunk was freed before the demotion committed. The other
    /// write counters count the same writes.
    pub extent_file_writes: u64,
    /// The subset of `extent_file_writes` run by inline enforcement passes
    /// rather than spill threads.
    pub extent_file_writes_inline: u64,
    /// Bytes transferred by the `extent_file_writes` of identity-coded
    /// extents, page-rounded by the store.
    pub extent_file_write_bytes_identity: u64,
    /// As `extent_file_write_bytes_identity`, for all other codecs.
    pub extent_file_write_bytes_compressed: u64,
    /// Reads of demoted extents.
    pub extent_file_reads: u64,
    /// Page-rounded bytes transferred by `extent_file_reads`.
    pub extent_file_read_bytes: u64,
    /// The subset of `extent_file_reads` of extents already read since their
    /// demotion.
    pub extent_file_repeat_reads: u64,
    /// Demotion passes that left an extent in RAM because the store was
    /// full or had writes disabled.
    pub extent_file_full: u64,
    /// Store I/O errors, after which demotion writes are disabled.
    pub extent_file_write_errors: u64,
    /// Bytes of file slots returned to the filesystem.
    pub extent_file_holes_punched_bytes: u64,
    /// Read latency histogram of `extent_file_reads`. Bucket 0 counts reads
    /// under 32 µs, bucket `i` in `1..12` reads in `[16 µs << i, 32 µs << i)`,
    /// and bucket 12 reads of 65.536 ms and more.
    pub extent_file_read_latency: [u64; READ_LATENCY_BUCKETS],
}

#[derive(Debug, Default)]
struct Counters {
    direct_extent_inserts: AtomicU64,
    inserts: AtomicU64,
    spill_scheduled: AtomicU64,
    spill_cancelled: AtomicU64,
    spill_evicted_bytes: AtomicU64,
    slot_exhausted_fallbacks: AtomicU64,
    oversize_payloads: AtomicU64,
    frees: AtomicU64,
    writes_elided: AtomicU64,
    evictions_compress: AtomicU64,
    evictions_cheap: AtomicU64,
    extent_bytes_written: AtomicU64,
    extent_bytes_written_by_band: [AtomicU64; DEPTH_BANDS],
    extent_bytes_read_by_band: [AtomicU64; DEPTH_BANDS],
    resident_bytes: AtomicU64,
    typed_resident_bytes: AtomicU64,
    oversize_bytes: AtomicU64,
    warm_bytes: AtomicU64,
    warm_reuses: AtomicU64,
    eager_backs: AtomicU64,
    admissions_budget: AtomicU64,
    admissions_steal: AtomicU64,
    admissions_denied: AtomicU64,
    extent_resident_bytes: AtomicU64,
    extent_unreclaimable_bytes: AtomicU64,
    extent_pageouts: AtomicU64,
    extent_pageout_incomplete: AtomicU64,
    extent_demotions_elided: AtomicU64,
    extent_file_bytes: AtomicU64,
    extent_file_writes_inline: AtomicU64,
    extent_file_write_bytes_identity: AtomicU64,
    extent_file_write_bytes_compressed: AtomicU64,
    extent_file_repeat_reads: AtomicU64,
    extent_file_full: AtomicU64,
}

/// A buffer pool over compressed extents, backed by swap or by files per its
/// [`ExtentBackend`]. Cheap to clone. All clones share one budget and one
/// backing store.
#[derive(Debug, Clone)]
pub struct Pool(Arc<PoolInner>);

/// The shared state behind every [`Pool`] handle. One per process in
/// practice; [`Pool`] clones and chunk handles share it through an `Arc`,
/// so it lives until the last handle and spill thread release it.
///
/// Lock order: a chunk's `state` mutex may be held while taking any of the
/// leaf locks (the eviction `queue`, the `extent_queue`, the spill queue,
/// the region slot allocators, and the file store's per-class slot
/// allocators, which `alloc`, `free`, and hole punching take) but never the
/// reverse. The enforcement and backing scans additionally drop the queue
/// guard before trying a chunk's state lock, so no path holds a queue lock
/// while waiting on chunk state. Scans only ever `try_lock` a chunk they
/// pop, with one exception: a demotion re-locks its victim with a blocking
/// `lock` to commit after the unlocked write. That wait holds no other
/// chunk or queue lock. From budget enforcement it holds the `enforcing`
/// single-flight mutex, which is only ever `try_lock`ed, so no thread waits
/// on it. Hence `enforce_compressed_cap` must never run while its caller holds
/// any chunk's state lock: two such callers demoting each other's chunks
/// would deadlock on the re-lock. The admitting read's victim steal is the
/// one place a chunk's state lock is held while probing another chunk's,
/// and the victim is only ever `try_lock`ed, so two admitters stealing
/// toward each other skip instead of deadlocking.
///
/// Reads copy out under the chunk's state lock, the same lock eviction
/// takes, so the evictor has no copy-out reader to account for. The
/// exception is a plain read of an extent demoted to file, which copies out
/// after the unlock, sound per `Home::File` in `extent.rs`. A
/// [`SlotRead`] reads the slot in place after the unlock, and is counted in
/// `ChunkState::readers` so that nothing releases the slot under it.
#[derive(Debug)]
struct PoolInner {
    /// Resident-bytes target, enforced against evictable bytes (resident
    /// minus heap-backed, which no eviction can reclaim). Atomic so a
    /// running pool can be retuned in place (operator-driven budget
    /// changes) without orphaning live handles, which share this value
    /// through their `Arc<PoolInner>`.
    budget_bytes: AtomicU64,
    /// Ceiling on the pool's *total* RSS: slots (the budget) plus warm free
    /// slots plus compressed-resident extents. The compressed tier's
    /// capacity derives as `max(0, rss_target - budget - warm cap)`; zero
    /// (the default) collapses the tier, paging every extent out as soon as
    /// it is written.
    rss_target_bytes: AtomicU64,
    /// One region per entry of [`SIZE_CLASSES`], same order.
    regions: Vec<Region>,
    /// The arena backing extents. Shared with every live [`Extent`],
    /// whose drop returns its slot.
    extent_arena: Arc<ExtentArena>,
    /// Where RSS-target enforcement sends arena extents: the swap device,
    /// or a file store that demoted extents keep alive.
    store: ExtentStore,
    /// File mode: set when a demotion pass found the store unable to take
    /// any extent it probed, cleared by a committed demotion or a freed file
    /// slot, or by enqueueing an extent whose class the store can place. While
    /// set, inline callers run no demotion pass, and each spill thread runs
    /// one at most every [`SPILL_PARK_TIMEOUT`].
    ///
    /// NOTE: setting and clearing race. A pass can set the hint after a
    /// concurrent free cleared it, and demotion then stays deferred until the
    /// next free, commit, or enqueue of a placeable extent, or the next spill
    /// thread retry.
    full_hint: AtomicBool,
    /// File mode: entries whose extent class the store refused, set aside so
    /// that passes stop revisiting them. A pass returns a class's entries to
    /// the front of `extent_queue` once the store can place that class.
    parked_extents: Mutex<ParkedExtents>,
    /// `class_bit` of every class with parked entries, so a pass skips the
    /// parked lock when nothing is parked.
    parked_classes: AtomicU64,
    /// File mode: the schedule on which spill threads release warm file
    /// store slots. See [`Pool::set_file_release`].
    file_release: Mutex<FileRelease>,
    /// Second-chance FIFOs of eviction candidates, one per depth band; a
    /// chunk joins the band of its [`ChunkHints`] depth at insert and again
    /// on re-admission. Entries for freed chunks go stale in place and are
    /// dropped by [`PoolInner::prune_queues`].
    ///
    /// Two scanners walk them with different obligations, both visiting the
    /// deepest band first. Budget enforcement is the one that ages chunks:
    /// it spends the touched bit (second chance) and drops entries it
    /// evicts. Eager backing ([`PoolInner::back_one`]) rotates visited
    /// entries to the back but never spends a touched bit, so a backing
    /// pass shuffles FIFO order without aging any chunk toward eviction.
    queues: [Mutex<VecDeque<Weak<ChunkMeta>>>; DEPTH_BANDS],
    /// FIFO of chunks whose extents are resident, oldest first — the
    /// RSS-target enforcement's victim queue. Entries go stale when an
    /// extent pages out, is dropped, or its chunk dies; visits drop them,
    /// and [`PoolInner::prune_extent_queue`] compacts dead-chunk entries
    /// that under-cap operation never visits.
    extent_queue: Mutex<VecDeque<ExtentEntry>>,
    /// Number of live size-classed chunks (whatever their residency), which
    /// is the number of non-stale queue entries across all bands;
    /// [`PoolInner::prune_queues`] compacts the queues against it.
    live_chunks: AtomicU64,
    /// Number of live chunks whose extent is currently resident, including
    /// unreclaimable extents that deliberately hold no `extent_queue` entry
    /// (heap-backed and retry-capped ones). It therefore upper-bounds the
    /// queue's non-stale entries, and [`PoolInner::prune_extent_queue`]'s
    /// compaction threshold is conservative by the unreclaimable count.
    extent_residents: AtomicU64,
    /// Single-flight claim for budget enforcement.
    enforcing: Mutex<()>,
    /// Set by an insert turned away from `enforcing`. The holder re-runs its
    /// pass while it is set, so a caller turned away after the holder's final
    /// counter read still has its bytes enforced rather than dropped.
    enforce_pending: std::sync::atomic::AtomicBool,
    counters: Counters,
    spill: Spill,
}

/// Hand-off point between budget enforcement and spill threads. Eviction I/O
/// (compression and the synchronous-reclaim `pageout`) runs on spill threads
/// when enabled, keeping multi-millisecond work off the threads that trip the
/// budget; with no spill threads, eviction runs inline on the caller.
#[derive(Debug, Default)]
struct Spill {
    /// Chunks in `WriteInFlight`, awaiting a spill thread.
    queue: Mutex<VecDeque<Arc<ChunkMeta>>>,
    /// Parks idle spill threads. Notified when work lands in `queue`, when
    /// eager backing turns on, and at shutdown; threads additionally wake
    /// on a timeout so eager backing scans for write-behind work without a
    /// dedicated wakeup per candidate.
    cv: std::sync::Condvar,
    /// Whether evictions are handed to spill threads. Set when threads are
    /// first spawned; cleared to fall back to inline eviction.
    enabled: std::sync::atomic::AtomicBool,
    /// Whether idle spill threads eagerly compress unbacked chunks to
    /// `BackedResident` (write-behind); see [`Pool::set_eager_backing`].
    eager: std::sync::atomic::AtomicBool,
    /// Number of spill threads spawned (spawn-once; later config changes
    /// only toggle `enabled`).
    threads: AtomicU64,
    /// Queued plus currently-processing entries; `quiesce` waits on zero.
    in_flight: AtomicU64,
    /// The evictions among `in_flight`, leaving out eager backing.
    evictions_in_flight: AtomicU64,
    /// Lifecycle: production spill threads are immortal (the pool is a
    /// process singleton) and never set `stop`, but Miri rejects a test
    /// binary exiting with live threads, so tests stop and join them.
    stop: std::sync::atomic::AtomicBool,
    handles: Mutex<Vec<std::thread::JoinHandle<()>>>,
}

/// The schedule of the file store's warm-slot release.
#[derive(Debug)]
struct FileRelease {
    interval: std::time::Duration,
    /// Bytes each class releases per interval.
    bytes_per_class: u64,
    /// When the next release is due. `None` when an interval too long for
    /// `Instant` put it out of reach.
    due: Option<std::time::Instant>,
    /// When the next capacity refresh is due, on its own cadence so that
    /// disabling the release does not freeze the capacity.
    refresh_due: std::time::Instant,
}

/// Beyond this many queued or in-flight spill entries, eviction degrades to
/// inline on the caller: bounded memory overshoot under burst beats an
/// unbounded queue of still-resident chunks.
pub const SPILL_IN_FLIGHT_MAX: usize = 64;

/// The most extent bytes one file-mode pass demotes: a spill thread's pass
/// while the eviction queue is empty, and an inline pass while spill threads
/// exist. With queued evictions a spill thread's pass demotes one extent, so
/// the thread alternates one eviction with one demotion.
///
/// Demotions are device writes. On a device slower than the rate at which
/// evictions fill the compressed tier, an unbounded spill-thread pass never
/// gets the tier back to its capacity, the eviction queue stays full, and
/// every eviction runs inline on the threads that trip the budget. An inline
/// pass runs on the caller's thread, often a timely worker, and an unbounded
/// one after a lowered RSS target writes the whole overage before the worker
/// returns. The bound is at least the largest size class, so an inline
/// caller still demotes the extent its own eviction added. 16 MiB is about
/// 35 ms of writes at the 475 MB/s an 8 vCPU instance-store NVMe sustained.
const DEMOTION_PASS_BYTES: u64 = 16 << 20;

/// How often a spill thread re-derives the file store's capacity from the
/// volume's free space.
const FILE_CAPACITY_REFRESH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// How long an idle spill thread parks, and how often a spill thread retries
/// demotion while the file store's full hint is set.
const SPILL_PARK_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(100);

/// What a spill thread does with a chunk once compressed.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SpillKind {
    /// Budget-driven: release the slot, leaving the chunk `Evicted`.
    Evict,
    /// Eager write-behind: keep the slot, leaving the chunk
    /// `BackedResident`.
    Back,
}

/// Which kind of caller runs a [`PoolInner::enforce_compressed_cap`] pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pass {
    /// A spill thread, between jobs.
    Background,
    /// Any other thread: a worker over the backstop threshold, a budget
    /// change, or a pool without spill threads.
    Inline,
}

/// The tier size at which callers with spill threads present enforce the
/// compressed cap inline, and where an inline file-mode pass stops.
fn backstop_threshold(cap: u64) -> u64 {
    cap.saturating_mul(2)
}

/// The outcome of one [`PoolInner::demote`], as it bears on the pass.
enum Demotion {
    /// The extent moved to file.
    Committed,
    /// The entry was stale, or the chunk died mid-write.
    Skipped,
    /// The store cannot place the extent's class, carried in the variant, but
    /// can place another class. The entry was parked.
    Refused(usize),
    /// The store can place no class or has writes disabled. The entry went to
    /// the front of the queue, and the pass must end.
    Stopped,
    /// The write failed, which disabled the store's writes. The entry went to
    /// the front of the queue, and the pass must end.
    WriteFailed,
}

/// `extent_queue` entries set aside per extent class. See
/// `PoolInner::parked_extents`.
#[derive(Debug, Default)]
struct ParkedExtents {
    /// Indexed by file store class, each oldest first.
    classes: Vec<VecDeque<ExtentEntry>>,
    /// Entries across all classes.
    len: usize,
}

/// An `extent_queue` entry.
#[derive(Debug)]
struct ExtentEntry {
    chunk: Weak<ChunkMeta>,
    /// The extent's `alloc_size` at enqueue. The file store is opened with
    /// the arena's class ladder, so in file mode this names the extent's
    /// file class without taking the chunk lock.
    alloc_size: usize,
}

impl ExtentEntry {
    fn new(meta: &Arc<ChunkMeta>, alloc_size: usize) -> ExtentEntry {
        ExtentEntry {
            chunk: Arc::downgrade(meta),
            alloc_size,
        }
    }
}

/// The bit of `class` in a pass's refused-class mask, or 0 for a class the
/// mask cannot represent, which the pass then probes on every visit.
fn class_bit(class: usize) -> u64 {
    u32::try_from(class)
        .ok()
        .and_then(|class| 1u64.checked_shl(class))
        .unwrap_or(0)
}

#[derive(Debug)]
struct ChunkMeta {
    pool: Arc<PoolInner>,
    /// Length in `u64` words; immutable.
    len: usize,
    /// Size class for slot allocations; `None` for empty chunks and payloads
    /// beyond the largest class. Immutable: the chunk's *slot* comes and goes
    /// with residency, but it is always drawn from this class.
    class: Option<usize>,
    /// The insert-time [`ChunkHints`] depth; immutable. Names the eviction
    /// band the chunk's queue entries belong to.
    depth: u8,
    /// The insert-time [`ExtentCodec`]; immutable. Encodes the chunk when it
    /// is backed and decodes its extent on reads, so it must outlive any
    /// extent it produced, hence `'static`.
    codec: &'static dyn ExtentCodec,
    state: Mutex<ChunkState>,
}

#[derive(Debug)]
struct ChunkState {
    residency: Residency,
    /// Second-chance bit, set on read and cleared (in lieu of eviction) when
    /// the budget enforcer first visits the chunk.
    touched: bool,
    /// Set when the owning handle is dropped, so a queue entry upgraded
    /// concurrently with the free cannot touch a recycled slot.
    freed: bool,
    /// The chunk's slot index within its class's region, held exactly while
    /// the chunk occupies pool memory (the resident states and
    /// `WriteInFlight`). Eviction returns the slot to the region free list.
    /// Reads copy the slot out under the state lock, and no pointer into the
    /// slot outlives that lock except a [`SlotRead`]'s.
    slot: Option<u32>,
    /// Live [`SlotRead`]s of the slot. While nonzero, budget eviction, the
    /// eviction hand-off to spill threads, and slot stealing skip the chunk,
    /// which are the paths that release a live chunk's slot.
    readers: u32,
    /// Set when budget enforcement dropped the chunk's queue entry because
    /// `readers` was nonzero. The last [`SlotRead`] to drop clears it and
    /// queues the chunk again, so a pass never revisits a borrowed chunk:
    /// revisiting costs every over-budget insert a walk over all borrowed
    /// chunks, quadratic over a merge that writes while it reads.
    parked: bool,
    /// The resident body of a chunk inserted by [`Pool::insert_typed`], in
    /// place of a slot. A resident chunk holds at most one of `slot` and
    /// `typed`; eviction drops whichever it holds.
    typed: Option<Box<dyn TypedBody>>,
    /// The backing copy; present exactly in the `BackedResident` and
    /// `Evicted` states, and in a freed chunk whose extent a demoter still
    /// owns.
    extent: Option<Extent>,
    /// The payload of an `Oversize` chunk.
    oversize: Option<Vec<u64>>,
}

impl ChunkMeta {
    /// A fresh chunk in its insert-time state.
    fn new(
        pool: &Arc<PoolInner>,
        len: usize,
        class: Option<usize>,
        depth: u8,
        codec: &'static dyn ExtentCodec,
        residency: Residency,
        slot: Option<u32>,
        oversize: Option<Vec<u64>>,
    ) -> ChunkMeta {
        ChunkMeta {
            pool: Arc::clone(pool),
            len,
            class,
            depth,
            codec,
            state: Mutex::new(ChunkState {
                residency,
                touched: false,
                freed: false,
                slot,
                readers: 0,
                parked: false,
                typed: None,
                extent: None,
                oversize,
            }),
        }
    }

    fn len_bytes(&self) -> usize {
        self.len * WORD_BYTES
    }

    /// Locks the chunk's state.
    fn state(&self) -> MutexGuard<'_, ChunkState> {
        self.state.lock().expect("chunk state poisoned")
    }
}

/// Handle to one immutable chunk in a [`Pool`]. Dropping the handle frees the
/// chunk: the slot (if resident) returns to the region free list with its
/// physical pages released, and the extent (if any) is deallocated,
/// discarding any swapped copy for free.
#[derive(Debug)]
pub struct ChunkHandle {
    meta: Arc<ChunkMeta>,
}

impl Pool {
    /// Creates a pool over swap-backed extents, reserving one virtual
    /// region per size class. The pool starts with an unlimited budget, so
    /// nothing is evicted until [`Pool::set_budget`] tunes it.
    pub fn new() -> std::io::Result<Pool> {
        Pool::with_backend(ExtentBackend::Swap)
    }

    /// As [`Pool::new`], over `backend`. A file backend that cannot open
    /// returns the error, and the caller decides whether to fall back.
    pub fn with_backend(backend: ExtentBackend) -> std::io::Result<Pool> {
        Pool::with_backend_and_class_capacity(backend, CLASS_CAPACITY_BYTES)
    }

    /// The store the pool runs on.
    pub fn backend_kind(&self) -> BackendKind {
        match &self.0.store {
            ExtentStore::Swap => BackendKind::Swap,
            ExtentStore::File(store) => match store.io_mode() {
                IoMode::Direct => BackendKind::FileDirect,
                IoMode::Buffered => BackendKind::FileBuffered,
            },
        }
    }

    /// As [`Pool::with_backend`], with a caller-chosen virtual reservation
    /// per size class.
    fn with_backend_and_class_capacity(
        backend: ExtentBackend,
        class_capacity_bytes: usize,
    ) -> std::io::Result<Pool> {
        let extent_arena = Arc::new(ExtentArena::new(class_capacity_bytes)?);
        // Demotion moves an arena extent to the file slot of the same class
        // index, so the store must use the arena's ladder.
        let store = match backend {
            ExtentBackend::Swap => ExtentStore::Swap,
            ExtentBackend::File {
                dir,
                capacity_bytes,
            } => ExtentStore::File(Arc::new(FileStore::open(
                &dir,
                capacity_bytes,
                extent_arena.classes(),
            )?)),
        };
        let regions = SIZE_CLASSES
            .iter()
            .map(|&class_size| Region::new(class_size, class_capacity_bytes))
            .collect::<std::io::Result<Vec<_>>>()?;
        Ok(Pool(Arc::new(PoolInner {
            budget_bytes: AtomicU64::new(u64::MAX),
            rss_target_bytes: AtomicU64::new(0),
            regions,
            extent_arena,
            store,
            full_hint: AtomicBool::new(false),
            parked_extents: Mutex::new(ParkedExtents::default()),
            parked_classes: AtomicU64::new(0),
            file_release: Mutex::new(FileRelease {
                interval: std::time::Duration::ZERO,
                bytes_per_class: 0,
                due: Some(std::time::Instant::now()),
                refresh_due: std::time::Instant::now(),
            }),
            queues: std::array::from_fn(|_| Mutex::new(VecDeque::new())),
            extent_queue: Mutex::new(VecDeque::new()),
            live_chunks: AtomicU64::new(0),
            extent_residents: AtomicU64::new(0),
            enforcing: Mutex::new(()),
            enforce_pending: std::sync::atomic::AtomicBool::new(false),
            counters: Counters::default(),
            spill: Spill::default(),
        })))
    }

    /// Allocates a chunk of `len` words and fills it in place: `fill`
    /// receives `len` words of unspecified contents and must overwrite all
    /// of them, so serialization writes its single copy straight into pool
    /// memory. The returned handle starts `UnbackedResident`, or `Evicted`
    /// when resident admission is full even after enforcement, in which case
    /// the payload is compressed to an extent on the calling thread before
    /// this returns. A zero `len` returns a length-0 handle
    /// holding no slot; payloads beyond the largest size class fall back to
    /// a plain heap allocation, always resident, a prototype limitation.
    /// `hints` steer eviction and write-behind policy; callers without
    /// placement knowledge pass the default. `codec` is the chunk's
    /// [`ExtentCodec`], fixed for its lifetime: the pool invokes it whenever
    /// the chunk moves across the extent boundary, and takes no interest in
    /// the stored form it produces.
    ///
    /// Relies on abort-on-panic: a panic in `fill` that was caught would
    /// leak the slot and its resident-bytes accounting. All hosting
    /// binaries abort via `mz_ore::panic::install_enhanced_handler`, and
    /// pool consumers are dataflow operators, never code hosted under a
    /// `catch_unwind` boundary the way the optimizer is.
    pub fn insert_with(
        &self,
        len: usize,
        hints: ChunkHints,
        codec: &'static dyn ExtentCodec,
        fill: impl FnOnce(&mut [u64]),
    ) -> ChunkHandle {
        let inner = &self.0;
        inner.counters.inserts.fetch_add(1, Ordering::Relaxed);
        let len_bytes = len * WORD_BYTES;
        if len == 0 {
            fill(&mut []);
            let meta = ChunkMeta::new(
                inner,
                0,
                None,
                hints.depth,
                codec,
                Residency::UnbackedResident,
                None,
                None,
            );
            return ChunkHandle {
                meta: Arc::new(meta),
            };
        }
        let class = region::size_class_for(len_bytes);
        if class.is_none() {
            inner
                .counters
                .oversize_payloads
                .fetch_add(1, Ordering::Relaxed);
        }
        if class.is_some() {
            if !inner.reserve_insert(len_bytes) {
                inner.enforce_budget();
                if !inner.reserve_insert(len_bytes) {
                    return self.insert_extent(len, class, hints, codec, fill);
                }
            }
        } else {
            inner
                .counters
                .resident_bytes
                .fetch_add(u64::cast_from(len_bytes), Ordering::Relaxed);
        }
        // A class with no free slot degrades to the heap path below: an
        // unpageable chunk beats a dead replica.
        let slot = class.and_then(|class| inner.alloc_slot(class, len_bytes));
        let meta = match (class, slot) {
            (Some(class), Some(slot)) => {
                let region = &inner.regions[class];
                // SAFETY: the freshly allocated slot is at least `len_bytes`
                // long (the class fits the payload) and is exclusively owned
                // by this not-yet-shared chunk, so the mutable borrow is
                // unique; region memory is mapped and writable, and `u64` has
                // no validity requirements beyond size, so exposing the
                // unspecified prior contents through `&mut [u64]` is sound.
                let dst = unsafe {
                    std::slice::from_raw_parts_mut(region.slot_ptr(slot).cast::<u64>(), len)
                };
                // The fill contract (overwrite all `len` words) is
                // discipline-only. Poison in debug builds so an
                // under-writing fill reads back as deterministic garbage
                // instead of a previous occupant's bytes, which the heap
                // path's zero fill would otherwise mask in tests.
                #[cfg(debug_assertions)]
                dst.fill(u64::from_ne_bytes([0xDE; 8]));
                fill(dst);
                ChunkMeta::new(
                    inner,
                    len,
                    Some(class),
                    hints.depth,
                    codec,
                    Residency::UnbackedResident,
                    Some(slot),
                    None,
                )
            }
            _ => {
                let mut payload = vec![0u64; len];
                fill(&mut payload);
                inner
                    .counters
                    .oversize_bytes
                    .fetch_add(u64::cast_from(len_bytes), Ordering::Relaxed);
                ChunkMeta::new(
                    inner,
                    len,
                    None,
                    hints.depth,
                    codec,
                    Residency::Oversize,
                    None,
                    Some(payload),
                )
            }
        };
        let meta = Arc::new(meta);
        if meta.class.is_some() {
            inner.live_chunks.fetch_add(1, Ordering::Relaxed);
            inner
                .queue(band(meta.depth))
                .push_back(Arc::downgrade(&meta));
        }
        inner.enforce_budget();
        ChunkHandle { meta }
    }

    /// Inserts a chunk in its owner's in-memory form (see [`TypedBody`]),
    /// charged against the budget at its serialized length. Admission
    /// follows [`Pool::insert_with`]: a chunk the budget denies even after
    /// enforcement is serialized and compressed on the calling thread, and a
    /// body with no size class to evict into is serialized onto the heap.
    pub fn insert_typed(
        &self,
        body: Box<dyn TypedBody>,
        hints: ChunkHints,
        codec: &'static dyn ExtentCodec,
    ) -> ChunkHandle {
        let len = body.words();
        let len_bytes = len * WORD_BYTES;
        let class = region::size_class_for(len_bytes).filter(|_| len > 0);
        let inner = &self.0;
        if class.is_none() {
            return self.insert_with(len, hints, codec, |dst| body.serialize_into(dst));
        }
        if !inner.reserve_insert(len_bytes) {
            inner.enforce_budget();
            if !inner.reserve_insert(len_bytes) {
                inner.counters.inserts.fetch_add(1, Ordering::Relaxed);
                return self
                    .insert_extent(len, class, hints, codec, |dst| body.serialize_into(dst));
            }
        }
        inner.counters.inserts.fetch_add(1, Ordering::Relaxed);
        let meta = ChunkMeta::new(
            inner,
            len,
            class,
            hints.depth,
            codec,
            Residency::UnbackedResident,
            None,
            None,
        );
        meta.state().typed = Some(body);
        inner
            .counters
            .typed_resident_bytes
            .fetch_add(u64::cast_from(len_bytes), Ordering::Relaxed);
        let meta = Arc::new(meta);
        inner.live_chunks.fetch_add(1, Ordering::Relaxed);
        inner
            .queue(band(meta.depth))
            .push_back(Arc::downgrade(&meta));
        inner.enforce_budget();
        ChunkHandle { meta }
    }

    /// Inserts a chunk directly as a compressed extent, with no resident slot.
    ///
    /// The fallback when the budget denies an insertion even after
    /// enforcement. The payload is filled into a temporary buffer and
    /// compressed on the calling thread, and the chunk starts evicted, so a
    /// denied insertion adds no resident bytes while the enforcer is busy.
    /// The temporary buffer, up to one size class, is heap memory outside the
    /// pool's accounting. A chunk inserted here pays for compression even if
    /// it dies young, so under sustained pressure `writes_elided` undercounts
    /// the writes a resident insertion would have avoided.
    fn insert_extent(
        &self,
        len: usize,
        class: Option<usize>,
        hints: ChunkHints,
        codec: &'static dyn ExtentCodec,
        fill: impl FnOnce(&mut [u64]),
    ) -> ChunkHandle {
        // Compress synchronously to keep denied insertions from queuing
        // uncompressed payloads behind an occupied enforcer.
        let mut words = vec![0; len];
        // Poisoned for the same reason as the slot path in `insert_with`.
        #[cfg(debug_assertions)]
        words.fill(u64::from_ne_bytes([0xDE; 8]));
        fill(&mut words);
        let inner = &self.0;
        let extent = Extent::write(&inner.extent_arena, &words, codec, Scratch::Shrink);
        drop(words);
        let meta = Arc::new(ChunkMeta::new(
            inner,
            len,
            class,
            hints.depth,
            codec,
            Residency::Evicted,
            None,
            None,
        ));
        inner.live_chunks.fetch_add(1, Ordering::Relaxed);
        inner
            .counters
            .direct_extent_inserts
            .fetch_add(1, Ordering::Relaxed);
        {
            let mut state = meta.state();
            inner.commit_extent(&meta, &mut state, extent);
        }
        inner.enforce_or_defer_compressed_cap();
        ChunkHandle { meta }
    }

    /// Snapshot of the pool's counters.
    pub fn stats(&self) -> PoolStats {
        let c = &self.0.counters;
        let (file, file_capacity) = match &self.0.store {
            ExtentStore::Swap => (file::FileStoreStats::default(), 0),
            ExtentStore::File(store) => (store.stats(), store.capacity_bytes()),
        };
        PoolStats {
            extent_demotions_elided: c.extent_demotions_elided.load(Ordering::Relaxed),
            extent_file_bytes: c.extent_file_bytes.load(Ordering::Relaxed),
            extent_file_allocated_bytes: file.allocated_bytes,
            extent_file_capacity_bytes: file_capacity,
            extent_file_writes: file.writes,
            extent_file_writes_inline: c.extent_file_writes_inline.load(Ordering::Relaxed),
            extent_file_write_bytes_identity: c
                .extent_file_write_bytes_identity
                .load(Ordering::Relaxed),
            extent_file_write_bytes_compressed: c
                .extent_file_write_bytes_compressed
                .load(Ordering::Relaxed),
            extent_file_reads: file.reads,
            extent_file_read_bytes: file.read_bytes,
            extent_file_repeat_reads: c.extent_file_repeat_reads.load(Ordering::Relaxed),
            extent_file_full: c.extent_file_full.load(Ordering::Relaxed),
            extent_file_write_errors: file.write_errors,
            extent_file_holes_punched_bytes: file.holes_punched_bytes,
            extent_file_read_latency: file.read_latency_buckets,
            inserts: c.inserts.load(Ordering::Relaxed),
            direct_extent_inserts: c.direct_extent_inserts.load(Ordering::Relaxed),
            frees: c.frees.load(Ordering::Relaxed),
            writes_elided: c.writes_elided.load(Ordering::Relaxed),
            evictions_compress: c.evictions_compress.load(Ordering::Relaxed),
            evictions_cheap: c.evictions_cheap.load(Ordering::Relaxed),
            extent_bytes_written: c.extent_bytes_written.load(Ordering::Relaxed),
            extent_bytes_written_by_band: c
                .extent_bytes_written_by_band
                .each_ref()
                .map(|b| b.load(Ordering::Relaxed)),
            extent_bytes_read_by_band: c
                .extent_bytes_read_by_band
                .each_ref()
                .map(|b| b.load(Ordering::Relaxed)),
            resident_bytes: c.resident_bytes.load(Ordering::Relaxed),
            typed_resident_bytes: c.typed_resident_bytes.load(Ordering::Relaxed),
            oversize_bytes: c.oversize_bytes.load(Ordering::Relaxed),
            warm_bytes: c.warm_bytes.load(Ordering::Relaxed),
            warm_reuses: c.warm_reuses.load(Ordering::Relaxed),
            eager_backs: c.eager_backs.load(Ordering::Relaxed),
            admissions_budget: c.admissions_budget.load(Ordering::Relaxed),
            admissions_steal: c.admissions_steal.load(Ordering::Relaxed),
            admissions_denied: c.admissions_denied.load(Ordering::Relaxed),
            extent_resident_bytes: c.extent_resident_bytes.load(Ordering::Relaxed),
            extent_unreclaimable_bytes: c.extent_unreclaimable_bytes.load(Ordering::Relaxed),
            extent_pageouts: c.extent_pageouts.load(Ordering::Relaxed),
            extent_pageout_incomplete: c.extent_pageout_incomplete.load(Ordering::Relaxed),
            extent_arena_fallbacks: self.0.extent_arena.fallbacks(),
            spill_scheduled: c.spill_scheduled.load(Ordering::Relaxed),
            spill_cancelled: c.spill_cancelled.load(Ordering::Relaxed),
            spill_in_flight: self.0.spill.in_flight.load(Ordering::Relaxed),
            spill_evictions_in_flight: self.0.spill.evictions_in_flight.load(Ordering::Relaxed),
            spill_threads: if self.0.spill.enabled.load(Ordering::Relaxed) {
                self.0.spill.threads.load(Ordering::Relaxed)
            } else {
                0
            },
            spill_evicted_bytes: c.spill_evicted_bytes.load(Ordering::Relaxed),
            slot_exhausted_fallbacks: c.slot_exhausted_fallbacks.load(Ordering::Relaxed),
            oversize_payloads: c.oversize_payloads.load(Ordering::Relaxed),
            live_chunks: self.0.live_chunks.load(Ordering::Relaxed),
        }
    }

    /// Enables or disables off-worker eviction I/O. The first call with
    /// `threads > 0` spawns that many spill threads (spawn-once: later calls
    /// only toggle participation); `threads == 0` falls back to inline
    /// eviction on the caller for subsequent victims, letting any queued
    /// work drain.
    pub fn set_spill_threads(&self, threads: usize) {
        if threads == 0 {
            self.0.spill.enabled.store(false, Ordering::Relaxed);
            return;
        }
        let spawned = self.0.spill.threads.load(Ordering::Relaxed);
        if spawned == 0 {
            let to_spawn = u64::cast_from(threads);
            if self
                .0
                .spill
                .threads
                .compare_exchange(0, to_spawn, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                for i in 0..threads {
                    let inner = Arc::clone(&self.0);
                    let handle = std::thread::Builder::new()
                        .name(format!("pool-spill-{i}"))
                        .spawn(move || inner.spill_worker())
                        .expect("spawn pool spill thread");
                    self.0
                        .spill
                        .handles
                        .lock()
                        .expect("spill handles poisoned")
                        .push(handle);
                }
            }
        }
        self.0.spill.enabled.store(true, Ordering::Relaxed);
    }

    /// Enables or disables eager backing: when on, idle spill threads
    /// compress unbacked chunks to `BackedResident` ahead of pressure, so
    /// budget-driven eviction becomes a pure page release. Costs CPU on
    /// chunks that die before eviction would have reached them; pays at
    /// every pressure event. Only meaningful with spill threads spawned.
    pub fn set_eager_backing(&self, eager: bool) {
        self.0.spill.eager.store(eager, Ordering::Relaxed);
        if eager {
            self.0.spill.cv.notify_all();
        }
    }

    /// Retunes the file store's warm-slot release: every `interval`, a spill
    /// thread punches up to `bytes_per_class` of each extent class's free
    /// slots that still hold blocks, so the store's disk usage follows its
    /// live extents. A zero interval or zero bytes disables the release. No
    /// effect on a swap-backed pool or one without spill threads.
    ///
    /// The store's capacity follows the volume's free space independently of
    /// the release, re-derived by the spill threads every second. Without
    /// spill threads it changes only when the store hits `ENOSPC`.
    pub fn set_file_release(&self, interval: std::time::Duration, bytes_per_class: u64) {
        let mut release = self.0.file_release();
        release.interval = interval;
        release.bytes_per_class = bytes_per_class;
        // A shortened interval takes effect now rather than after the
        // current one. Taking the minimum keeps the per-tick reapplication
        // of an unchanged config from postponing the release.
        let next = std::time::Instant::now().checked_add(interval);
        release.due = release.due.into_iter().chain(next).min();
    }

    /// Retunes the resident-bytes budget in place and enforces it. Live
    /// handles share the new value immediately through their `Arc<PoolInner>`;
    /// a shrink takes effect by evicting on this call, a grow simply leaves
    /// more headroom for future inserts.
    pub fn set_budget(&self, budget_bytes: usize) {
        let new = u64::cast_from(budget_bytes);
        let prev = self.0.budget_bytes.swap(new, Ordering::Relaxed);
        // Config application calls this per worker per tick; only a change
        // warrants an enforcement pass (a grow needs none, and inserts
        // enforce continuously anyway).
        if new < prev {
            self.0.trim_warm_pool();
            self.0.enforce_budget();
        }
    }

    /// Retunes the ceiling on the pool's total RSS — slots plus warm slots
    /// plus compressed-resident extents. The compressed tier's capacity is
    /// the gap above the budget and warm cap; zero (the default) collapses
    /// the tier, paging extents out as soon as they are written. A shrink
    /// starts paging out the oldest extents on this call.
    pub fn set_rss_target(&self, target_bytes: usize) {
        let new = u64::cast_from(target_bytes);
        let prev = self.0.rss_target_bytes.swap(new, Ordering::Relaxed);
        if new < prev {
            self.0.enforce_compressed_cap(Pass::Inline);
            // An inline file-mode pass stops at the backstop threshold or
            // after `DEMOTION_PASS_BYTES`, and the spill threads demote the
            // rest.
            self.0.spill.cv.notify_all();
        }
    }

    /// The capacity of the compressed tier in bytes: the RSS target less the
    /// budget, the insert slack in use, and the warm-slot cap.
    pub fn compressed_cap(&self) -> u64 {
        self.0.compressed_cap()
    }

    /// Whether the compressed tier is above [`Pool::compressed_cap`], counted
    /// as the backend's enforcement counts it. False once enforcement and
    /// the spill threads have caught up.
    pub fn compressed_tier_above_cap(&self) -> bool {
        self.0.compressed_tier_above(self.0.compressed_cap())
    }
}

impl PoolInner {
    /// Locks the eviction queue of one depth band.
    fn queue(&self, band: usize) -> MutexGuard<'_, VecDeque<Weak<ChunkMeta>>> {
        self.queues[band].lock().expect("pool queue poisoned")
    }

    /// Locks the resident-extent queue.
    fn extent_queue(&self) -> MutexGuard<'_, VecDeque<ExtentEntry>> {
        self.extent_queue.lock().expect("extent queue poisoned")
    }

    /// Locks the parked resident-extent entries.
    fn parked_extents(&self) -> MutexGuard<'_, ParkedExtents> {
        self.parked_extents.lock().expect("parked extents poisoned")
    }

    /// Locks the spill hand-off queue.
    fn spill_queue(&self) -> MutexGuard<'_, VecDeque<Arc<ChunkMeta>>> {
        self.spill.queue.lock().expect("spill queue poisoned")
    }

    /// The region behind a slotted chunk's size class.
    fn region_of(&self, meta: &ChunkMeta) -> &Region {
        &self.regions[meta.class.expect("slotted chunk has a class")]
    }

    /// Borrows the payload of a slotted chunk.
    ///
    /// # Safety
    ///
    /// `slot` must be `meta`'s slot, its contents must be initialized (they
    /// are from insert onward), and nothing may write the slot while the
    /// borrow lives.
    unsafe fn slot_data(&self, meta: &ChunkMeta, slot: u32) -> &[u64] {
        let ptr = self
            .region_of(meta)
            .slot_ptr(slot)
            .cast_const()
            .cast::<u64>();
        // SAFETY: per the function contract; `meta.len` words fit the class
        // by construction.
        unsafe { std::slice::from_raw_parts(ptr, meta.len) }
    }

    /// Records a freshly written extent under the chunk's state lock: the
    /// compressed-bytes counter, the compressed-tier accounting, and the
    /// state's extent field.
    fn commit_extent(&self, meta: &Arc<ChunkMeta>, state: &mut ChunkState, extent: Extent) {
        let written = u64::cast_from(extent.comp_len());
        self.counters
            .extent_bytes_written
            .fetch_add(written, Ordering::Relaxed);
        self.counters.extent_bytes_written_by_band[band(meta.depth)]
            .fetch_add(written, Ordering::Relaxed);
        // A heap-fallback extent is born permanently capped and counts as
        // unreclaimable from the start.
        self.note_extent_resident(meta, extent.alloc_size(), !extent.pageout_capped());
        state.extent = Some(extent);
    }

    /// Drops queue entries whose chunk has been freed, detected by their
    /// `Weak` no longer holding a live chunk. Each band compacts only when
    /// its stale entries outnumber all live chunks (plus a small floor), so
    /// the cost amortizes to a constant per insert and the total queue
    /// length stays proportional to the number of live slotted chunks even
    /// when the pool never comes under budget pressure.
    fn prune_queues(&self) {
        let live = usize::cast_from(self.live_chunks.load(Ordering::Relaxed));
        for band in 0..DEPTH_BANDS {
            let mut queue = self.queue(band);
            if queue.len() > 2 * live + 16 {
                queue.retain(|weak| weak.strong_count() > 0);
            }
        }
    }

    /// Reserve insertion bytes before populating a slot. Enforcement can
    /// lag by [`insert_slack`] of the budget, or one payload for small
    /// budgets. Read admissions use the budget itself and cannot consume
    /// this slack.
    fn reserve_insert(&self, len_bytes: usize) -> bool {
        let len = u64::cast_from(len_bytes);
        self.counters
            .resident_bytes
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                let budget = self.budget_bytes.load(Ordering::Relaxed);
                let ceiling = budget.saturating_add(insert_slack(budget).max(len));
                let next = cur.checked_add(len)?;
                let oversize = self.counters.oversize_bytes.load(Ordering::Relaxed);
                (next.saturating_sub(oversize) <= ceiling).then_some(next)
            })
            .is_ok()
    }

    fn enforce_budget(&self) {
        // Single-flight: enforcement runs synchronously on whichever thread
        // trips it (every insert), and concurrent passes would
        // convoy on the queue mutex doing redundant scans of the same
        // candidates. One pass at a time reaches the budget just as well;
        // skipped callers hand their bytes to the in-progress pass through
        // `enforce_pending`. A poisoned claim means a prior pass panicked.
        // Recover and keep enforcing rather than silently disabling the
        // budget for the process's lifetime.
        let guard = match self.enforcing.try_lock() {
            Ok(guard) => guard,
            Err(std::sync::TryLockError::WouldBlock) => {
                // Release pairs with the holder's Acquire: any `resident_bytes`
                // bump this caller made must be visible to the re-read.
                self.enforce_pending.store(true, Ordering::Release);
                return;
            }
            Err(std::sync::TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
        };
        loop {
            self.enforce_budget_inner();
            #[cfg(test)]
            testing::run_enforce_budget_hook();
            // A caller turned away since this pass's counter reads may have
            // left bytes unenforced; re-run rather than drop them. The Acquire
            // pairs with the turned-away Release so the re-read sees the bump,
            // and this swap is the only place the flag is cleared, so no set
            // can be lost.
            //
            // NOTE: a caller turned away between this swap and `drop(guard)`
            // sets the flag but finds no re-reader. That residual window is a
            // few instructions wide, versus the whole pass before.
            if !self.enforce_pending.swap(false, Ordering::Acquire) {
                break;
            }
        }
        drop(guard);
        // Inline evictions above may have grown the compressed tier.
        self.enforce_or_defer_compressed_cap();
    }

    /// Bytes budget enforcement can actually reclaim: resident bytes minus
    /// heap-backed (oversize and class-exhaustion) chunks, which hold no
    /// slot and can never be evicted. Enforcing against raw resident bytes
    /// would, once unevictable bytes alone exceed the budget, compress
    /// every slotted chunk on arrival forever.
    fn evictable_bytes(&self) -> u64 {
        self.counters
            .resident_bytes
            .load(Ordering::Relaxed)
            .saturating_sub(self.counters.oversize_bytes.load(Ordering::Relaxed))
    }

    fn enforce_budget_inner(&self) {
        self.prune_queues();
        // Deepest band first: deep chunks are the coldest, and once eager
        // backing has visited them (same order) their eviction is a pure
        // page release. The youngest band is reached only when the deeper
        // bands cannot satisfy the budget, keeping young data's
        // die-before-write chance longest.
        //
        // The pass evicts at most the overage it saw on entry. Inserts that
        // land during the pass are left to the pass their own enforcement
        // request reruns (see `enforce_pending`), so one call does not chase
        // every other thread's inserts.
        let mut quota = self
            .evictable_bytes()
            .saturating_sub(self.budget_bytes.load(Ordering::Relaxed));
        for band in (0..DEPTH_BANDS).rev() {
            if quota == 0 || self.evictable_bytes() <= self.budget_bytes.load(Ordering::Relaxed) {
                return;
            }
            self.enforce_budget_band(band, &mut quota);
        }
    }

    fn enforce_budget_band(&self, band: usize, quota: &mut u64) {
        // The queue holds resident chunks only (entries for evicted chunks
        // are dropped on visit and never re-added), so a full pass is
        // proportional to the resident set. Visit each queued chunk at most
        // twice per call: a first visit may only clear the second-chance
        // bit, so a second is needed before an over-budget call is
        // guaranteed to evict every chunk it saw. The bound keeps contended
        // and in-flight entries from spinning this loop forever.
        let mut remaining = self.queue(band).len().saturating_mul(2);
        while remaining > 0
            && *quota > 0
            && self.evictable_bytes() > self.budget_bytes.load(Ordering::Relaxed)
        {
            remaining -= 1;
            let popped = self.queue(band).pop_front();
            let Some(weak) = popped else {
                break;
            };
            let Some(meta) = weak.upgrade() else {
                continue;
            };
            let mut inline = false;
            let requeue = {
                // `try_lock`: a chunk mid-eviction or mid-read holds its
                // lock for milliseconds; skipping it beats convoying every
                // budget enforcer in the process behind one chunk's I/O.
                let Ok(mut state) = meta.state.try_lock() else {
                    self.queue(band).push_back(weak);
                    continue;
                };
                if state.freed {
                    false
                } else if matches!(state.residency, Residency::Evicted | Residency::Oversize) {
                    // Nothing to evict: drop the entry. A chunk re-enters
                    // the queue only when it becomes resident again (insert
                    // or re-admission), so the queue stays proportional to
                    // the resident set rather than accumulating every chunk
                    // ever evicted.
                    false
                } else if state.residency == Residency::WriteInFlight {
                    // Already handed off, by this pass or an earlier one,
                    // and charged then. Charging it again would end the pass
                    // before it reaches the overage it saw.
                    true
                } else if state.readers > 0 {
                    state.parked = true;
                    false
                } else if state.touched {
                    state.touched = false;
                    true
                } else if self.spill_handoff(&meta, &mut state) {
                    *quota = quota.saturating_sub(u64::cast_from(meta.len_bytes()));
                    // Stays queued while in flight; once the spill commits to
                    // `Evicted`, the next visit drops the entry.
                    true
                } else {
                    self.evict_locked(&meta, &mut state);
                    let evicted = state.residency == Residency::Evicted;
                    if evicted {
                        *quota = quota.saturating_sub(u64::cast_from(meta.len_bytes()));
                        inline = true;
                    }
                    !evicted
                }
            };
            if requeue {
                self.queue(band).push_back(weak);
            }
            // An inline eviction grows the compressed tier by one extent. A
            // single pass can evict a whole budget's worth when other threads
            // keep inserting, so the tier is trimmed between evictions, not
            // after the pass. Enforcement takes chunk locks itself, so this
            // runs after the victim's lock is released.
            if inline {
                self.enforce_or_defer_compressed_cap();
            }
        }
    }

    fn evict_locked(&self, meta: &Arc<ChunkMeta>, state: &mut ChunkState) {
        if state.freed || state.readers > 0 || (state.slot.is_none() && state.typed.is_none()) {
            return;
        }
        match state.residency {
            Residency::UnbackedResident => {
                // Inline eviction runs on whichever thread tripped the
                // budget, so the compression scratch must not stay parked
                // on it.
                let extent = match (state.slot, state.typed.as_deref()) {
                    (Some(slot), _) => {
                        // SAFETY: the slot belongs to this live chunk and the
                        // state lock is held, so nothing writes or releases
                        // the slot while this borrow is live.
                        let data = unsafe { self.slot_data(meta, slot) };
                        Extent::write(&self.extent_arena, data, meta.codec, Scratch::Shrink)
                    }
                    (None, Some(body)) => {
                        let data = serialize_typed(body);
                        Extent::write(&self.extent_arena, &data, meta.codec, Scratch::Shrink)
                    }
                    (None, None) => unreachable!("checked above"),
                };
                self.counters
                    .evictions_compress
                    .fetch_add(1, Ordering::Relaxed);
                self.commit_extent(meta, state, extent);
            }
            Residency::BackedResident => {
                self.counters
                    .evictions_cheap
                    .fetch_add(1, Ordering::Relaxed);
            }
            Residency::WriteInFlight | Residency::Evicted | Residency::Oversize => return,
        }
        // `release_slot`'s precondition holds: the state lock is held, and
        // `!freed` and `readers == 0` were checked above under it.
        self.release_resident(meta, state);
        state.residency = Residency::Evicted;
    }

    /// Whether the next eviction should be handed to spill threads: enabled,
    /// and the queue is below the backpressure bound (beyond it, callers
    /// evict inline rather than growing an unbounded queue of still-resident
    /// chunks).
    fn spill_eligible(&self) -> bool {
        self.spill.enabled.load(Ordering::Relaxed)
            && usize::cast_from(self.spill.in_flight.load(Ordering::Relaxed)) < SPILL_IN_FLIGHT_MAX
    }

    /// Hands a `WriteInFlight` chunk to the spill threads.
    fn spill_schedule(&self, meta: Arc<ChunkMeta>) {
        self.counters
            .spill_scheduled
            .fetch_add(1, Ordering::Relaxed);
        self.spill.in_flight.fetch_add(1, Ordering::Relaxed);
        self.spill
            .evictions_in_flight
            .fetch_add(1, Ordering::Relaxed);
        self.spill_queue().push_back(meta);
        self.spill.cv.notify_one();
    }

    /// Performs an eviction popped from the spill queue.
    fn spill_evict(&self, meta: &Arc<ChunkMeta>) {
        self.spill_process(meta, SpillKind::Evict);
        self.spill
            .evictions_in_flight
            .fetch_sub(1, Ordering::Relaxed);
        self.spill.in_flight.fetch_sub(1, Ordering::Relaxed);
    }

    /// Spill-thread main loop. The thread owns an `Arc<PoolInner>`, so the
    /// pool (a process-wide singleton in production) lives as long as its
    /// threads. Queued (budget-driven) evictions take priority; with eager
    /// backing enabled, idle threads compress unbacked chunks to
    /// `BackedResident` instead of parking, and park with a timeout once
    /// everything reachable is backed.
    fn spill_worker(self: Arc<Self>) {
        let mut hinted_retry = std::time::Instant::now();
        loop {
            if self.spill.stop.load(Ordering::Relaxed) {
                return;
            }
            self.spill_trim(&mut hinted_retry);
            self.spill_file_upkeep();
            let popped = self.spill_queue().pop_front();
            if let Some(meta) = popped {
                self.spill_evict(&meta);
                continue;
            }
            if self.spill.eager.load(Ordering::Relaxed) && self.back_one() {
                continue;
            }
            // Nothing to evict or back: park. Re-checking emptiness under
            // the queue lock closes the lost-wakeup window (hand-offs push
            // under this lock before notifying); the timeout backstops
            // everything else (fresh inserts, tier growth, lost notifies).
            let queue = self.spill_queue();
            if queue.is_empty() {
                let _ = self
                    .spill
                    .cv
                    .wait_timeout(queue, SPILL_PARK_TIMEOUT)
                    .expect("spill queue poisoned");
            }
        }
    }

    /// The spill loop's compressed-tier trim. Tier-2 pageouts ride the spill
    /// threads: every pass through the loop (job completion, condvar wakeup,
    /// park timeout) trims the compressed tier if needed, at a single atomic
    /// load when under cap. While the file store's full hint is set, a pass
    /// runs only once `hinted_retry` has passed, which then moves one
    /// [`SPILL_PARK_TIMEOUT`] ahead.
    fn spill_trim(&self, hinted_retry: &mut std::time::Instant) {
        if self.full_hint.load(Ordering::Relaxed) {
            // Every worker-side `notify_one` wakes a spill thread, and a busy
            // spill queue keeps it from parking, so keying the retry on the
            // park's timeout would let wakeups drive a pass per job while the
            // store can take nothing.
            let now = std::time::Instant::now();
            if now < *hinted_retry {
                return;
            }
            *hinted_retry = now + SPILL_PARK_TIMEOUT;
        }
        self.enforce_compressed_cap(Pass::Background);
    }

    /// Re-derives the file store's capacity and releases warm file store
    /// slots, each when due. The first spill thread to see one due claims
    /// its interval.
    fn spill_file_upkeep(&self) {
        let ExtentStore::File(store) = &self.store else {
            return;
        };
        let now = std::time::Instant::now();
        let (refresh, release) = {
            let mut release = self.file_release();
            let refresh = now >= release.refresh_due;
            if refresh {
                release.refresh_due = now + FILE_CAPACITY_REFRESH_INTERVAL;
            }
            // A zero interval would release on every spill-loop wakeup and
            // punch the warm slots demotions are about to reuse.
            let due = release.bytes_per_class != 0
                && !release.interval.is_zero()
                && release.due.is_some_and(|due| now >= due);
            if due {
                release.due = now.checked_add(release.interval);
            }
            (refresh, due.then_some(release.bytes_per_class))
        };
        if refresh {
            store.refresh_capacity();
        }
        if let Some(bytes_per_class) = release {
            store.release_warm(bytes_per_class);
        }
    }

    fn file_release(&self) -> MutexGuard<'_, FileRelease> {
        self.file_release.lock().expect("file release poisoned")
    }

    /// Eagerly compresses one unbacked chunk from the eviction queues into
    /// `BackedResident`, returning whether a chunk was backed — `false`
    /// means nothing was actionable (queues empty, or the bounded scans
    /// found only already-backed, in-flight, contended, or stale entries)
    /// and the caller should park rather than rescan. Bands are visited
    /// deepest first, mirroring eviction order so the chunks evicted first
    /// are the ones whose backing is already pre-paid.
    fn back_one(&self) -> bool {
        for band in (0..DEPTH_BANDS).rev() {
            if self.back_one_from(band) {
                return true;
            }
        }
        false
    }

    /// One bounded backing scan over a single band's queue. Non-actionable
    /// entries are requeued or dropped per the same rules budget
    /// enforcement uses, except that the second-chance `touched` bit is
    /// left alone — backing is not an eviction and must not consume a
    /// chunk's reprieve.
    fn back_one_from(&self, band: usize) -> bool {
        for _ in 0..16 {
            let popped = self.queue(band).pop_front();
            let Some(weak) = popped else {
                return false;
            };
            let Some(meta) = weak.upgrade() else {
                continue;
            };
            {
                let Ok(mut state) = meta.state.try_lock() else {
                    self.queue(band).push_back(weak);
                    continue;
                };
                if state.freed {
                    continue;
                }
                match state.residency {
                    Residency::Evicted | Residency::Oversize => {
                        continue;
                    }
                    Residency::UnbackedResident => {
                        state.residency = Residency::WriteInFlight;
                    }
                    Residency::BackedResident | Residency::WriteInFlight => {
                        self.queue(band).push_back(weak);
                        continue;
                    }
                }
            }
            self.spill.in_flight.fetch_add(1, Ordering::Relaxed);
            self.spill_process(&meta, SpillKind::Back);
            self.spill.in_flight.fetch_sub(1, Ordering::Relaxed);
            // The chunk remains an eviction candidate (now a cheap one).
            self.queue(band).push_back(weak);
            return true;
        }
        false
    }

    /// Performs (or cancels) one scheduled compression. Runs on spill
    /// threads only. Lock discipline: the chunk lock is held only to validate
    /// and to commit, never across the compression or the `pageout`
    /// reclaim, which are the multi-millisecond costs this path exists to
    /// keep off budget-enforcing threads.
    fn spill_process(&self, meta: &Arc<ChunkMeta>, kind: SpillKind) {
        // Validate under the lock, then release it for the I/O. The slot is
        // captured under the lock and remains owned by this chunk for the
        // unlocked compression: in `WriteInFlight`, eviction skips the chunk
        // and `ChunkHandle::drop` defers slot release to this thread.
        let source: Result<u32, Vec<u64>>;
        {
            let mut state = meta.state();
            if state.freed {
                // Freed while queued: the deferred cleanup is ours, and the
                // chunk dies without ever compressing — the write-behind
                // cancellation window. `ChunkHandle::drop` already counted
                // the free and the live-chunks decrement.
                self.counters
                    .spill_cancelled
                    .fetch_add(1, Ordering::Relaxed);
                self.counters.writes_elided.fetch_add(1, Ordering::Relaxed);
                self.release_resident(meta, &mut state);
                return;
            }
            if state.residency != Residency::WriteInFlight {
                return;
            }
            // A typed body is serialized here, under the lock: the
            // serialization is one copy, and compressing the copy below needs
            // no lock.
            source = match (state.slot, state.typed.as_deref()) {
                (Some(slot), _) => Ok(slot),
                (None, Some(body)) => Err(serialize_typed(body)),
                (None, None) => unreachable!("write-in-flight chunk holds a slot or a body"),
            };
        }
        let data = match &source {
            // SAFETY: the chunk is live (the queue holds an `Arc`) and in
            // `WriteInFlight`, so the slot is not recycled (`ChunkHandle::drop`
            // defers slot release to this thread in that state) and its
            // contents are immutable; concurrent copy-out reads take the
            // state lock and read the slot, but nothing writes it.
            Ok(slot) => unsafe { self.slot_data(meta, *slot) },
            Err(words) => &words[..],
        };
        // Spill threads see a steady job stream, so they keep the grown
        // compression scratch for the next job.
        let extent = Extent::write(&self.extent_arena, data, meta.codec, Scratch::Retain);
        let mut state = meta.state();
        if state.freed {
            // Freed during compression: the extent is garbage; cleanup is
            // ours as above. Compression ran, so this is not an elided free.
            self.counters
                .spill_cancelled
                .fetch_add(1, Ordering::Relaxed);
            self.release_resident(meta, &mut state);
            return;
        }
        self.commit_extent(meta, &mut state, extent);
        match kind {
            SpillKind::Back => {
                // The slot stays for write-behind: the chunk remains
                // readable, and the extent makes a later budget eviction a
                // pure page release.
                self.counters.eager_backs.fetch_add(1, Ordering::Relaxed);
                state.residency = Residency::BackedResident;
            }
            SpillKind::Evict => {
                // `release_slot`'s precondition holds: the state lock is
                // held, `!freed` was observed under it, and `readers` is zero
                // because `spill_handoff` requires that and `read_in_place`
                // declines a `WriteInFlight` chunk.
                self.counters
                    .evictions_compress
                    .fetch_add(1, Ordering::Relaxed);
                self.counters
                    .spill_evicted_bytes
                    .fetch_add(u64::cast_from(meta.len_bytes()), Ordering::Relaxed);
                self.release_resident(meta, &mut state);
                state.residency = Residency::Evicted;
            }
        };
        // The fresh resident extent may put the tier over its cap. The spill
        // loop trims once per iteration, so a spill thread alternates one
        // eviction with one demotion. A trim here as well would demote twice
        // per eviction, with `in_flight` still counting this job, which
        // pushes evictions inline onto the threads that trip the budget.
    }

    /// Releases whichever resident form the chunk holds, its slot or its
    /// typed body, under [`PoolInner::release_slot`]'s precondition.
    fn release_resident(&self, meta: &ChunkMeta, state: &mut ChunkState) {
        if state.slot.is_some() {
            self.release_slot(meta, state);
        } else if let Some(body) = state.typed.take() {
            drop(body);
            let len_bytes = u64::cast_from(meta.len_bytes());
            self.counters
                .resident_bytes
                .fetch_sub(len_bytes, Ordering::Relaxed);
            self.counters
                .typed_resident_bytes
                .fetch_sub(len_bytes, Ordering::Relaxed);
        }
    }

    /// Releases `state`'s slot — slot returned to the region free list,
    /// physical pages discarded unless the slot joins the bounded warm pool —
    /// and decrements resident bytes. Releasing pages beyond the warm pool is
    /// what keeps RSS aligned with the `resident_bytes` gauge the budget
    /// enforcer trusts; the warm pool relaxes that alignment by an explicit,
    /// bounded amount (`warm_bytes`, capped at a fraction of the budget) so
    /// slot reuse faults no pages and skips the kernel's page zeroing.
    ///
    /// Precondition: the caller holds the chunk's state lock, and no
    /// reference into the slot exists. That takes `readers == 0`, since a
    /// [`SlotRead`] borrows the slot without the lock. Copy-out reads borrow
    /// it only under the lock, and a `WriteInFlight` chunk's unlocked
    /// compression read belongs to the spill thread, which is the only
    /// caller that releases the slot in that state. This is what makes the
    /// `dontneed` below sound, and what makes keeping a warm slot's stale
    /// contents safe: the slot's next occupant fully overwrites every byte
    /// it reads, satisfying the contents-undefined contract either way.
    fn release_slot(&self, meta: &ChunkMeta, state: &mut ChunkState) {
        let slot = state.slot.take().expect("slotted chunk");
        let region = self.region_of(meta);
        track_free(region.slot_ptr(slot));
        let warm = self.try_keep_warm(region.class_size());
        if !warm {
            // SAFETY: no reference into the slot exists (the function-level
            // precondition, established under the held state lock).
            unsafe {
                region::dontneed(region.slot_ptr(slot), region.class_size());
            }
        }
        region.free(slot, warm);
        self.counters
            .resident_bytes
            .fetch_sub(u64::cast_from(meta.len_bytes()), Ordering::Relaxed);
    }

    fn warm_cap(&self) -> u64 {
        warm_cap(self.budget_bytes.load(Ordering::Relaxed))
    }

    /// Cools warm free slots until `warm_bytes` falls to the warm cap. A
    /// budget shrink lowers the cap, and warm capacity is checked only when
    /// a slot is freed, so without this pass slots parked under the old cap
    /// would hold their pages until same-class reuse happened to drain them,
    /// exactly when the shrink wanted the memory back.
    fn trim_warm_pool(&self) {
        let mut over = self
            .counters
            .warm_bytes
            .load(Ordering::Relaxed)
            .saturating_sub(self.warm_cap());
        for region in &self.regions {
            if over == 0 {
                return;
            }
            let cooled = u64::cast_from(region.cool_warm_slots(usize::cast_from(over)));
            self.counters
                .warm_bytes
                .fetch_sub(cooled, Ordering::Relaxed);
            over = over.saturating_sub(cooled);
        }
    }

    /// Claims warm-pool capacity for a slot of `class_size` bytes, returning
    /// whether the slot may keep its pages. The RSS overshoot the warm pool
    /// introduces is bounded by [`PoolInner::warm_cap`] and visible as the
    /// `warm_bytes` stat.
    fn try_keep_warm(&self, class_size: usize) -> bool {
        let cap = self.warm_cap();
        let class_bytes = u64::cast_from(class_size);
        self.counters
            .warm_bytes
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                (cur + class_bytes <= cap).then_some(cur + class_bytes)
            })
            .is_ok()
    }

    /// Allocates a slot in `class` for a payload of `len_bytes` with
    /// warm-pool accounting (a warm allocation is counted as a reuse and
    /// trimmed to the payload), or `None` when the class has no free slot.
    fn try_alloc_slot(&self, class: usize, len_bytes: usize) -> Option<u32> {
        let (index, warm) = self.regions[class].alloc()?;
        track_alloc(self.regions[class].slot_ptr(index), len_bytes, false);
        if warm {
            let class_bytes = u64::cast_from(self.regions[class].class_size());
            self.counters
                .warm_bytes
                .fetch_sub(class_bytes, Ordering::Relaxed);
            self.counters.warm_reuses.fetch_add(1, Ordering::Relaxed);
            // A warm slot keeps the prior occupant's resident pages, which
            // may extend past the new payload while the ledger credits only
            // `len_bytes`.
            self.trim_slot_tail(class, index, len_bytes);
        }
        Some(index)
    }

    /// Releases a slot's pages beyond the first `len_bytes` (rounded up to
    /// a page), so a slot reused for a smaller payload does not keep its
    /// prior occupant's tail pages resident with no bytes in the ledger to
    /// answer for them.
    ///
    /// Precondition: the caller exclusively owns the slot (freshly
    /// allocated, or taken from a victim under the victim's state lock)
    /// with no reference into it.
    fn trim_slot_tail(&self, class: usize, slot: u32, len_bytes: usize) {
        let region = &self.regions[class];
        // Hugepage-class slots trim at huge-page granularity: a base-page
        // trim would split the slot's `MADV_HUGEPAGE` folios, and khugepaged
        // may later re-collapse a partially trimmed range, re-instantiating
        // pages the ledger counts as released. Whole-folio trims leave no
        // partial folio to split or resurrect.
        let granule = if region.class_size() >= region::HUGE_PAGE {
            region::HUGE_PAGE
        } else {
            region::page_size()
        };
        let keep = len_bytes.next_multiple_of(granule).min(region.class_size());
        let tail = region.class_size() - keep;
        if tail == 0 {
            return;
        }
        // SAFETY: the caller exclusively owns the slot per the
        // precondition, and `keep + tail` is exactly the class size, so the
        // range stays within the slot.
        unsafe {
            region::dontneed(region.slot_ptr(slot).add(keep), tail);
        }
    }

    /// Allocates a slot in `class` for an insert: as
    /// [`PoolInner::try_alloc_slot`], with an exhausted class counted as a
    /// heap fallback for a `len_bytes` payload (warned about once). `None`
    /// means the caller must degrade to the heap.
    fn alloc_slot(&self, class: usize, len_bytes: usize) -> Option<u32> {
        match self.try_alloc_slot(class, len_bytes) {
            Some(index) => Some(index),
            None => {
                self.counters
                    .slot_exhausted_fallbacks
                    .fetch_add(1, Ordering::Relaxed);
                static EXHAUSTED_ONCE: std::sync::Once = std::sync::Once::new();
                EXHAUSTED_ONCE.call_once(|| {
                    tracing::warn!(
                        len_bytes,
                        "buffer pool size class exhausted; falling back to heap chunks \
                         (raise the pool's per-class virtual reservation)",
                    );
                });
                None
            }
        }
    }

    /// Acquires a slot for re-admitting an evicted chunk, from free budget
    /// headroom or by stealing a clean backed victim's slot, never by
    /// evicting or compressing anything. `None` counts a denied admission.
    /// On success the admitted chunk's resident-bytes accounting and the
    /// admission counter are settled, and the caller (who holds the chunk's
    /// state lock) owns the slot: its contents are unspecified (fresh,
    /// warm, or the victim's stale bytes) and must be fully overwritten.
    fn admit_slot(&self, meta: &ChunkMeta) -> Option<u32> {
        let class = meta.class.expect("evicted chunk has a class");
        let len_bytes = u64::cast_from(meta.len_bytes());
        // Free budget first: reserve the bytes, then a slot. The
        // reservation never pushes resident bytes past the budget, and a
        // class with no free slot hands the reservation back rather than
        // evicting anything to make room. The headroom test uses evictable
        // bytes, matching budget enforcement: unevictable heap-backed bytes
        // must not permanently veto budget-path admissions the enforcer
        // would never need to undo.
        let reserved = self
            .counters
            .resident_bytes
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                // Loaded inside the closure so a CAS retry sees oversize
                // frees that landed since the last attempt.
                let oversize = self.counters.oversize_bytes.load(Ordering::Relaxed);
                let next = cur.checked_add(len_bytes)?;
                (next.saturating_sub(oversize) <= self.budget_bytes.load(Ordering::Relaxed))
                    .then_some(next)
            })
            .is_ok();
        if reserved {
            if let Some(slot) = self.try_alloc_slot(class, meta.len_bytes()) {
                self.counters
                    .admissions_budget
                    .fetch_add(1, Ordering::Relaxed);
                return Some(slot);
            }
            self.counters
                .resident_bytes
                .fetch_sub(len_bytes, Ordering::Relaxed);
        }
        if let Some(slot) = self.steal_clean_victim(class, meta.len_bytes()) {
            // The slot's physical pages transfer deliberately, but only up
            // to the admitted payload: the victim's pages past it would
            // stay resident with no ledger bytes to answer for them.
            self.trim_slot_tail(class, slot, meta.len_bytes());
            // The slot changes owner without passing through the region:
            // end the victim's allocation and start the admitted chunk's.
            let ptr = self.regions[class].slot_ptr(slot);
            track_free(ptr);
            track_alloc(ptr, meta.len_bytes(), false);
            self.counters
                .admissions_steal
                .fetch_add(1, Ordering::Relaxed);
            return Some(slot);
        }
        self.counters
            .admissions_denied
            .fetch_add(1, Ordering::Relaxed);
        None
    }

    /// Takes the slot of a clean victim in `class` for an admitted payload
    /// of `admitted_len_bytes`: a `BackedResident` chunk with a clear
    /// touched bit, whose extent already duplicates its slot, so the victim
    /// transitions to `Evicted` with zero I/O, its extent intact, and its
    /// queue entry dropped. The returned slot keeps its physical pages (no
    /// `dontneed`, no free-list round trip); they hold the victim's stale
    /// bytes. `None` when the bounded scan finds no such victim, or none
    /// whose growth the budget can absorb.
    ///
    /// The caller holds its own chunk's state lock. The scan follows the
    /// enforcement discipline (deepest band first, queue guard dropped
    /// before any chunk lock, victims only ever `try_lock`ed), which is
    /// what keeps the chunk-lock-while-probing-chunk-lock window
    /// deadlock-free: two admitters stealing toward each other both fail
    /// the `try_lock` and skip. Unlike enforcement, the scan rotates
    /// unsuitable entries (touched, wrong class, unbacked) to the back
    /// without spending touched bits, shuffling FIFO order the way the
    /// backing scan does.
    fn steal_clean_victim(&self, class: usize, admitted_len_bytes: usize) -> Option<u32> {
        // Bound on entries examined, per band rather than shared across the
        // scan: a deep band dense with touched resident chunks would
        // otherwise spend the whole scan on hopeless candidates and starve
        // the shallower bands where eager backing stocks the clean victims.
        // Eight visits absorb a few lock-busy or freshly touched entries
        // without degrading a hopeless scan into a full queue walk.
        const VISITS_PER_BAND: usize = 8;
        for band in (0..DEPTH_BANDS).rev() {
            let mut visits = VISITS_PER_BAND;
            while visits > 0 {
                let popped = self.queue(band).pop_front();
                let Some(weak) = popped else {
                    // Band exhausted; the next band has its own budget.
                    break;
                };
                let Some(meta) = weak.upgrade() else {
                    // Stale entries drop for free and do not spend a visit.
                    continue;
                };
                visits -= 1;
                let Ok(mut state) = meta.state.try_lock() else {
                    self.queue(band).push_back(weak);
                    continue;
                };
                if state.freed {
                    continue;
                }
                match state.residency {
                    // Entries for non-resident chunks drop, as in
                    // enforcement.
                    Residency::Evicted | Residency::Oversize => continue,
                    Residency::UnbackedResident | Residency::WriteInFlight => {
                        self.queue(band).push_back(weak);
                        continue;
                    }
                    Residency::BackedResident => {}
                }
                // A typed victim has no slot to hand over.
                if state.touched
                    || state.readers > 0
                    || meta.class != Some(class)
                    || state.slot.is_none()
                {
                    self.queue(band).push_back(weak);
                    continue;
                }
                // Settle the ledger in one step: the victim's bytes out, the
                // admitted payload's in. A steal that grows resident bytes
                // is an admission and must fit the budget (against evictable
                // bytes, as everywhere); a shrinking steal always may
                // proceed. On failure the victim is requeued untouched.
                let victim_len = u64::cast_from(meta.len_bytes());
                let admitted_len = u64::cast_from(admitted_len_bytes);
                let settled = self
                    .counters
                    .resident_bytes
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                        let next = cur.checked_add(admitted_len)?.saturating_sub(victim_len);
                        let oversize = self.counters.oversize_bytes.load(Ordering::Relaxed);
                        (next <= cur
                            || next.saturating_sub(oversize)
                                <= self.budget_bytes.load(Ordering::Relaxed))
                        .then_some(next)
                    })
                    .is_ok();
                if !settled {
                    self.queue(band).push_back(weak);
                    continue;
                }
                let slot = state.slot.take().expect("backed chunk has a slot");
                state.residency = Residency::Evicted;
                return Some(slot);
            }
        }
        None
    }

    /// Capacity of the compressed-resident tier: the RSS target's headroom
    /// above the slot budget, the insertion slack currently in use, and the
    /// warm cap. With no target set the tier has zero capacity, so extents
    /// page out as soon as they are written.
    fn compressed_cap(&self) -> u64 {
        let target = self.rss_target_bytes.load(Ordering::Relaxed);
        let budget = self.budget_bytes.load(Ordering::Relaxed);
        let floor = budget
            .saturating_add(self.insert_slack_in_use(budget))
            .saturating_add(self.warm_cap());
        target.saturating_sub(floor)
    }

    /// Whether the compressed tier holds more than `over` bytes, counted as
    /// enforcement counts it for the store.
    fn compressed_tier_above(&self, over: u64) -> bool {
        match &self.store {
            ExtentStore::Swap => self.counters.extent_resident_bytes.load(Ordering::Relaxed) > over,
            // Heap-fallback extents are never demoted, so they do not keep a
            // pass walking the queue.
            ExtentStore::File(_) => self.reclaimable_resident() > over,
        }
    }

    /// Slot bytes reserved above `budget` by insertions that outran
    /// enforcement, at most [`insert_slack`]. Oversize payloads live on the
    /// heap and are excluded, as in [`PoolInner::reserve_insert`].
    fn insert_slack_in_use(&self, budget: u64) -> u64 {
        let resident = self.counters.resident_bytes.load(Ordering::Relaxed);
        let oversize = self.counters.oversize_bytes.load(Ordering::Relaxed);
        resident
            .saturating_sub(oversize)
            .saturating_sub(budget)
            .min(insert_slack(budget))
    }

    /// Counts a newly resident extent (written, or revived by a read)
    /// against the compressed tier. A reclaimable extent additionally
    /// enqueues its chunk for RSS-target enforcement; an unreclaimable one
    /// (a heap-fallback extent, which is never advised out) counts against
    /// the unreclaimable gauge instead and stays out of the queue, so
    /// enforcement never walks entries it cannot act on. Callers hold the
    /// chunk's state lock with the extent present and resident, and follow
    /// up with [`PoolInner::enforce_compressed_cap`] once the lock is
    /// released.
    ///
    /// Invariant: `extent_resident_bytes` equals the sum of `alloc_size`
    /// over live chunks' extents whose `is_resident()` is true, and
    /// `extent_residents` counts those extents; `extent_unreclaimable_bytes`
    /// is the subset whose `pageout_capped()` is true. A freed chunk's
    /// `Demoting` extent stays counted until its demoter's commit releases
    /// it. This method, [`PoolInner::note_extent_reclaimable`],
    /// [`PoolInner::note_extent_released`], the pageout arms in
    /// [`PoolInner::enforce_compressed_cap`], and the demotion commit in
    /// [`PoolInner::demote`] are the only adjusters. Every flag flip pairs
    /// with one of them under the chunk's state lock.
    ///
    /// Likewise `extent_file_bytes` equals the sum of `file_bytes()` over
    /// live chunks' extents. The demotion commit adds to it and
    /// [`PoolInner::release_extent`] subtracts, each under the chunk's state
    /// lock.
    fn note_extent_resident(&self, meta: &Arc<ChunkMeta>, extent_alloc: usize, reclaimable: bool) {
        self.counters
            .extent_resident_bytes
            .fetch_add(u64::cast_from(extent_alloc), Ordering::Relaxed);
        self.extent_residents.fetch_add(1, Ordering::Relaxed);
        if reclaimable {
            self.enqueue_extent(meta, extent_alloc);
        } else {
            self.counters
                .extent_unreclaimable_bytes
                .fetch_add(u64::cast_from(extent_alloc), Ordering::Relaxed);
        }
    }

    /// Returns a retry-capped resident extent to the reclaimable set after a
    /// read restored its pageout budget: uncounts it from the unreclaimable
    /// gauge and re-enqueues its chunk for RSS-target enforcement. The
    /// caller holds the chunk's state lock with the extent present, resident,
    /// and no longer `pageout_capped()`.
    fn note_extent_reclaimable(&self, meta: &Arc<ChunkMeta>, extent_alloc: usize) {
        self.counters
            .extent_unreclaimable_bytes
            .fetch_sub(u64::cast_from(extent_alloc), Ordering::Relaxed);
        self.enqueue_extent(meta, extent_alloc);
    }

    /// Enqueues a reclaimable resident extent for RSS-target enforcement.
    fn enqueue_extent(&self, meta: &Arc<ChunkMeta>, extent_alloc: usize) {
        self.prune_extent_queue();
        self.extent_queue()
            .push_back(ExtentEntry::new(meta, extent_alloc));
        // Without spill threads only an inline pass would demote this
        // extent, and the set hint suppresses those. The probe runs only
        // while the hint is set.
        if let ExtentStore::File(store) = &self.store {
            if self.full_hint.load(Ordering::Relaxed)
                && store
                    .class_for(extent_alloc)
                    .is_some_and(|class| store.can_alloc(class))
            {
                self.full_hint.store(false, Ordering::Relaxed);
            }
        }
    }

    /// Uncounts a resident extent that is being dropped (chunk freed or
    /// degraded). Its queue entry goes stale and is dropped on visit or by
    /// [`PoolInner::prune_extent_queue`].
    fn note_extent_released(&self, extent: &Extent) {
        if extent.is_resident() {
            self.counters
                .extent_resident_bytes
                .fetch_sub(u64::cast_from(extent.alloc_size()), Ordering::Relaxed);
            self.extent_residents.fetch_sub(1, Ordering::Relaxed);
            if extent.pageout_capped() {
                self.counters
                    .extent_unreclaimable_bytes
                    .fetch_sub(u64::cast_from(extent.alloc_size()), Ordering::Relaxed);
            }
        }
    }

    /// Drops a freed chunk's extent with its accounting, under the chunk's
    /// state lock. A `Demoting` extent stays in place, per `Home::Demoting`.
    fn release_extent(&self, state: &mut ChunkState) {
        let Some(extent) = &state.extent else {
            return;
        };
        if extent.is_demoting() {
            return;
        }
        if extent.is_reclaimable_arena() {
            self.counters
                .extent_demotions_elided
                .fetch_add(1, Ordering::Relaxed);
        }
        let file_bytes = extent.file_bytes();
        if let Some(file_bytes) = file_bytes {
            self.counters
                .extent_file_bytes
                .fetch_sub(u64::cast_from(file_bytes), Ordering::Relaxed);
        }
        self.note_extent_released(extent);
        // Dropping a `File` extent returns its file slot.
        state.extent = None;
        if file_bytes.is_some() {
            self.full_hint.store(false, Ordering::Relaxed);
        }
    }

    /// Drops extent-queue entries whose chunk has been freed, mirroring
    /// [`PoolInner::prune_queues`]: compact only when the queue outgrows
    /// all live resident extents (plus a small floor), so the cost
    /// amortizes to a constant per push. Enforcement drops stale entries
    /// too, but only while the tier is over capacity. A pool that stays
    /// under its compressed cap would otherwise accumulate an entry (and a
    /// pin on the dead chunk's allocation) per freed extent forever.
    fn prune_extent_queue(&self) {
        let live = usize::cast_from(self.extent_residents.load(Ordering::Relaxed));
        // Parked entries count as queued. Their count is read before the
        // queue lock, so the two locks are never held together.
        let parked = self.parked_classes.load(Ordering::Relaxed) != 0;
        let parked_len = if parked { self.parked_extents().len } else { 0 };
        let mut queue = self.extent_queue();
        if queue.len() + parked_len <= 2 * live + 16 {
            return;
        }
        queue.retain(|entry| entry.chunk.strong_count() > 0);
        drop(queue);
        if parked {
            let mut parked = self.parked_extents();
            let mut len = 0;
            for (class, entries) in parked.classes.iter_mut().enumerate() {
                entries.retain(|entry| entry.chunk.strong_count() > 0);
                if entries.is_empty() {
                    self.parked_classes
                        .fetch_and(!class_bit(class), Ordering::Relaxed);
                }
                len += entries.len();
            }
            parked.len = len;
        }
    }

    /// Sets aside `entry`, whose extent class `class` the store refused,
    /// until a pass finds the class placeable. A class beyond the bit mask
    /// is requeued at the back instead.
    fn park_extent(&self, class: usize, entry: ExtentEntry) {
        let bit = class_bit(class);
        if bit == 0 {
            self.extent_queue().push_back(entry);
            return;
        }
        let mut parked = self.parked_extents();
        if parked.classes.len() <= class {
            parked.classes.resize_with(class + 1, VecDeque::new);
        }
        parked.classes[class].push_back(entry);
        parked.len += 1;
        self.parked_classes.fetch_or(bit, Ordering::Relaxed);
    }

    /// Returns the parked entries of every class `store` can place now to
    /// the front of the extent queue, where they keep their age order ahead
    /// of the younger entries queued since.
    fn unpark_placeable(&self, store: &FileStore) {
        if self.parked_classes.load(Ordering::Relaxed) == 0 {
            return;
        }
        let mut returned = Vec::new();
        {
            let mut parked = self.parked_extents();
            for (class, entries) in parked.classes.iter_mut().enumerate() {
                if !entries.is_empty() && store.can_alloc(class) {
                    returned.extend(entries.drain(..));
                    self.parked_classes
                        .fetch_and(!class_bit(class), Ordering::Relaxed);
                }
            }
            parked.len -= returned.len();
        }
        let mut queue = self.extent_queue();
        for entry in returned.into_iter().rev() {
            queue.push_front(entry);
        }
    }

    /// Routes compressed-cap enforcement off latency-sensitive threads: with
    /// spill threads spawned, wakes one to perform the pageouts
    /// (`MADV_PAGEOUT` is synchronous reclaim, bounded per extent but not
    /// free at chunk rates). Without them, enforces inline unless the file
    /// store's full hint is set. The test is for
    /// thread existence, not `spill.enabled`: spawned threads trim the tier
    /// in their loop even with eviction hand-off disabled.
    ///
    /// Deferral makes the target eventually-enforced with bounded lag, and
    /// the backstop below bounds the lag: a caller finding the reclaimable
    /// tier at double its capacity enforces inline, so sustained creation
    /// cannot outrun trimming by more than one capacity's worth. In file
    /// mode the bound does not hold while the store's full hint is set or
    /// its writes are disabled. The backstop then defers to the spill
    /// threads, and the tier grows past the bound by whatever the store
    /// cannot take.
    fn enforce_or_defer_compressed_cap(&self) {
        if self.spill.threads.load(Ordering::Relaxed) > 0 {
            // The inline backstop keys on the bytes enforcement can actually
            // reclaim. Unreclaimable extents (retry-capped, heap-backed)
            // would otherwise hold the backstop permanently over threshold
            // and put a full enforcement pass on every caller. For the same
            // reason, a file store that cannot take a demotion right now
            // leaves the backstop to the spill threads.
            let stalled = match &self.store {
                ExtentStore::Swap => false,
                ExtentStore::File(store) => {
                    store.writes_disabled() || self.full_hint.load(Ordering::Relaxed)
                }
            };
            if !stalled && self.reclaimable_resident() > backstop_threshold(self.compressed_cap()) {
                self.enforce_compressed_cap(Pass::Inline);
            } else {
                self.spill.cv.notify_one();
            }
        } else if !self.full_hint.load(Ordering::Relaxed) {
            // Inline enforcement is the only demotion without spill threads,
            // and a pass over a store that took nothing last time would
            // repeat on every insert and eviction.
            self.enforce_compressed_cap(Pass::Inline);
        }
    }

    /// Bytes of resident extents RSS-target enforcement can push out.
    fn reclaimable_resident(&self) -> u64 {
        let resident = self.counters.extent_resident_bytes.load(Ordering::Relaxed);
        let unreclaimable = self
            .counters
            .extent_unreclaimable_bytes
            .load(Ordering::Relaxed);
        resident.saturating_sub(unreclaimable)
    }

    /// Pages out the oldest resident extents until the compressed tier falls
    /// to its capacity. The compression is already paid and the device write
    /// is the kernel's async writeback, so each pageout is one bounded
    /// madvise plus a page-table observation; spill threads run this between
    /// jobs, and other threads only when no spill threads exist (see
    /// [`PoolInner::enforce_or_defer_compressed_cap`]). Not single-flighted:
    /// concurrent passes pop disjoint victims. Visits are bounded by the
    /// queue's length at entry; stale entries (extent paged out, dropped, or
    /// chunk dead) are dropped. Incomplete extents are requeued with their
    /// accounting intact until their retry budget runs out, at which point
    /// they leave the queue with their bytes on the unreclaimable gauge, so
    /// the tier may settle above its capacity by the bytes the kernel
    /// declined to reclaim without enforcement re-walking them.
    ///
    /// In file mode each victim is demoted to the file store instead, per
    /// [`PoolInner::demote`]. A victim whose class the store cannot place
    /// moves to the back of the queue, and a store that can place no class
    /// or has writes disabled ends the pass. An inline file-mode pass with
    /// spill threads present stops at the [`backstop_threshold`], and a
    /// background file-mode pass stops per [`DEMOTION_PASS_BYTES`]. An inline
    /// file-mode pass with spill threads present also stops after
    /// [`DEMOTION_PASS_BYTES`].
    fn enforce_compressed_cap(&self, pass: Pass) {
        let cap = self.compressed_cap();
        let over = match (&self.store, pass) {
            // An inline pass leaves the tier at the backstop threshold, and
            // the spill threads demote the rest. This bounds a worker's write
            // work to the overage beyond the backstop. Without spill threads
            // nobody else would demote, so the pass goes down to the cap.
            (ExtentStore::File(_), Pass::Inline)
                if self.spill.threads.load(Ordering::Relaxed) > 0 =>
            {
                backstop_threshold(cap)
            }
            _ => cap,
        };
        let above = |inner: &PoolInner| inner.compressed_tier_above(over);
        // Under-cap is the common case: answer it with one atomic load and
        // no queue lock, so frequent callers (the spill loop) stay cheap.
        if !above(self) {
            return;
        }
        if let ExtentStore::File(store) = &self.store {
            self.unpark_placeable(store);
        }
        // File mode: whether this pass demoted an extent, whether the store
        // refused one, and whether a refusal ended the pass.
        let (mut demoted, mut refused, mut stopped) = (false, false, false);
        // File mode: the classes the store refused during this pass. Their
        // entries are parked without a lock or a store probe, so a pass
        // probes the store at most once per class.
        let mut refused_classes = 0u64;
        let mut remaining = self.extent_queue().len();
        let demotion_limit = match pass {
            Pass::Background if !self.spill_queue().is_empty() => 1,
            Pass::Background => DEMOTION_PASS_BYTES,
            Pass::Inline if self.spill.threads.load(Ordering::Relaxed) > 0 => DEMOTION_PASS_BYTES,
            // Without spill threads nobody else would demote.
            Pass::Inline => u64::MAX,
        };
        let mut demoted_bytes = 0u64;
        while remaining > 0 && above(self) {
            if demoted_bytes >= demotion_limit {
                break;
            }
            remaining -= 1;
            let popped = self.extent_queue().pop_front();
            let Some(entry) = popped else {
                break;
            };
            #[cfg(test)]
            testing::EXTENT_VISITS.with(|visits| visits.set(visits.get() + 1));
            let Some(meta) = entry.chunk.upgrade() else {
                continue;
            };
            if let ExtentStore::File(store) = &self.store {
                if let Some(class) = store.class_for(entry.alloc_size) {
                    if refused_classes & class_bit(class) != 0 {
                        self.park_extent(class, entry);
                        continue;
                    }
                }
            }
            // `try_lock`: a chunk mid-read or mid-compression holds its lock
            // for milliseconds; requeue rather than convoy behind it.
            let Ok(mut state) = meta.state.try_lock() else {
                self.extent_queue().push_back(entry);
                continue;
            };
            if let ExtentStore::File(store) = &self.store {
                let alloc_size = u64::cast_from(entry.alloc_size);
                match self.demote(store, &meta, state, entry, pass) {
                    Demotion::Committed => {
                        demoted = true;
                        demoted_bytes += alloc_size;
                    }
                    Demotion::Skipped => {}
                    Demotion::Refused(class) => {
                        refused = true;
                        refused_classes |= class_bit(class);
                    }
                    Demotion::Stopped => {
                        (refused, stopped) = (true, true);
                        break;
                    }
                    Demotion::WriteFailed => {
                        (refused, stopped) = (true, true);
                        break;
                    }
                }
                continue;
            }
            match &mut state.extent {
                Some(extent) if extent.is_resident() => {
                    if extent.pageout_capped() {
                        // A leftover entry for an already-capped extent (its
                        // capping transition below accounted it and dropped
                        // its entry): drop this one too. The read that
                        // restores the retry budget re-enqueues the chunk.
                    } else if extent.pageout() {
                        self.counters
                            .extent_resident_bytes
                            .fetch_sub(u64::cast_from(extent.alloc_size()), Ordering::Relaxed);
                        self.extent_residents.fetch_sub(1, Ordering::Relaxed);
                        self.counters
                            .extent_pageouts
                            .fetch_add(1, Ordering::Relaxed);
                    } else {
                        // The advice left pages resident. The extent keeps
                        // its full accounting (the ledger may over-count
                        // RSS, the safe direction).
                        self.counters
                            .extent_pageout_incomplete
                            .fetch_add(1, Ordering::Relaxed);
                        if extent.pageout_capped() {
                            // The retry budget just ran out: the extent
                            // leaves the queue and its bytes move to the
                            // unreclaimable gauge, so enforcement and the
                            // inline backstop stop chasing memory the kernel
                            // will not give back. A read that restores the
                            // budget re-counts and re-enqueues it.
                            self.counters
                                .extent_unreclaimable_bytes
                                .fetch_add(u64::cast_from(extent.alloc_size()), Ordering::Relaxed);
                        } else {
                            // Budget remains: keep the queue slot so later
                            // passes retry it up to the cap.
                            self.extent_queue().push_back(entry);
                        }
                    }
                }
                // Paged out already or dropped: the entry is stale. A later
                // resident event re-enqueues.
                _ => {}
            }
        }
        // Parked extents the store still cannot place keep the tier above
        // its cap like a refusal in this pass.
        if !refused && self.parked_classes.load(Ordering::Relaxed) != 0 && above(self) {
            refused = true;
        }
        if refused {
            self.counters
                .extent_file_full
                .fetch_add(1, Ordering::Relaxed);
            // A pass that demoted something may succeed again on the next
            // call, so it leaves the hint alone unless it stopped.
            if stopped || !demoted {
                self.full_hint.store(true, Ordering::Relaxed);
            }
        }
    }

    /// Demotes the extent of the chunk behind `state` to `store`, the file
    /// mode counterpart of the pageout arms of
    /// [`PoolInner::enforce_compressed_cap`]. `entry` is the chunk's popped
    /// queue entry, which this function requeues unless the entry is stale
    /// or the extent left the arena.
    ///
    /// The write runs without the chunk lock, with the extent `Demoting`
    /// (see `Home::Demoting` in `extent.rs`).
    fn demote(
        &self,
        store: &Arc<FileStore>,
        meta: &Arc<ChunkMeta>,
        mut state: MutexGuard<'_, ChunkState>,
        entry: ExtentEntry,
        pass: Pass,
    ) -> Demotion {
        let Some(extent) = state.extent.as_mut() else {
            // Dropped: the entry is stale.
            return Demotion::Skipped;
        };
        if !extent.is_reclaimable_arena() {
            // Demoted, being demoted by another pass, or heap-backed: the
            // entry is stale. A failed demotion requeues its own entry.
            return Demotion::Skipped;
        }
        let class = store
            .class_for(extent.comp_len())
            .expect("the file ladder fits every stored payload");
        assert_eq!(
            store.class_size(class),
            extent.alloc_size(),
            "the file store and the arena resolve the extent to different classes",
        );
        #[cfg(test)]
        testing::DEMOTION_PROBES.with(|probes| probes.set(probes.get() + 1));
        // NOTE: the allocation runs under the chunk lock and can punch holes
        // or `fallocate`, so this lock can be held across those syscalls. The
        // lock order permits it, since the store's locks are leaves.
        let file_slot = match store.can_alloc(class).then(|| store.alloc(class)) {
            Some(Ok(file_slot)) => file_slot,
            Some(Err(_)) | None => {
                drop(state);
                return self.refuse(store, class, entry);
            }
        };
        let source = extent.begin_demotion(file_slot);
        let alloc_size = extent.alloc_size();
        drop(state);

        #[cfg(test)]
        testing::run_demotion_hook();
        // SAFETY: the extent stays `Demoting` until the commit below, per
        // `Home::Demoting`: only this function moves it out of that home.
        let (crc, written) = unsafe { source.write(store) };
        // Counted here rather than at the commit, so that every write
        // counter covers the writes that reached the device, including those
        // whose chunk dies before the commit.
        if let Ok(write_bytes) = written {
            if pass == Pass::Inline {
                self.counters
                    .extent_file_writes_inline
                    .fetch_add(1, Ordering::Relaxed);
            }
            let by_codec = if meta.codec.is_identity() {
                &self.counters.extent_file_write_bytes_identity
            } else {
                &self.counters.extent_file_write_bytes_compressed
            };
            by_codec.fetch_add(u64::cast_from(write_bytes), Ordering::Relaxed);
        }

        let mut state = meta.state();
        if state.freed {
            // The chunk died mid-write. Its handle left the extent to this
            // commit, which returns both slots: the file slot to the store,
            // the arena slot through the extent's drop once it is back home.
            let mut extent = state.extent.take().expect("demoting extent stays in place");
            let file_slot = extent.abort_demotion();
            // NOTE: a write that failed `Full` already returned the file
            // slot, and freeing it again would list it free twice.
            if !matches!(written, Err(WriteError::Full)) {
                store.free(file_slot);
            }
            // A store with writes disabled stays unplaceable however many
            // slots are free.
            if !matches!(written, Err(WriteError::Disabled)) {
                self.full_hint.store(false, Ordering::Relaxed);
            }
            self.note_extent_released(&extent);
            drop(extent);
            return Demotion::Skipped;
        }
        let extent = state
            .extent
            .as_mut()
            .expect("demoting extent stays in place");
        match written {
            Ok(_) => {
                extent.commit_demotion(Arc::clone(store), crc);
                let file_bytes = u64::cast_from(store.class_size(class));
                self.full_hint.store(false, Ordering::Relaxed);
                self.counters
                    .extent_resident_bytes
                    .fetch_sub(u64::cast_from(alloc_size), Ordering::Relaxed);
                self.extent_residents.fetch_sub(1, Ordering::Relaxed);
                self.counters
                    .extent_pageouts
                    .fetch_add(1, Ordering::Relaxed);
                self.counters
                    .extent_file_bytes
                    .fetch_add(file_bytes, Ordering::Relaxed);
                Demotion::Committed
            }
            Err(WriteError::Full) => {
                // The store took the file slot back and lowered its
                // capacity, so this is a refusal like a failed allocation.
                let _ = extent.abort_demotion();
                drop(state);
                self.refuse(store, class, entry)
            }
            Err(WriteError::Disabled) => {
                // The store disabled its writes and counted the error. The
                // extent stays in the arena for good, and its entry returns
                // to the front as on a stopped pass.
                store.free(extent.abort_demotion());
                self.extent_queue().push_front(entry);
                Demotion::WriteFailed
            }
        }
    }

    /// Parks or requeues the entry of an extent whose `class` the store
    /// could not take.
    fn refuse(&self, store: &FileStore, class: usize, entry: ExtentEntry) -> Demotion {
        // `can_alloc` is per class: a full store may still place smaller
        // classes in its free capacity, or any class in a warm slot of that
        // class. While some class can allocate, the entry is parked so the
        // entries behind it get their turn, and later passes skip it until
        // its class fits. Requeued at the back instead, it would cost every
        // later pass a visit, which makes each pass linear in the number of
        // unplaceable extents. Otherwise no entry can succeed and the pass
        // ends, with the entry back at the front: every pass then stops at
        // this entry while the store stays full.
        if store.can_alloc_any() {
            self.park_extent(class, entry);
            return Demotion::Refused(class);
        }
        self.extent_queue().push_front(entry);
        Demotion::Stopped
    }

    /// If the chunk is a live `UnbackedResident` holding a slot and the
    /// spill threads have capacity, transitions it to `WriteInFlight` and
    /// hands it to them, returning `true`. The hand-off happens under the
    /// held state lock; the spill thread blocks on that lock only after this
    /// call returns and the caller releases it.
    fn spill_handoff(&self, meta: &Arc<ChunkMeta>, state: &mut ChunkState) -> bool {
        // The slot check excludes empty chunks, which are `UnbackedResident`
        // without a slot: handing one off would panic the spill thread on
        // the missing slot.
        if state.residency != Residency::UnbackedResident
            || state.freed
            || state.readers > 0
            || (state.slot.is_none() && state.typed.is_none())
            || !self.spill_eligible()
        {
            return false;
        }
        state.residency = Residency::WriteInFlight;
        self.spill_schedule(Arc::clone(meta));
        true
    }
}

impl ChunkHandle {
    /// Copies the whole contents into `dst` (cleared first), leaving the
    /// chunk's residency untouched: a resident slot is copied out directly,
    /// and an evicted extent decompresses straight into `dst` without
    /// allocating a slot. A read therefore never raises resident bytes,
    /// never converts the chunk's state, and hands out no reference into
    /// pool memory.
    ///
    /// The copy runs under the chunk's state lock, which is what makes the
    /// no-reference contract cheap: eviction takes the same lock, so there
    /// is no reader it could race. The exception is an extent demoted to
    /// file, whose read and decode run after the lock is released. The
    /// admitting variant is [`ChunkHandle::read_into_admit`].
    pub fn read_into(&self, dst: &mut Vec<u64>) {
        self.read_impl(0..self.meta.len, dst, false);
    }

    /// As [`ChunkHandle::read_into`], restricted to the word range `range`
    /// of the chunk's contents, which must lie within them. `dst` receives
    /// exactly the range.
    ///
    /// The range narrows only the copy into `dst`: the stored form is a
    /// whole compressed block, so a cold read still faults in or reads from
    /// file and decompresses the entire extent, and accounting is that of a
    /// whole-chunk read.
    pub fn read_range_into(&self, range: Range<usize>, dst: &mut Vec<u64>) {
        self.read_impl(range, dst, false);
    }

    /// As [`ChunkHandle::read_into`], except that an evicted chunk is
    /// re-admitted to `BackedResident` (its extent kept, its touched bit
    /// set) when a slot is available from free budget headroom or by
    /// stealing from a clean backed victim of the same size class, never by
    /// evicting or compressing anything. When neither source yields a slot
    /// the read is served as a plain decompress and the chunk stays
    /// evicted.
    ///
    /// For demand reads on probe paths, where the same chunk is likely to
    /// be read again. Merge, drain, and other consume-once paths should use
    /// [`ChunkHandle::read_into`] or [`ChunkHandle::take`]: admitting there
    /// churns the clean-victim stock that eager backing exists to build,
    /// evicting probe targets to house data about to die.
    pub fn read_into_admit(&self, dst: &mut Vec<u64>) {
        self.read_impl(0..self.meta.len, dst, true);
    }

    /// As [`ChunkHandle::read_into_admit`], restricted to the word range
    /// `range` per [`ChunkHandle::read_range_into`]. Admission is
    /// whole-chunk regardless of the range: the acquired slot holds the
    /// entire body.
    pub fn read_range_into_admit(&self, range: Range<usize>, dst: &mut Vec<u64>) {
        self.read_impl(range, dst, true);
    }

    /// Shared body of the copy-out reads: fills `dst` with the word range
    /// `range` of the chunk's contents under the chunk's state lock (the
    /// I/O of a plain read of a demoted extent runs after it),
    /// re-admitting an evicted chunk when `admit` is set and a slot is
    /// available. An empty range returns without locking or touching the
    /// chunk, like the whole-chunk read of an empty chunk always has.
    fn read_impl(&self, range: Range<usize>, dst: &mut Vec<u64>, admit: bool) {
        dst.clear();
        let meta = &*self.meta;
        assert!(
            range.start <= range.end && range.end <= meta.len,
            "range {range:?} exceeds the chunk's {} words",
            meta.len,
        );
        if range.is_empty() {
            return;
        }
        let mut state = meta.state();
        state.touched = true;
        let mut extent_revived = false;
        // A plain read of a demoted extent, which runs after the unlock.
        let mut unlocked_file_read = None;
        match state.residency {
            Residency::Oversize => {
                let payload = state.oversize.as_ref().expect("oversize chunk has payload");
                dst.extend_from_slice(&payload[range.start..range.end]);
            }
            Residency::Evicted => {
                let slot = if admit {
                    meta.pool.admit_slot(meta)
                } else {
                    None
                };
                let extent = state.extent.as_mut().expect("evicted chunk has an extent");
                meta.pool.counters.extent_bytes_read_by_band[band(meta.depth)]
                    .fetch_add(u64::cast_from(extent.comp_len()), Ordering::Relaxed);
                if extent.file_bytes().is_some() && extent.note_file_read() {
                    meta.pool
                        .counters
                        .extent_file_repeat_reads
                        .fetch_add(1, Ordering::Relaxed);
                }
                if slot.is_none() {
                    // Read after the unlock (sound per `PoolInner`'s lock
                    // doc), so budget enforcement and admission scans need
                    // not skip the chunk while it waits on the device.
                    unlocked_file_read = extent.file_location();
                }
                // Reading faults an in-memory extent's pages back in, so it
                // is re-counted against the compressed tier below. A file
                // read leaves the extent on file.
                let was_resident = extent.is_resident();
                let was_capped = extent.pageout_capped();
                let extent_alloc = extent.alloc_size();
                match slot {
                    None if unlocked_file_read.is_some() => {}
                    Some(slot) => {
                        // Admission: the extent decompresses straight into
                        // the acquired slot, fully overwriting its
                        // unspecified prior contents, and the caller's
                        // buffer is filled from the slot.
                        let region = meta.pool.region_of(meta);
                        // SAFETY: the slot was acquired for this chunk
                        // under its held state lock (freshly allocated, or
                        // transferred from the victim under the victim's
                        // lock), so it is exclusively owned with no other
                        // reference into it, and `len_bytes` fits the
                        // class.
                        let slot_bytes = unsafe {
                            std::slice::from_raw_parts_mut(region.slot_ptr(slot), meta.len_bytes())
                        };
                        extent.read_into(meta.codec, slot_bytes);
                        state.slot = Some(slot);
                        state.residency = Residency::BackedResident;
                        // SAFETY: the slot belongs to this chunk while the
                        // state lock is held (eviction and free both take
                        // it).
                        let src = unsafe { meta.pool.slot_data(meta, slot) };
                        dst.extend_from_slice(&src[range.start..range.end]);
                        // Resident again: rejoin the eviction candidates.
                        // A leftover entry from before the chunk's eviction
                        // stays sound (each entry is validated against the
                        // chunk's state on visit) but costs policy: two live
                        // entries give the enforcer two chances to spend
                        // this chunk's single touched bit, halving its
                        // second chance until one entry drains.
                        meta.pool
                            .queue(band(meta.depth))
                            .push_back(Arc::downgrade(&self.meta));
                    }
                    None => {
                        // The zero-fill ahead of the decompress is deliberate
                        // waste (~a tenth of the decompress cost): the extent
                        // read takes an initialized `&mut [u8]`, so skipping
                        // the fill would mean exposing uninitialized memory
                        // through a safe reference.
                        dst.resize(range.end - range.start, 0);
                        let bytes: &mut [u8] = bytemuck::cast_slice_mut(dst.as_mut_slice());
                        extent.read_range_into(
                            meta.codec,
                            meta.len_bytes(),
                            range.start * WORD_BYTES,
                            bytes,
                        );
                    }
                }
                // TODO: a sub-range read of a rangeable stored form (a
                // sub-block-framed codec) revives only part of the extent.
                // The whole-extent accounting below would then overcount and
                // needs a partial-revival variant.
                let is_resident = state
                    .extent
                    .as_ref()
                    .expect("evicted chunk has an extent")
                    .is_resident();
                if !was_resident && is_resident {
                    // Revived from the device: the decompress reset any
                    // retry budget, so the extent re-enters reclaimable.
                    meta.pool
                        .note_extent_resident(&self.meta, extent_alloc, true);
                    extent_revived = true;
                } else if was_capped {
                    // The decompress faulted every page and reset the
                    // pageout retry budget, so a retry-capped extent is
                    // reclaimable again. Heap-backed extents stay
                    // structurally capped and stay out of the queue.
                    let capped = state
                        .extent
                        .as_ref()
                        .expect("evicted chunk has an extent")
                        .pageout_capped();
                    if !capped {
                        meta.pool.note_extent_reclaimable(&self.meta, extent_alloc);
                        extent_revived = true;
                    }
                }
            }
            Residency::UnbackedResident | Residency::BackedResident | Residency::WriteInFlight => {
                match (state.slot, state.typed.as_deref()) {
                    (Some(slot), _) => {
                        // SAFETY: the slot belongs to this chunk while the
                        // state lock is held (eviction and free both take
                        // it).
                        let src = unsafe { meta.pool.slot_data(meta, slot) };
                        dst.extend_from_slice(&src[range.start..range.end]);
                    }
                    (None, Some(body)) if range == (0..meta.len) => {
                        dst.resize(meta.len, 0);
                        body.serialize_into(dst);
                    }
                    (None, Some(body)) => {
                        dst.extend_from_slice(&serialize_typed(body)[range.start..range.end]);
                    }
                    (None, None) => unreachable!("resident non-empty chunk holds a slot or a body"),
                }
            }
        }
        drop(state);
        if let Some(location) = unlocked_file_read {
            // The zero fill is deliberate, as in the locked plain read.
            dst.resize(range.end - range.start, 0);
            let bytes: &mut [u8] = bytemuck::cast_slice_mut(dst.as_mut_slice());
            location.read_range_into(meta.codec, meta.len_bytes(), range.start * 8, bytes);
        }
        // The read revived the extent's compressed pages; the tier may need
        // trimming. Enforcement locks chunk states itself, so it must run
        // after the unlock.
        if extent_revived {
            meta.pool.enforce_or_defer_compressed_cap();
        }
    }

    /// Runs `f` on the chunk's typed body while it is resident, under the
    /// chunk's state lock, or on `None` without the lock in every other
    /// state. Eviction only ever `try_lock`s a chunk, so a borrowed body is
    /// skipped rather than waited on.
    ///
    /// NOTE: `f` must not touch this chunk through the pool. The state lock
    /// is not reentrant, so a read of the same chunk inside `f` deadlocks.
    pub fn with_typed<X>(&self, f: impl FnOnce(Option<&dyn TypedBody>) -> X) -> X {
        let mut state = self.meta.state();
        if state.typed.is_some() {
            state.touched = true;
            return f(state.typed.as_deref());
        }
        drop(state);
        f(None)
    }

    /// Whether the chunk currently holds a resident typed body. Advisory: a
    /// concurrent eviction can change the answer as soon as it returns.
    pub fn is_typed(&self) -> bool {
        self.meta.state().typed.is_some()
    }

    /// Frees the chunk and returns its typed body without a copy when the
    /// body is resident and no spill thread is serializing it, else returns
    /// the handle unchanged.
    pub fn take_typed(self) -> Result<Box<dyn TypedBody>, ChunkHandle> {
        let pool = &self.meta.pool;
        let body = {
            let mut state = self.meta.state();
            let body = match state.residency {
                Residency::UnbackedResident => state.typed.take(),
                // A demoting extent stays with its demoter until the commit,
                // which expects to find it, so the body stays too.
                Residency::BackedResident
                    if state.typed.is_some()
                        && !state.extent.as_ref().is_some_and(Extent::is_demoting) =>
                {
                    pool.release_extent(&mut state);
                    state.residency = Residency::UnbackedResident;
                    state.typed.take()
                }
                Residency::BackedResident
                | Residency::WriteInFlight
                | Residency::Evicted
                | Residency::Oversize => None,
            };
            if body.is_some() {
                let len_bytes = u64::cast_from(self.meta.len_bytes());
                pool.counters
                    .resident_bytes
                    .fetch_sub(len_bytes, Ordering::Relaxed);
                pool.counters
                    .typed_resident_bytes
                    .fetch_sub(len_bytes, Ordering::Relaxed);
                // Mark the chunk dead before the lock drops. Eager backing
                // otherwise sees an `UnbackedResident` chunk with no body,
                // moves it to `WriteInFlight`, and the spill thread panics
                // finding nothing to serialize.
                state.freed = true;
            }
            body
        };
        // The emptied chunk drops as an unbacked chunk holding nothing.
        body.ok_or(self)
    }

    /// Copies the whole contents into `dst` (per [`ChunkHandle::read_into`],
    /// never admitting) and frees the chunk, cancelling any in-flight
    /// backing write.
    pub fn take(self, dst: &mut Vec<u64>) {
        self.read_into(dst);
    }

    /// Advisory a consumer may issue before a bulk read: hints the kernel to
    /// swap an evicted chunk's extent back in, and is a no-op in every other
    /// state and for extents demoted or being demoted to file. Never blocks
    /// on I/O (`MADV_WILLNEED` is asynchronous).
    pub fn prefetch(&self) {
        let state = self.meta.state();
        if state.residency == Residency::Evicted {
            let extent = state.extent.as_ref().expect("evicted chunk has an extent");
            extent.prefetch();
        }
    }

    /// As [`ChunkHandle::prefetch`], scoped to the word range `range` of the
    /// chunk's contents. The range is advisory: a backend hints at whatever
    /// granularity its stored form permits, and the stored form is a whole
    /// compressed block, so it hints the entire extent.
    pub fn prefetch_range(&self, range: Range<usize>) {
        let _ = range;
        self.prefetch();
    }

    /// Whether the chunk's contents sit resident in a slot, so that
    /// [`ChunkHandle::read_in_place`] would borrow them. Advisory: a
    /// concurrent eviction can change the answer as soon as it returns.
    pub fn is_in_slot(&self) -> bool {
        let state = self.meta.state();
        Self::readable_in_place(&state).is_some()
    }

    /// Borrows the chunk's contents in place while they sit resident in a
    /// slot, and returns `None` in every other state, where the caller copies
    /// with [`ChunkHandle::read_into`]. Like the copy-out reads, it leaves
    /// the chunk's residency and accounting untouched.
    ///
    /// The slot stays put until the borrow drops, so hold one only for a
    /// bounded stretch of work. Its bytes count toward the budget but cannot
    /// be evicted meanwhile.
    ///
    /// NOTE: a budget pass takes a borrowed chunk off the eviction queue,
    /// and the last borrow to drop queues it again without enforcing the
    /// budget. The overage waits for the next insert or budget shrink.
    pub fn read_in_place(&self) -> Option<SlotRead<'_>> {
        let mut state = self.meta.state();
        let slot = Self::readable_in_place(&state)?;
        // Checked because a wrapped count would let the slot go while a read lives, and
        // `mem::forget` on reads can drive it there from safe code.
        state.readers = state.readers.checked_add(1)?;
        state.touched = true;
        let start = self.meta.pool.region_of(&self.meta).slot_ptr(slot);
        Some(SlotRead {
            handle: self,
            words: NonNull::new(start.cast::<u64>()).expect("slot pointers are non-null"),
        })
    }

    /// The slot a [`SlotRead`] may borrow, if any. A `WriteInFlight` chunk
    /// is excluded because an evicting spill thread releases its slot at
    /// the commit without consulting `readers`.
    fn readable_in_place(state: &ChunkState) -> Option<u32> {
        match state.residency {
            Residency::UnbackedResident | Residency::BackedResident => state.slot,
            Residency::WriteInFlight | Residency::Evicted | Residency::Oversize => None,
        }
    }
}

/// A chunk's contents read in place from its slot, from
/// [`ChunkHandle::read_in_place`]. The slot is not released while this
/// lives, and the borrow of the handle keeps the chunk from being freed.
#[derive(Debug)]
pub struct SlotRead<'a> {
    handle: &'a ChunkHandle,
    /// The start of the handle's slot.
    words: NonNull<u64>,
}

impl SlotRead<'_> {
    /// The chunk's contents.
    pub fn words(&self) -> &[u64] {
        // SAFETY: `words` points at the slot `read_in_place` found under the
        // state lock. The slot is not released while `readers` counts this
        // read (every release path checks it, and `ChunkHandle::drop` cannot
        // run while `handle` is borrowed), chunks are immutable after insert,
        // and spill threads only read the slot, so it holds `len` words that
        // nothing writes for as long as `self` lives.
        unsafe { std::slice::from_raw_parts(self.words.as_ptr(), self.handle.meta.len) }
    }
}

impl Drop for SlotRead<'_> {
    fn drop(&mut self) {
        let meta = &self.handle.meta;
        let mut state = meta.state();
        state.readers -= 1;
        // Queued under the state lock, the order re-admission also takes.
        // No queue holder blocks on a state lock, so this cannot deadlock.
        if state.readers == 0 && std::mem::take(&mut state.parked) {
            meta.pool
                .queue(band(meta.depth))
                .push_back(Arc::downgrade(meta));
        }
    }
}

impl Drop for ChunkHandle {
    fn drop(&mut self) {
        let pool = &self.meta.pool;
        let mut state = self.meta.state();
        pool.counters.frees.fetch_add(1, Ordering::Relaxed);
        state.freed = true;
        if self.meta.class.is_some() {
            pool.live_chunks.fetch_sub(1, Ordering::Relaxed);
        }
        let len_bytes = u64::cast_from(self.meta.len_bytes());
        // `release_slot`'s precondition holds in every arm below: the handle
        // is being dropped, so no read (a copy-out or a `SlotRead`, both of
        // which borrow the handle) is in progress, and `freed` was set under
        // the state lock held
        // here, so concurrent queue visitors skip the chunk.
        match state.residency {
            Residency::UnbackedResident => {
                if state.slot.is_some() || state.typed.is_some() {
                    pool.counters.writes_elided.fetch_add(1, Ordering::Relaxed);
                    pool.release_resident(&self.meta, &mut state);
                }
            }
            Residency::BackedResident => {
                pool.release_resident(&self.meta, &mut state);
                pool.release_extent(&mut state);
            }
            Residency::Evicted => {
                crate::soft_assert_no_log!(state.slot.is_none(), "evicted chunk holds no slot");
                pool.release_extent(&mut state);
            }
            Residency::WriteInFlight => {
                // A spill thread may be reading the slot to compress it.
                // `freed` (set above) tells it the chunk died; it owns the
                // slot release, the `resident_bytes` decrement, and the
                // cancellation accounting from here.
            }
            Residency::Oversize => {
                pool.counters
                    .resident_bytes
                    .fetch_sub(len_bytes, Ordering::Relaxed);
                pool.counters
                    .oversize_bytes
                    .fetch_sub(len_bytes, Ordering::Relaxed);
                state.oversize = None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pool::extent::testing::TEST_CODEC;
    use crate::pool::testing::ENFORCE_BUDGET_HOOK;

    /// Keep test pools small: 64 MiB of virtual reservation per class.
    /// Under Miri the backing is real interpreter heap rather than lazy
    /// virtual memory, so shrink further. Classes above the capacity yield
    /// empty regions whose inserts degrade to the heap fallback, which is
    /// fine: slotted-chunk tests exercise only the smallest classes.
    fn test_pool(budget_bytes: usize) -> Pool {
        let capacity = if cfg!(miri) { 1 << 20 } else { 64 << 20 };
        let pool = Pool::with_class_capacity(capacity).expect("pool creation");
        pool.set_budget(budget_bytes);
        pool
    }

    /// Scales an iteration count down under Miri, where one interpreted
    /// compression costs what thousands do natively.
    fn rounds(native: u64, miri: u64) -> u64 {
        if cfg!(miri) { miri } else { native }
    }

    fn payload(words: usize, seed: u64) -> Vec<u64> {
        (0..u64::cast_from(words))
            .map(|i| seed.wrapping_mul(0x9E3779B97F4A7C15).wrapping_add(i))
            .collect()
    }

    /// Copies `data` into the pool and clears it.
    fn insert(pool: &Pool, data: &mut Vec<u64>) -> ChunkHandle {
        insert_at_depth(pool, 0, data)
    }

    /// Copies `data` into the pool at a hinted depth and clears it.
    fn insert_at_depth(pool: &Pool, depth: u8, data: &mut Vec<u64>) -> ChunkHandle {
        let hints = ChunkHints { depth };
        let handle = pool.insert_with(data.len(), hints, &TEST_CODEC, |dst| {
            dst.copy_from_slice(data.as_slice())
        });
        data.clear();
        handle
    }

    /// Copies a chunk's contents out into a fresh buffer.
    fn read(handle: &ChunkHandle) -> Vec<u64> {
        let mut out = Vec::new();
        handle.read_into(&mut out);
        out
    }

    /// Copies a chunk's contents out into a fresh buffer via the admitting
    /// read.
    fn read_admit(handle: &ChunkHandle) -> Vec<u64> {
        let mut out = Vec::new();
        handle.read_into_admit(&mut out);
        out
    }

    /// Words that fill a 64 KiB class exactly.
    const SMALL: usize = (64 << 10) / WORD_BYTES;

    #[allow(dead_code)]
    fn assert_handle_send_sync() {
        fn check<T: Send + Sync>() {}
        check::<Pool>();
        check::<ChunkHandle>();
    }

    /// The public above-cap predicate follows the tier: false under the cap,
    /// true when the kernel declines the pageouts that would restore it.
    #[mz_ore::test]
    fn compressed_tier_above_cap_tracks_the_tier() {
        let pool = test_pool(256 << 20);
        pool.set_rss_target(1 << 30);
        let handle = insert(&pool, &mut payload(SMALL, 22));
        pool.evict(&handle);
        assert!(pool.stats().extent_resident_bytes > 0);
        assert!(!pool.compressed_tier_above_cap());

        region::fake_residency::decline_next(u64::MAX);
        pool.set_rss_target(0);
        assert_eq!(pool.compressed_cap(), 0);
        assert!(
            pool.compressed_tier_above_cap(),
            "declined pageouts leave the tier above the cap"
        );
        region::fake_residency::decline_next(0);
        drop(handle);
        assert!(!pool.compressed_tier_above_cap());
    }

    /// With an RSS target set, evicted chunks keep their extents resident
    /// (the compressed tier); shrinking the target pages the oldest extents
    /// out; reads revive them and re-count them.
    #[mz_ore::test]
    fn compressed_tier_round_trip() {
        let pool = test_pool(256 << 20);
        pool.set_rss_target(1 << 30);
        let orig = payload(SMALL, 21);
        let handle = insert(&pool, &mut orig.clone());
        pool.evict(&handle);
        assert_eq!(handle.residency(), Residency::Evicted);
        let stats = pool.stats();
        assert!(
            stats.extent_resident_bytes > 0,
            "under the target, the extent stays resident",
        );
        assert_eq!(stats.extent_pageouts, 0);

        // Shrinking the target to zero pages the extent out.
        pool.set_rss_target(0);
        let stats = pool.stats();
        assert_eq!(stats.extent_resident_bytes, 0, "tier collapsed");
        assert_eq!(stats.extent_pageouts, 1);

        // Reading revives the extent: contents round-trip, the chunk stays
        // evicted, and with the target restored the revived extent is
        // counted again.
        pool.set_rss_target(1 << 30);
        assert_eq!(read(&handle), orig);
        assert_eq!(handle.residency(), Residency::Evicted);
        assert!(
            pool.stats().extent_resident_bytes > 0,
            "revived and counted"
        );

        // Dropping the handle uncounts the resident extent.
        drop(handle);
        assert_eq!(pool.stats().extent_resident_bytes, 0);
    }

    /// An RSS target with 1 MiB of headroom above the budget and warm cap
    /// keeps an extent resident: unused insertion slack does not shrink the
    /// compressed tier.
    #[mz_ore::test]
    fn unused_insert_slack_leaves_compressed_tier_intact() {
        let budget = 64 << 20;
        let pool = test_pool(budget);
        pool.set_rss_target(budget + budget / 8 + (1 << 20));
        let handle = insert(&pool, &mut payload(SMALL, 22));
        pool.evict(&handle);
        let stats = pool.stats();
        assert!(stats.extent_resident_bytes > 0, "the extent stays resident");
        assert_eq!(stats.extent_pageouts, 0);
    }

    /// A ranged read returns exactly the corresponding slice of a
    /// whole-chunk read in every residency state, and changes residency
    /// exactly as the equivalent whole-chunk read would.
    #[mz_ore::test]
    fn ranged_reads_match_full_read_slice() {
        let pool = test_pool(256 << 20);
        pool.set_rss_target(1 << 30);
        let orig = payload(SMALL, 33);
        let handle = insert(&pool, &mut orig.clone());
        let ranges = [
            (0usize, 7usize),
            (13, 100),
            (SMALL - 9, 9),
            (0, SMALL),
            (5, 0),
        ];
        let check = |label: &str| {
            for (start, len) in ranges {
                let mut out = Vec::new();
                handle.read_range_into(start..start + len, &mut out);
                assert_eq!(
                    out,
                    &orig[start..start + len],
                    "{label} range ({start}, {len})"
                );
            }
        };
        assert_eq!(handle.residency(), Residency::UnbackedResident);
        check("resident");
        pool.evict(&handle);
        assert_eq!(handle.residency(), Residency::Evicted);
        check("evicted");
        assert_eq!(
            handle.residency(),
            Residency::Evicted,
            "plain ranged reads do not admit"
        );
        // An admitting ranged read returns the range and admits the whole
        // chunk.
        let mut out = Vec::new();
        handle.read_range_into_admit(3..19, &mut out);
        assert_eq!(out, &orig[3..19]);
        assert_eq!(handle.residency(), Residency::BackedResident);
        check("backed");
    }

    #[mz_ore::test]
    #[should_panic(expected = "exceeds the chunk's")]
    fn ranged_read_out_of_bounds_panics() {
        let pool = test_pool(256 << 20);
        let handle = insert(&pool, &mut payload(SMALL, 34));
        let mut out = Vec::new();
        handle.read_range_into(SMALL - 1..SMALL + 1, &mut out);
    }

    #[mz_ore::test]
    fn default_target_pages_extents_immediately() {
        let pool = test_pool(256 << 20);
        let handle = insert(&pool, &mut payload(SMALL, 22));
        pool.evict(&handle);
        let stats = pool.stats();
        assert_eq!(stats.extent_resident_bytes, 0);
        assert_eq!(stats.extent_pageouts, 1);
    }

    #[mz_ore::test]
    fn full_pageout_uncounts_exactly_the_extent() {
        let pool = test_pool(256 << 20);
        pool.set_rss_target(1 << 30);
        let handle = insert(&pool, &mut payload(SMALL, 50));
        pool.evict(&handle);
        let counted = pool.stats().extent_resident_bytes;
        assert!(counted > 0, "under the target, the extent stays counted");
        pool.set_rss_target(0);
        let stats = pool.stats();
        assert_eq!(stats.extent_resident_bytes, 0, "exactly `counted` left");
        assert_eq!(stats.extent_pageouts, 1);
        assert_eq!(stats.extent_pageout_incomplete, 0);
    }

    #[mz_ore::test]
    fn incomplete_pageout_keeps_accounting_and_queue_position() {
        let pool = test_pool(256 << 20);
        pool.set_rss_target(1 << 30);
        let handle = insert(&pool, &mut payload(SMALL, 51));
        pool.evict(&handle);
        let counted = pool.stats().extent_resident_bytes;
        assert!(counted > 0);
        region::fake_residency::decline_next(1);
        pool.set_rss_target(0);
        let stats = pool.stats();
        assert_eq!(
            stats.extent_resident_bytes, counted,
            "full accounting stays"
        );
        assert_eq!(stats.extent_pageouts, 0);
        assert_eq!(stats.extent_pageout_incomplete, 1);
        assert_eq!(handle.residency(), Residency::Evicted);
        // The requeued entry is retried by the next enforcement pass.
        pool.enforce_rss_target();
        let stats = pool.stats();
        assert_eq!(stats.extent_resident_bytes, 0);
        assert_eq!(stats.extent_pageouts, 1);
        assert_eq!(stats.extent_pageout_incomplete, 1);
    }

    /// A never-reclaimable extent stops being advised after the retry cap:
    /// the incomplete counter stops climbing, the bytes stay counted
    /// resident, and the tier keeps paging other extents out around it.
    #[mz_ore::test]
    fn pageout_retry_cap_stops_advising() {
        let pool = test_pool(256 << 20);
        let handle = insert(&pool, &mut payload(SMALL, 52));
        region::fake_residency::decline_next(u64::MAX);
        // RSS target zero: the eviction's enforcement pass advises at once.
        pool.evict(&handle);
        for _ in 0..5 {
            pool.enforce_rss_target();
        }
        let stats = pool.stats();
        assert_eq!(
            stats.extent_pageout_incomplete,
            u64::from(extent::PAGEOUT_RETRY_CAP),
            "advised exactly retry-cap times",
        );
        assert_eq!(stats.extent_pageouts, 0);
        let counted = stats.extent_resident_bytes;
        assert!(counted > 0, "capped extent stays counted resident");
        // The tier functions around the capped extent: a fresh extent still
        // pages out.
        region::fake_residency::decline_next(0);
        let other = insert(&pool, &mut payload(SMALL, 53));
        pool.evict(&other);
        let stats = pool.stats();
        assert_eq!(stats.extent_pageouts, 1);
        assert_eq!(
            stats.extent_resident_bytes, counted,
            "only the capped extent remains counted",
        );
        assert_eq!(read(&handle).len(), SMALL, "capped extent stays readable");
    }

    #[mz_ore::test]
    fn read_resets_pageout_retry_budget() {
        let pool = test_pool(256 << 20);
        let orig = payload(SMALL, 54);
        let handle = insert(&pool, &mut orig.clone());
        region::fake_residency::decline_next(u64::MAX);
        pool.evict(&handle);
        for _ in 0..4 {
            pool.enforce_rss_target();
        }
        assert_eq!(
            pool.stats().extent_pageout_incomplete,
            u64::from(extent::PAGEOUT_RETRY_CAP),
            "capped",
        );
        assert!(pool.stats().extent_resident_bytes > 0);
        region::fake_residency::decline_next(0);
        assert_eq!(read(&handle), orig);
        pool.enforce_rss_target();
        let stats = pool.stats();
        assert_eq!(stats.extent_pageouts, 1, "the budget reset re-advised it");
        assert_eq!(stats.extent_resident_bytes, 0);
        // The paged-out extent still round-trips.
        assert_eq!(read(&handle), orig);
    }

    /// Eager backing compresses a chunk to `BackedResident` while it stays
    /// readable in its slot; the later budget-driven eviction is a pure page
    /// release, and the contents round-trip through the extent.
    #[mz_ore::test]
    fn eager_backing_round_trip() {
        let pool = test_pool(256 << 20);
        let orig = payload(SMALL, 11);
        let handle = insert(&pool, &mut orig.clone());
        assert_eq!(handle.residency(), Residency::UnbackedResident);

        assert!(pool.back_step(), "one chunk is backable");
        assert_eq!(handle.residency(), Residency::BackedResident);
        let stats = pool.stats();
        assert_eq!(stats.eager_backs, 1);
        assert_eq!(stats.evictions_compress, 0, "backing is not an eviction");
        assert!(stats.extent_bytes_written > 0);

        // Still readable straight from the slot: the chunk is resident.
        assert_eq!(read(&handle), orig);

        // The pre-paid eviction is cheap, and the extent round-trips.
        pool.evict(&handle);
        assert_eq!(handle.residency(), Residency::Evicted);
        assert_eq!(pool.stats().evictions_cheap, 1);
        pool.poison_free_slots();
        assert_eq!(read(&handle), orig);
    }

    #[mz_ore::test]
    fn backing_reports_no_progress_when_all_backed() {
        let pool = test_pool(256 << 20);
        let _handle = insert(&pool, &mut payload(SMALL, 31));
        assert!(pool.back_step(), "one unbacked chunk is actionable");
        assert!(!pool.back_step(), "fully backed: no progress");
        assert_eq!(pool.stats().eager_backs, 1);
    }

    /// Freeing under the warm cap parks the slot warm; the next insert of the
    /// same class reuses it fault-free and the accounting balances.
    #[mz_ore::test]
    fn warm_slot_reuse() {
        // Budget 8 MiB: warm cap = 1 MiB, so a 64 KiB slot fits warm.
        let pool = test_pool(8 << 20);
        let orig = payload(SMALL, 7);
        let handle = insert(&pool, &mut orig.clone());
        drop(handle);
        let after_free = pool.stats();
        assert_eq!(after_free.warm_bytes, 64 << 10, "freed slot parks warm");
        assert_eq!(after_free.warm_reuses, 0);

        let handle = insert(&pool, &mut orig.clone());
        let after_reuse = pool.stats();
        assert_eq!(after_reuse.warm_reuses, 1, "second insert reuses warm slot");
        assert_eq!(after_reuse.warm_bytes, 0, "reuse drains the warm pool");
        // Contents are correct despite the skipped page release.
        assert_eq!(read(&handle), orig);
    }

    #[mz_ore::test]
    fn warm_pool_respects_cap() {
        // Budget 1 MiB: warm cap = 128 KiB = two 64 KiB slots.
        let pool = test_pool(1 << 20);
        let handles: Vec<_> = (0..4)
            .map(|seed| insert(&pool, &mut payload(SMALL, seed)))
            .collect();
        drop(handles);
        let stats = pool.stats();
        assert_eq!(
            stats.warm_bytes,
            128 << 10,
            "warm pool stops at the budget/8 cap",
        );
    }

    /// A kernel that keeps declining the reclaim advice caps the extent's
    /// retry budget: the extent leaves the enforcement queue and moves to
    /// the unreclaimable gauge, so enforcement stops walking it, and a read
    /// that restores the budget makes it reclaimable and pageable again.
    #[mz_ore::test]
    fn capped_extents_leave_the_enforcement_queue() {
        let pool = test_pool(256 << 20);
        let orig = payload(SMALL, 960);
        let handle = insert(&pool, &mut orig.clone());
        // Decline every observation: eviction's own enforcement pass plus
        // the passes below spend the whole retry budget.
        region::fake_residency::decline_next(u64::from(extent::PAGEOUT_RETRY_CAP));
        pool.evict(&handle);
        for _ in 0..extent::PAGEOUT_RETRY_CAP {
            pool.enforce_compressed();
        }
        let stats = pool.stats();
        assert_eq!(
            stats.extent_pageout_incomplete,
            u64::from(extent::PAGEOUT_RETRY_CAP),
        );
        assert!(stats.extent_unreclaimable_bytes > 0, "capped bytes counted");
        assert_eq!(pool.extent_queue_len(), 0, "capped extents leave the queue",);
        // Further enforcement is a no-op: nothing queued, no advice spent.
        pool.enforce_compressed();
        assert_eq!(
            pool.stats().extent_pageout_incomplete,
            u64::from(extent::PAGEOUT_RETRY_CAP),
        );

        // A read faults everything back in and restores the retry budget:
        // the extent re-enters the reclaimable set and, with the kernel now
        // cooperating, the read's own enforcement pass pages it out.
        assert_eq!(read(&handle), orig);
        let stats = pool.stats();
        assert_eq!(stats.extent_unreclaimable_bytes, 0, "budget restored");
        assert_eq!(stats.extent_pageouts, 1, "re-enqueued extent pages out");
        assert_eq!(stats.extent_resident_bytes, 0);
        assert_eq!(pool.extent_queue_len(), 0);
    }

    /// Shrinking the budget cools warm slots parked under the old, larger
    /// cap: their pages are released and `warm_bytes` falls to the new cap
    /// on the shrink itself, not on eventual same-class reuse.
    #[mz_ore::test]
    fn budget_shrink_trims_warm_pool() {
        // Budget 8 MiB: warm cap 1 MiB, so four 64 KiB frees all park warm.
        let pool = test_pool(8 << 20);
        let handles: Vec<_> = (0..4)
            .map(|seed| insert(&pool, &mut payload(SMALL, 950 + seed)))
            .collect();
        drop(handles);
        assert_eq!(pool.stats().warm_bytes, 4 * (64 << 10));

        // Budget 1 MiB: warm cap 128 KiB, so two of the four slots cool.
        pool.set_budget(1 << 20);
        assert_eq!(pool.stats().warm_bytes, 128 << 10);
    }

    #[mz_ore::test]
    fn round_trip_resident() {
        let pool = test_pool(256 << 20);
        let orig = payload(1000, 1);
        let mut data = orig.clone();
        let capacity = data.capacity();
        let handle = insert(&pool, &mut data);
        assert!(data.is_empty());
        assert_eq!(data.capacity(), capacity, "insert preserves capacity");
        assert_eq!(handle.residency(), Residency::UnbackedResident);
        assert_eq!(read(&handle), orig);
        drop(handle);
        let stats = pool.stats();
        assert_eq!(stats.inserts, 1);
        assert_eq!(stats.frees, 1);
        assert_eq!(stats.resident_bytes, 0);
    }

    #[mz_ore::test]
    fn take_reads_and_frees() {
        let pool = test_pool(256 << 20);
        let orig = payload(SMALL, 40);
        let handle = insert(&pool, &mut orig.clone());
        let mut out = Vec::new();
        handle.take(&mut out);
        assert_eq!(out, orig);
        let stats = pool.stats();
        assert_eq!(stats.frees, 1);
        assert_eq!(stats.writes_elided, 1, "a resident take never writes");
        assert_eq!(stats.resident_bytes, 0);
        assert_eq!(stats.live_chunks, 0);
    }

    /// `prefetch` is safe wherever it lands: on a resident chunk (a no-op),
    /// on an evicted chunk (whose read then round-trips), and issued with no
    /// read following it. It never changes residency or resident bytes.
    #[mz_ore::test]
    fn prefetch_is_safe_in_every_state() {
        let pool = test_pool(256 << 20);
        let orig = payload(SMALL, 41);
        let handle = insert(&pool, &mut orig.clone());
        handle.prefetch();
        assert_eq!(handle.residency(), Residency::UnbackedResident);
        assert_eq!(read(&handle), orig);
        pool.evict(&handle);
        handle.prefetch();
        assert_eq!(handle.residency(), Residency::Evicted);
        assert_eq!(read(&handle), orig);
        // An advisory with no read behind it leaves nothing to clean up.
        let idle = insert(&pool, &mut payload(SMALL, 42));
        idle.prefetch();
        drop(idle);
        drop(handle);
        assert_eq!(pool.stats().resident_bytes, 0);
    }

    #[mz_ore::test]
    fn extent_traffic_is_counted_by_depth_band() {
        let pool = test_pool(256 << 20);
        let shallow = insert_at_depth(&pool, 0, &mut payload(SMALL, 3));
        let deep = insert_at_depth(&pool, 7, &mut payload(SMALL, 4));
        pool.evict(&shallow);
        pool.evict(&deep);
        let _ = read(&deep);
        let stats = pool.stats();
        let written = stats.extent_bytes_written_by_band;
        assert!(written[0] > 0, "{written:?}");
        assert_eq!(written[1] + written[2], 0, "{written:?}");
        assert!(
            written[DEPTH_BANDS - 1] > 0,
            "depth 7 shares the last band: {written:?}"
        );
        assert_eq!(written.iter().sum::<u64>(), stats.extent_bytes_written);
        assert_eq!(
            stats.extent_bytes_read_by_band,
            [0, 0, 0, written[DEPTH_BANDS - 1]],
            "only the deep chunk was read back, whole"
        );
    }

    /// Reading an evicted chunk decompresses its extent straight into the
    /// caller's buffer and leaves the chunk evicted. Free slots are poisoned
    /// first, so a read passing stale slot memory through (the macOS
    /// `MADV_DONTNEED` hazard) would fail the content check.
    #[mz_ore::test]
    fn evict_then_read_preserves_contents() {
        let pool = test_pool(256 << 20);
        let orig = payload(SMALL, 2);
        let handle = insert(&pool, &mut orig.clone());
        pool.evict(&handle);
        assert_eq!(handle.residency(), Residency::Evicted);
        let stats = pool.stats();
        assert_eq!(stats.evictions_compress, 1);
        assert_eq!(stats.resident_bytes, 0);
        assert!(stats.extent_bytes_written > 0);
        pool.poison_free_slots();
        assert_eq!(read(&handle), orig);
        assert_eq!(handle.residency(), Residency::Evicted);
        assert_eq!(pool.stats().resident_bytes, 0, "reads copy out");
    }

    /// An admitting read of an evicted chunk with budget headroom re-admits
    /// it: contents round-trip, the chunk lands `BackedResident` with its
    /// extent kept, and later reads serve from the slot without touching
    /// the extent.
    #[mz_ore::test]
    fn admit_from_free_budget_backs_the_chunk() {
        let pool = test_pool(256 << 20);
        let orig = payload(SMALL, 70);
        let handle = insert(&pool, &mut orig.clone());
        pool.evict(&handle);
        assert_eq!(handle.residency(), Residency::Evicted);
        assert_eq!(pool.stats().resident_bytes, 0);

        pool.poison_free_slots();
        assert_eq!(read_admit(&handle), orig);
        assert_eq!(handle.residency(), Residency::BackedResident);
        let stats = pool.stats();
        assert_eq!(stats.admissions_budget, 1);
        assert_eq!(stats.admissions_steal, 0);
        assert_eq!(stats.admissions_denied, 0);
        assert_eq!(stats.resident_bytes, 64 << 10);

        // Later reads serve from the slot and never touch the extent: a
        // decompress would revive its pages and move the revival and
        // pageout counters.
        let pageouts = stats.extent_pageouts;
        let extent_resident = stats.extent_resident_bytes;
        assert_eq!(read(&handle), orig);
        assert_eq!(handle.residency(), Residency::BackedResident);
        let stats = pool.stats();
        assert_eq!(stats.extent_pageouts, pageouts);
        assert_eq!(stats.extent_resident_bytes, extent_resident);

        // The kept extent pre-pays the next eviction, and round-trips.
        pool.evict(&handle);
        assert_eq!(handle.residency(), Residency::Evicted);
        let stats = pool.stats();
        assert_eq!(stats.evictions_cheap, 1);
        assert_eq!(stats.evictions_compress, 1, "admission wrote no extent");
        pool.poison_free_slots();
        assert_eq!(read(&handle), orig);
        drop(handle);
        assert_eq!(pool.stats().resident_bytes, 0);
    }

    /// With the budget pinned full and a clean backed victim of the same
    /// class, an admitting read steals the victim's slot: the victim is
    /// evicted with zero I/O and its extent intact, the admitted chunk
    /// lands `BackedResident`, and resident bytes, warm bytes, and the
    /// compression and pageout counters are all unchanged.
    #[mz_ore::test]
    fn admit_steals_clean_victim_slot() {
        let pool = test_pool(256 << 20);
        pool.set_rss_target(1 << 30);
        let victim_orig = payload(SMALL, 71);
        let target_orig = payload(SMALL, 72);
        let victim = insert(&pool, &mut victim_orig.clone());
        let target = insert(&pool, &mut target_orig.clone());
        pool.evict(&target);
        assert!(pool.back_step(), "victim is backable");
        assert_eq!(victim.residency(), Residency::BackedResident);
        // The budget now holds exactly the victim: no admission headroom.
        pool.set_budget(64 << 10);
        assert_eq!(victim.residency(), Residency::BackedResident);
        let before = pool.stats();

        assert_eq!(read_admit(&target), target_orig);
        assert_eq!(target.residency(), Residency::BackedResident);
        assert_eq!(victim.residency(), Residency::Evicted);
        let after = pool.stats();
        assert_eq!(after.admissions_steal, 1);
        assert_eq!(after.admissions_budget, 0);
        assert_eq!(after.admissions_denied, 0);
        assert_eq!(
            after.resident_bytes, before.resident_bytes,
            "same class, same bytes",
        );
        assert_eq!(
            after.evictions_compress, before.evictions_compress,
            "no compression",
        );
        assert_eq!(
            after.evictions_cheap, before.evictions_cheap,
            "a steal is not an enforcement eviction",
        );
        assert_eq!(after.extent_bytes_written, before.extent_bytes_written);
        assert_eq!(after.extent_pageouts, 0, "no pageout");
        assert_eq!(
            after.warm_bytes, before.warm_bytes,
            "the stolen slot skipped the free list",
        );
        assert_eq!(after.warm_reuses, before.warm_reuses);

        // The victim's extent is intact: its old slot now holds the
        // admitted chunk's bytes, so a correct read must come from the
        // extent.
        assert_eq!(read(&victim), victim_orig);
        assert_eq!(victim.residency(), Residency::Evicted);

        drop(victim);
        drop(target);
        let stats = pool.stats();
        assert_eq!(stats.resident_bytes, 0);
        assert_eq!(stats.extent_resident_bytes, 0);
    }

    /// With the budget full and every candidate touched, the admitting read
    /// still returns correct data, the chunk stays evicted, and the denial
    /// counter increments.
    #[mz_ore::test]
    fn admit_denied_when_victims_touched() {
        let pool = test_pool(256 << 20);
        let victim_orig = payload(SMALL, 73);
        let target_orig = payload(SMALL, 74);
        let victim = insert(&pool, &mut victim_orig.clone());
        let target = insert(&pool, &mut target_orig.clone());
        pool.evict(&target);
        assert!(pool.back_step());
        // Reading the victim sets its second-chance bit, disqualifying it.
        assert_eq!(read(&victim), victim_orig);
        pool.set_budget(64 << 10);
        let resident = pool.stats().resident_bytes;

        assert_eq!(read_admit(&target), target_orig);
        assert_eq!(target.residency(), Residency::Evicted);
        assert_eq!(victim.residency(), Residency::BackedResident);
        let stats = pool.stats();
        assert_eq!(stats.admissions_denied, 1);
        assert_eq!(stats.admissions_budget, 0);
        assert_eq!(stats.admissions_steal, 0);
        assert_eq!(stats.resident_bytes, resident);
    }

    /// An unbacked resident candidate is never stolen from: evicting it
    /// would require the compression that admission forbids.
    #[mz_ore::test]
    fn admit_denied_when_victims_unbacked() {
        let pool = test_pool(256 << 20);
        let victim = insert(&pool, &mut payload(SMALL, 75));
        let target_orig = payload(SMALL, 76);
        let target = insert(&pool, &mut target_orig.clone());
        pool.evict(&target);
        pool.set_budget(64 << 10);
        assert_eq!(read_admit(&target), target_orig);
        assert_eq!(target.residency(), Residency::Evicted);
        assert_eq!(victim.residency(), Residency::UnbackedResident);
        assert_eq!(pool.stats().admissions_denied, 1);
    }

    /// A clean backed victim of a different size class is never stolen
    /// from: slot reuse in place requires the classes to match.
    #[mz_ore::test]
    fn admit_denied_when_victims_wrong_class() {
        let pool = test_pool(256 << 20);
        // The victim fills the 128 KiB class; the target lives in the
        // 64 KiB one.
        let victim = insert(&pool, &mut payload(2 * SMALL, 77));
        let target_orig = payload(SMALL, 78);
        let target = insert(&pool, &mut target_orig.clone());
        pool.evict(&target);
        assert!(pool.back_step());
        assert_eq!(victim.residency(), Residency::BackedResident);
        // The budget holds exactly the victim: no headroom for the target.
        pool.set_budget(128 << 10);
        assert_eq!(read_admit(&target), target_orig);
        assert_eq!(target.residency(), Residency::Evicted);
        assert_eq!(victim.residency(), Residency::BackedResident);
        assert_eq!(pool.stats().admissions_denied, 1);
    }

    #[mz_ore::test]
    fn plain_read_and_take_never_admit() {
        let pool = test_pool(256 << 20);
        let orig = payload(SMALL, 79);
        let handle = insert(&pool, &mut orig.clone());
        pool.evict(&handle);
        assert_eq!(read(&handle), orig);
        assert_eq!(handle.residency(), Residency::Evicted);
        assert_eq!(pool.stats().resident_bytes, 0);
        let mut out = Vec::new();
        handle.take(&mut out);
        assert_eq!(out, orig);
        let stats = pool.stats();
        assert_eq!(stats.admissions_budget, 0);
        assert_eq!(stats.admissions_steal, 0);
        assert_eq!(stats.admissions_denied, 0);
        assert_eq!(stats.resident_bytes, 0);
        assert_eq!(stats.frees, 1);
    }

    #[mz_ore::test]
    fn read_in_place_holds_the_slot_until_dropped() {
        let pool = test_pool(256 << 20);
        let orig = payload(SMALL, 90);
        let handle = insert(&pool, &mut orig.clone());
        let borrowed = handle
            .read_in_place()
            .expect("a resident chunk reads in place");
        assert_eq!(borrowed.words(), &orig[..]);

        pool.evict(&handle);
        pool.set_budget(0);
        assert_eq!(
            handle.residency(),
            Residency::UnbackedResident,
            "a borrowed slot is not evicted",
        );
        assert_eq!(borrowed.words(), &orig[..]);

        drop(borrowed);
        pool.enforce_budget();
        assert_eq!(handle.residency(), Residency::Evicted);
        assert!(!handle.is_in_slot());
        assert!(
            handle.read_in_place().is_none(),
            "an evicted chunk reads by copy"
        );
        assert_eq!(read(&handle), orig);
    }

    #[mz_ore::test]
    fn a_borrowed_chunk_is_not_handed_to_spill_threads() {
        let pool = test_pool(256 << 20);
        pool.enable_spill_without_threads();
        let orig = payload(SMALL, 92);
        let handle = insert(&pool, &mut orig.clone());
        let borrowed = handle
            .read_in_place()
            .expect("a resident chunk reads in place");
        pool.evict(&handle);
        assert_eq!(handle.residency(), Residency::UnbackedResident);
        assert_eq!(pool.stats().spill_scheduled, 0);
        assert_eq!(borrowed.words(), &orig[..]);

        drop(borrowed);
        pool.evict(&handle);
        assert_eq!(handle.residency(), Residency::WriteInFlight);
        assert!(pool.spill_step());
        assert_eq!(handle.residency(), Residency::Evicted);
        assert_eq!(read(&handle), orig);
    }

    #[mz_ore::test]
    fn read_in_place_declines_at_the_reader_limit() {
        let pool = test_pool(256 << 20);
        let orig = payload(SMALL, 91);
        let handle = insert(&pool, &mut orig.clone());
        handle.meta.state().readers = u32::MAX;
        assert!(
            handle.read_in_place().is_none(),
            "a saturated reader count falls back to a copy",
        );
        assert_eq!(handle.meta.state().readers, u32::MAX);
        assert_eq!(read(&handle), orig);
        handle.meta.state().readers = 0;
    }

    #[mz_ore::test]
    fn a_borrowed_chunk_leaves_the_queue_until_its_last_read_drops() {
        const N: usize = 8;
        let pool = test_pool(256 << 20);
        let handles: Vec<_> = (0..N)
            .map(|i| insert(&pool, &mut payload(SMALL, 100 + u64::cast_from(i))))
            .collect();
        let queued = || pool.0.queue(band(0)).len();
        assert_eq!(queued(), N);

        let reads: Vec<_> = handles
            .iter()
            .map(|h| h.read_in_place().expect("a resident chunk reads in place"))
            .collect();
        let second = handles[0]
            .read_in_place()
            .expect("a chunk takes a second read");
        pool.set_budget(0);
        assert_eq!(
            queued(),
            0,
            "an over-budget pass parks every borrowed chunk"
        );
        pool.0.enforce_budget();
        assert_eq!(queued(), 0, "a later pass finds no borrowed chunk to visit");

        drop(reads);
        assert_eq!(queued(), N - 1, "a chunk with a live read stays parked");
        drop(second);
        assert_eq!(queued(), N);

        drop(handles[0].read_in_place());
        assert_eq!(queued(), N, "a read of a queued chunk adds no second entry");

        pool.0.enforce_budget();
        assert!(
            handles.iter().all(|h| h.residency() == Residency::Evicted),
            "requeued chunks are evictable again",
        );
        assert_eq!(queued(), 0);
    }

    #[mz_ore::test]
    fn steal_skips_a_borrowed_victim() {
        let pool = test_pool(256 << 20);
        let victim_orig = payload(SMALL, 93);
        let victim = insert(&pool, &mut victim_orig.clone());
        assert!(pool.back_step(), "victim backs");
        let orig = payload(SMALL / 2, 94);
        let handle = insert(&pool, &mut orig.clone());
        pool.evict(&handle);
        pool.set_budget(64 << 10);

        let borrowed = victim
            .read_in_place()
            .expect("a backed chunk reads in place");
        // Clear the second-chance bit the borrow set, so that only the borrow
        // keeps the victim from being stolen.
        victim.meta.state().touched = false;
        assert_eq!(read_admit(&handle), orig);
        assert_eq!(pool.stats().admissions_steal, 0);
        assert_eq!(victim.residency(), Residency::BackedResident);
        assert_eq!(borrowed.words(), &victim_orig[..]);

        drop(borrowed);
        victim.meta.state().touched = false;
        assert_eq!(read_admit(&handle), orig);
        assert_eq!(pool.stats().admissions_steal, 1);
        assert_eq!(victim.residency(), Residency::Evicted);
    }

    /// A steal settles the ledger with the payload difference: a shrinking
    /// steal always proceeds, while a steal that would grow resident bytes
    /// past the budget is denied and leaves the victim untouched.
    #[mz_ore::test]
    fn steal_admission_charges_the_budget() {
        // Shrinking steal: the victim is larger than the admitted payload,
        // so the steal lowers resident bytes and always may proceed.
        let pool = test_pool(256 << 20);
        let victim_orig = payload(SMALL, 84);
        let victim = insert(&pool, &mut victim_orig.clone());
        assert!(pool.back_step(), "victim backs");
        let small_orig = payload(SMALL / 2, 85);
        let handle = insert(&pool, &mut small_orig.clone());
        pool.evict(&handle);
        pool.set_budget(64 << 10);
        assert_eq!(read_admit(&handle), small_orig);
        let stats = pool.stats();
        assert_eq!(stats.admissions_steal, 1, "no headroom, so the read steals");
        assert_eq!(stats.resident_bytes, u64::cast_from(SMALL / 2 * WORD_BYTES));
        assert_eq!(victim.residency(), Residency::Evicted);
        assert_eq!(read(&victim), victim_orig, "victim serves from its extent");

        // Growing steal: the admitted payload is larger than the only
        // victim, and the growth does not fit the budget, so the admission
        // is denied and the victim is left untouched.
        let pool = test_pool(256 << 20);
        let big_orig = payload(SMALL, 86);
        let big = insert(&pool, &mut big_orig.clone());
        pool.evict(&big);
        let small_victim = insert(&pool, &mut payload(SMALL / 2, 87));
        assert!(pool.back_step(), "victim backs");
        pool.set_budget(32 << 10);
        assert_eq!(read_admit(&big), big_orig);
        let stats = pool.stats();
        assert_eq!(stats.admissions_denied, 1, "growth exceeds the budget");
        assert_eq!(stats.admissions_steal, 0);
        assert_eq!(big.residency(), Residency::Evicted);
        assert_eq!(small_victim.residency(), Residency::BackedResident);
    }

    /// Admission of a chunk whose extent was pushed to the device: the read
    /// revives the extent into the acquired slot and re-counts it.
    #[mz_ore::test]
    fn admission_revives_paged_out_extent() {
        let pool = test_pool(256 << 20);
        let orig = payload(SMALL, 88);
        let handle = insert(&pool, &mut orig.clone());
        pool.evict(&handle);
        assert_eq!(
            pool.stats().extent_resident_bytes,
            0,
            "zero RSS target pages the extent out on eviction",
        );
        // Raise the target so the read's own tier enforcement does not
        // page the revived extent straight back out.
        pool.set_rss_target(1 << 30);
        assert_eq!(read_admit(&handle), orig);
        assert_eq!(handle.residency(), Residency::BackedResident);
        let stats = pool.stats();
        assert_eq!(stats.admissions_budget, 1);
        assert!(stats.extent_resident_bytes > 0, "revived and re-counted");
    }

    /// An admitting read of a chunk that is not evicted is a plain read:
    /// no admission counter moves and no state changes.
    #[mz_ore::test]
    fn admit_is_plain_read_on_non_evicted_chunks() {
        let pool = test_pool(256 << 20);
        let orig = payload(SMALL, 89);
        let resident = insert(&pool, &mut orig.clone());
        assert_eq!(read_admit(&resident), orig);
        assert_eq!(resident.residency(), Residency::UnbackedResident);
        let words = SIZE_CLASSES[SIZE_CLASSES.len() - 1] / WORD_BYTES + 1;
        let oversize_orig = payload(words, 90);
        let oversize = insert(&pool, &mut oversize_orig.clone());
        assert_eq!(read_admit(&oversize), oversize_orig);
        let empty = insert(&pool, &mut Vec::new());
        assert!(read_admit(&empty).is_empty());
        let stats = pool.stats();
        assert_eq!(stats.admissions_budget, 0);
        assert_eq!(stats.admissions_steal, 0);
        assert_eq!(stats.admissions_denied, 0);
    }

    /// Concurrent admitting reads with no budget headroom: every admission
    /// must go through the steal path, racing steals against each other on
    /// the same victims (the pool's only two-chunk lock edge). Contents are
    /// asserted on every read.
    #[mz_ore::test]
    #[cfg_attr(miri, ignore)] // too slow
    fn concurrent_admits_exercise_the_steal_path() {
        const CHUNKS: u64 = 8;
        let pool = test_pool(usize::MAX);
        let origs: Vec<_> = (0..CHUNKS).map(|seed| payload(SMALL, 900 + seed)).collect();
        let evicted: Arc<Vec<(Vec<u64>, ChunkHandle)>> = Arc::new(
            origs
                .iter()
                .map(|orig| {
                    let handle = insert(&pool, &mut orig.clone());
                    pool.evict(&handle);
                    (orig.clone(), handle)
                })
                .collect(),
        );
        let mut victims = Vec::new();
        for seed in 0..CHUNKS {
            victims.push(insert(&pool, &mut payload(SMALL, 950 + seed)));
            assert!(pool.back_step(), "victim backs");
        }
        // Exactly the victims' bytes: no free headroom, so every admission
        // steals or is denied.
        pool.set_budget(usize::cast_from(CHUNKS) * (64 << 10));
        let threads: Vec<_> = (0..2u64)
            .map(|t| {
                let evicted = Arc::clone(&evicted);
                std::thread::spawn(move || {
                    for round in 0..CHUNKS {
                        let (orig, handle) = &evicted[usize::cast_from((t + round) % CHUNKS)];
                        let mut out = Vec::new();
                        handle.read_into_admit(&mut out);
                        assert_eq!(&out, orig);
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().expect("admitting thread panicked");
        }
        let stats = pool.stats();
        assert!(stats.admissions_steal > 0, "no headroom forces steals");
        assert!(
            stats.resident_bytes <= u64::cast_from(usize::cast_from(CHUNKS) * (64 << 10)),
            "steals never grow resident bytes past the budget",
        );
        // The victims were held live as steal targets; a steal leaves its
        // victim evicted, so at least one is evicted here.
        let stolen = victims
            .iter()
            .filter(|v| v.residency() == Residency::Evicted)
            .count();
        assert!(stolen > 0, "a steal evicts its victim");
    }

    /// A re-admitted chunk keeps its insert-time depth: under budget
    /// pressure it is evicted from its own deeper band before a younger
    /// band-0 chunk, which a re-admission into band 0 would have inverted.
    #[mz_ore::test]
    fn admitted_chunk_keeps_its_depth() {
        let pool = test_pool(256 << 20);
        let deep_orig = payload(SMALL, 80);
        let deep = insert_at_depth(&pool, 2, &mut deep_orig.clone());
        let young = insert(&pool, &mut payload(SMALL, 81));
        pool.evict(&deep);
        assert_eq!(read_admit(&deep), deep_orig);
        assert_eq!(deep.residency(), Residency::BackedResident);
        assert_eq!(pool.stats().admissions_budget, 1);

        // Budget of one chunk: enforcement visits the deep band first.
        pool.set_budget(64 << 10);
        assert_eq!(deep.residency(), Residency::Evicted);
        assert_eq!(young.residency(), Residency::UnbackedResident);
        assert_eq!(
            pool.stats().evictions_cheap,
            1,
            "the extent kept through admission pre-paid the eviction",
        );
    }

    /// Admitting reads racing enforcement, opposing steals, and frees:
    /// contents stay correct, contended steals degrade to skips, and the
    /// accounting identity settles to zero.
    #[mz_ore::test]
    #[cfg_attr(miri, ignore)] // too slow
    fn concurrent_admits_race_cleanly() {
        let pool = test_pool(64 << 10);
        let per_thread = rounds(50, 3);
        let threads: Vec<_> = (0..4u64)
            .map(|t| {
                let pool = pool.clone();
                std::thread::spawn(move || {
                    let mut out = Vec::new();
                    for round in 0..per_thread {
                        let orig = payload(SMALL, t * 1000 + round);
                        let handle = insert(&pool, &mut orig.clone());
                        pool.evict(&handle);
                        handle.read_into_admit(&mut out);
                        assert_eq!(out, orig);
                        handle.read_into_admit(&mut out);
                        assert_eq!(out, orig);
                        assert_eq!(read(&handle), orig);
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().expect("worker thread panicked");
        }
        let stats = pool.stats();
        assert_eq!(stats.inserts, 4 * per_thread);
        assert_eq!(stats.frees, 4 * per_thread);
        assert_eq!(stats.resident_bytes, 0);
        assert_eq!(stats.extent_resident_bytes, 0);
    }

    /// Slots are scoped to residency: eviction releases the slot, so a
    /// capacity holding exactly one chunk can serve any number of chunks one
    /// at a time, and reads of evicted chunks need no slot at all.
    #[mz_ore::test]
    fn eviction_releases_the_slot() {
        // One 64 KiB slot per class.
        let pool = Pool::with_class_capacity(64 << 10).expect("pool creation");
        let a = insert(&pool, &mut payload(SMALL, 6));
        pool.evict(&a);
        // The class's only slot is free again: a second chunk fits without
        // falling back to the heap.
        let b = insert(&pool, &mut payload(SMALL, 7));
        assert_eq!(b.residency(), Residency::UnbackedResident);
        assert_eq!(pool.stats().slot_exhausted_fallbacks, 0);
        // Reading `a` decompresses straight from its extent while `b` holds
        // the class's only slot: copy-out allocates nothing.
        assert_eq!(read(&a), payload(SMALL, 6));
        assert_eq!(a.residency(), Residency::Evicted);
        assert_eq!(read(&b), payload(SMALL, 7));
    }

    /// The eviction queue holds resident chunks only: an enforcement pass
    /// drops entries for evicted chunks, and reads never re-add them, so the
    /// scan each insert pays stays proportional to the resident set rather
    /// than every chunk ever evicted.
    #[mz_ore::test]
    fn queue_holds_resident_chunks_only() {
        let pool = test_pool(128 << 10);
        let mut handles = Vec::new();
        for seed in 0..8 {
            handles.push(insert(&pool, &mut payload(SMALL, 800 + seed)));
        }
        // Budget pressure evicted ~6 of 8; one more pass visits the evicted
        // entries and drops them (their first visit performed the eviction
        // and dropped them already, but second-chance survivors may linger).
        pool.enforce_budget();
        let resident = handles
            .iter()
            .filter(|h| h.residency() != Residency::Evicted)
            .count();
        assert!(
            pool.queue_len() <= resident + 1,
            "queue ({}) tracks the resident set ({resident}), not all 8 live chunks",
            pool.queue_len(),
        );
        // Reading an evicted chunk copies out of its extent and does not
        // re-enqueue it: the queue keeps tracking the resident set.
        let evicted = handles
            .iter()
            .find(|h| h.residency() == Residency::Evicted)
            .expect("something was evicted");
        let before = pool.queue_len();
        assert_eq!(read(evicted).len(), SMALL);
        assert_eq!(evicted.residency(), Residency::Evicted);
        assert_eq!(pool.queue_len(), before, "reads leave the queue alone");
    }

    #[mz_ore::test]
    fn dead_data_is_never_written() {
        let pool = test_pool(256 << 20);
        let handle = insert(&pool, &mut payload(SMALL, 7));
        drop(handle);
        let stats = pool.stats();
        assert_eq!(stats.frees, 1);
        assert_eq!(stats.writes_elided, 1);
        assert_eq!(stats.extent_bytes_written, 0);
        assert_eq!(stats.resident_bytes, 0);
    }

    #[mz_ore::test]
    fn budget_is_enforced_on_insert() {
        let budget = 128 << 10;
        let pool = test_pool(budget);
        let mut handles = Vec::new();
        for seed in 0..8 {
            handles.push(insert(&pool, &mut payload(SMALL, 100 + seed)));
        }
        let stats = pool.stats();
        assert!(
            stats.resident_bytes <= u64::cast_from(budget),
            "resident {} exceeds budget {}",
            stats.resident_bytes,
            budget,
        );
        assert!(stats.evictions_compress >= 6);
        let resident = handles
            .iter()
            .filter(|h| {
                matches!(
                    h.residency(),
                    Residency::UnbackedResident | Residency::BackedResident
                )
            })
            .count();
        assert_eq!(resident, 2, "budget holds exactly two small chunks");
    }

    /// Budget enforcement is single-flight: an insert that trips it while a
    /// pass holds the `enforcing` guard bails on `WouldBlock`, trusting that
    /// pass. If the holder is already past its final `resident_bytes` read, the
    /// bailed insert's bytes are neither read by the holder nor enforced by the
    /// bailer, and no later insert re-trips enforcement, so the pool stays over
    /// budget. The fix re-runs the pass while any caller was turned away.
    ///
    /// The test hook freezes the holder's pass in that window to make the race
    /// deterministic: the holder parks having found the budget satisfied, the
    /// main thread inserts over budget and is turned away, then the holder
    /// resumes. The `gate` is used for both rendezvous.
    #[mz_ore::test]
    fn racing_insert_is_not_dropped_by_budget_single_flight() {
        // Budget for exactly one small chunk.
        let budget = 64 << 10;
        let pool = test_pool(budget);
        let gate = std::sync::Arc::new(std::sync::Barrier::new(2));

        let holder = {
            let pool = pool.clone();
            let gate = std::sync::Arc::clone(&gate);
            std::thread::spawn(move || -> ChunkHandle {
                ENFORCE_BUDGET_HOOK.with(|cell| {
                    *cell.borrow_mut() = Some(Box::new(move || {
                        gate.wait(); // parked, holding the guard
                        gate.wait(); // resume once the race is done
                    }));
                });
                // At budget: the pass finds it satisfied and parks at the hook.
                insert(&pool, &mut payload(SMALL, 1))
            })
        };

        gate.wait(); // holder is parked in enforcement, holding the guard
        // Push over budget; this insert is turned away by the held guard.
        let _over = insert(&pool, &mut payload(SMALL, 2));
        gate.wait(); // let the holder resume and release the guard
        // Kept alive past the assert: freeing it would drop its bytes and mask
        // the overshoot.
        let _held = holder.join().expect("holder panicked");

        // Nothing re-trips enforcement, so the pool must not be left over budget.
        let resident = pool.stats().resident_bytes;
        assert!(
            resident <= u64::cast_from(budget),
            "resident {resident} exceeds budget {budget}: racing insert escaped enforcement",
        );
    }

    #[mz_ore::test]
    fn insertion_debt_is_bounded_during_enforcement() {
        let budget = 2 * SMALL * WORD_BYTES;
        let pool = test_pool(budget);
        let guard = pool.0.enforcing.lock().expect("enforcement lock");
        let mut handles = Vec::new();
        for seed in 0..16 {
            handles.push(insert(&pool, &mut payload(SMALL, seed)));
            assert!(
                pool.stats().resident_bytes <= u64::cast_from(budget + SMALL * WORD_BYTES),
                "an occupied enforcer must not allow unlimited insertion debt",
            );
        }
        drop(guard);
        for (seed, handle) in handles.iter().enumerate() {
            assert_eq!(read(handle), payload(SMALL, u64::cast_from(seed)));
        }
        drop(handles);
        assert_eq!(pool.stats().resident_bytes, 0);
        assert_eq!(pool.stats().live_chunks, 0);
        assert_eq!(pool.stats().extent_resident_bytes, 0);
    }

    #[mz_ore::test]
    fn admission_reserves_before_concurrent_fills() {
        let budget = 2 * SMALL * WORD_BYTES;
        let pool = test_pool(budget);
        let guard = pool.0.enforcing.lock().expect("enforcement lock");
        let gate = Arc::new(std::sync::Barrier::new(9));
        let threads: Vec<_> = (0..8u64)
            .map(|seed| {
                let pool = pool.clone();
                let gate = Arc::clone(&gate);
                std::thread::spawn(move || {
                    pool.insert_with(SMALL, ChunkHints::default(), &TEST_CODEC, |dst| {
                        gate.wait();
                        gate.wait();
                        dst.copy_from_slice(&payload(SMALL, seed));
                    })
                })
            })
            .collect();
        gate.wait();
        let reserved = pool.stats().resident_bytes;
        // Release every producer even if the assertion fails.
        gate.wait();
        let handles: Vec<_> = threads
            .into_iter()
            .map(|t| t.join().expect("producer panicked"))
            .collect();
        drop(guard);
        assert!(reserved <= u64::cast_from(budget + SMALL * WORD_BYTES));
        assert!(pool.stats().direct_extent_inserts > 0);
        for (seed, handle) in handles.iter().enumerate() {
            assert_eq!(read(handle), payload(SMALL, u64::cast_from(seed)));
        }
        drop(handles);
        assert_eq!(pool.stats().resident_bytes, 0);
        assert_eq!(pool.stats().live_chunks, 0);
    }

    #[mz_ore::test]
    fn set_budget_retunes_in_place() {
        let pool = test_pool(usize::MAX);
        let mut handles = Vec::new();
        for seed in 0..8 {
            handles.push(insert(&pool, &mut payload(SMALL, 200 + seed)));
        }
        assert_eq!(pool.stats().evictions_compress, 0);

        // Shrinking the budget evicts immediately.
        pool.set_budget(128 << 10);
        let stats = pool.stats();
        assert!(stats.resident_bytes <= 128 << 10);
        assert!(stats.evictions_compress >= 6);

        // Growing it leaves headroom: a fresh insert stays resident.
        pool.set_budget(usize::MAX);
        let h = insert(&pool, &mut payload(SMALL, 300));
        assert_eq!(h.residency(), Residency::UnbackedResident);
        for h in &handles {
            assert_eq!(read(h).len(), SMALL);
        }
    }

    #[mz_ore::test]
    fn second_chance_prefers_untouched_victims() {
        // Budget holds one and a half small chunks.
        let pool = test_pool((64 << 10) + (32 << 10));
        let orig_a = payload(SMALL, 8);
        let handle_a = insert(&pool, &mut orig_a.clone());
        assert_eq!(read(&handle_a), orig_a);
        // Inserting B overflows the budget; A is older but touched, so the
        // enforcer gives it a second chance and evicts untouched B instead.
        let handle_b = insert(&pool, &mut payload(SMALL, 9));
        assert_eq!(handle_a.residency(), Residency::UnbackedResident);
        assert_eq!(handle_b.residency(), Residency::Evicted);
    }

    /// Depth-hinted chunks are evicted before younger ones: the deep chunk
    /// loses even though the young chunk is older and both are untouched
    /// (plain FIFO would have evicted the older, young one). Also exercises
    /// band clamping: depths beyond the last band share it.
    #[mz_ore::test]
    fn eviction_prefers_deeper_chunks() {
        // Budget of one small chunk.
        let pool = test_pool(64 << 10);
        let young = insert(&pool, &mut payload(SMALL, 900));
        let deep = insert_at_depth(&pool, 255, &mut payload(SMALL, 901));
        assert_eq!(young.residency(), Residency::UnbackedResident);
        assert_eq!(deep.residency(), Residency::Evicted);
    }

    /// Eager backing visits deeper chunks first, mirroring eviction order,
    /// so the chunks evicted first are the ones already backed.
    #[mz_ore::test]
    fn backing_prefers_deeper_chunks() {
        let pool = test_pool(256 << 20);
        let young = insert(&pool, &mut payload(SMALL, 902));
        let deep = insert_at_depth(&pool, 2, &mut payload(SMALL, 903));
        assert!(pool.back_step());
        assert_eq!(deep.residency(), Residency::BackedResident);
        assert_eq!(young.residency(), Residency::UnbackedResident);
        assert!(pool.back_step());
        assert_eq!(young.residency(), Residency::BackedResident);
    }

    #[mz_ore::test]
    fn empty_insert_consumes_no_slot() {
        let pool = test_pool(256 << 20);
        let mut data = Vec::new();
        let handle = insert(&pool, &mut data);
        assert_eq!(handle.size_class_bytes(), None);
        assert!(read(&handle).is_empty());
        // Reads clear the destination even for empty chunks.
        let mut out = vec![1u64, 2, 3];
        handle.read_into(&mut out);
        assert!(out.is_empty());
        drop(handle);
        let stats = pool.stats();
        assert_eq!(stats.resident_bytes, 0);
        assert_eq!(stats.writes_elided, 0);
    }

    #[mz_ore::test]
    fn oversize_round_trips() {
        let pool = test_pool(256 << 20);
        let words = SIZE_CLASSES[SIZE_CLASSES.len() - 1] / WORD_BYTES + 1;
        let orig = payload(words, 10);
        let handle = insert(&pool, &mut orig.clone());
        assert_eq!(handle.residency(), Residency::Oversize);
        assert_eq!(handle.size_class_bytes(), None);
        let stats = pool.stats();
        assert_eq!(stats.oversize_bytes, u64::cast_from(words * WORD_BYTES));
        // The payload outgrew the largest class, and no class was exhausted.
        assert_eq!(stats.oversize_payloads, 1);
        assert_eq!(stats.slot_exhausted_fallbacks, 0);
        // Explicit eviction and budget enforcement leave oversize chunks
        // resident.
        pool.evict(&handle);
        pool.enforce_budget();
        assert_eq!(handle.residency(), Residency::Oversize);
        assert_eq!(read(&handle), orig);
        drop(handle);
        let stats = pool.stats();
        assert_eq!(stats.oversize_bytes, 0);
        assert_eq!(stats.resident_bytes, 0);
    }

    #[mz_ore::test]
    fn payload_lands_in_smallest_fitting_class() {
        let pool = test_pool(256 << 20);
        let handle = insert(&pool, &mut payload((100 << 10) / WORD_BYTES, 11));
        assert_eq!(handle.size_class_bytes(), Some(128 << 10));
        let exact = insert(&pool, &mut payload(SMALL, 12));
        assert_eq!(exact.size_class_bytes(), Some(64 << 10));
    }

    #[mz_ore::test]
    #[cfg_attr(miri, ignore)] // too slow
    fn multithreaded_smoke() {
        // Budget of one small chunk: four inserting threads keep the pool
        // over budget, so every insert's enforcement pass selects victims
        // owned by other threads, racing cross-thread eviction against
        // copy-out reads and frees.
        let pool = test_pool(64 << 10);
        let per_thread = rounds(50, 3);
        let threads: Vec<_> = (0..4u64)
            .map(|t| {
                let pool = pool.clone();
                std::thread::spawn(move || {
                    for round in 0..per_thread {
                        let seed = t * 1000 + round;
                        let orig = payload(SMALL, seed);
                        let handle = insert(&pool, &mut orig.clone());
                        pool.evict(&handle);
                        assert_eq!(read(&handle), orig);
                        // Enforcement racing reads must never corrupt them.
                        pool.enforce_budget();
                        assert_eq!(read(&handle), orig);
                        drop(handle);
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().expect("worker thread panicked");
        }
        let stats = pool.stats();
        assert_eq!(stats.inserts, 4 * per_thread);
        assert_eq!(stats.frees, 4 * per_thread);
        assert_eq!(stats.resident_bytes, 0);
    }

    #[mz_ore::test]
    #[cfg_attr(miri, ignore)] // too slow
    fn concurrent_read_enforce_churn() {
        // Races the three actors that can touch one chunk's slot: readers
        // copying shared chunks out and verifying them, an enforcer evicting
        // them (the zero budget makes every chunk a victim), and a churner
        // whose insert/free traffic turns the queue over. Contents are
        // asserted on every read, so an eviction or slot recycle racing a
        // copy-out shows up as corruption.
        let pool = test_pool(0);
        let shared: Arc<Vec<(Vec<u64>, ChunkHandle)>> = Arc::new(
            (0..4u64)
                .map(|seed| {
                    let orig = payload(SMALL, 600 + seed);
                    let handle = insert(&pool, &mut orig.clone());
                    (orig, handle)
                })
                .collect(),
        );
        let churn = rounds(300, 6);
        let mut threads = Vec::new();
        for t in 0..2u64 {
            let shared = Arc::clone(&shared);
            threads.push(std::thread::spawn(move || {
                for round in 0..churn {
                    let (orig, handle) = &shared[usize::cast_from((t + round) % 4)];
                    assert_eq!(&read(handle), orig);
                }
            }));
        }
        {
            let pool = pool.clone();
            threads.push(std::thread::spawn(move || {
                for _ in 0..2 * churn {
                    pool.enforce_budget();
                }
            }));
        }
        {
            let pool = pool.clone();
            threads.push(std::thread::spawn(move || {
                for round in 0..churn {
                    let orig = payload(SMALL, 700 + round);
                    let handle = insert(&pool, &mut orig.clone());
                    assert_eq!(read(&handle), orig);
                }
            }));
        }
        for thread in threads {
            thread.join().expect("worker thread panicked");
        }
        drop(shared);
        assert_eq!(pool.stats().resident_bytes, 0);
    }

    /// Read-only traffic never raises resident bytes: every chunk starts
    /// evicted and is then read once, with no inserts in between. Reads copy
    /// out of the extents and leave every chunk evicted, so a seek-heavy
    /// phase costs no pool memory at all.
    #[mz_ore::test]
    fn reads_never_raise_resident_bytes() {
        let pool = test_pool(128 << 10);
        let origs: Vec<_> = (0..8u64).map(|seed| payload(SMALL, 300 + seed)).collect();
        let handles: Vec<_> = origs
            .iter()
            .map(|o| insert(&pool, &mut o.clone()))
            .collect();
        for handle in &handles {
            pool.evict(handle);
        }
        assert_eq!(pool.stats().resident_bytes, 0);
        for (index, handle) in handles.iter().enumerate() {
            assert_eq!(read(handle), origs[index]);
            assert_eq!(handle.residency(), Residency::Evicted);
            assert_eq!(pool.stats().resident_bytes, 0);
        }
    }

    /// Evict-then-free churn under a generous RSS target: the compressed
    /// tier never crosses its cap, so enforcement never visits (and never
    /// drops) extent-queue entries, and pruning alone must keep the queue
    /// proportional to the live resident extents.
    #[mz_ore::test]
    #[cfg_attr(miri, ignore)] // too slow
    fn extent_queue_stays_bounded_under_cap() {
        let pool = test_pool(256 << 20);
        pool.set_rss_target(1 << 40);
        for seed in 0..rounds(1000, 48) {
            let handle = insert(&pool, &mut payload(SMALL, seed));
            pool.evict(&handle);
            drop(handle);
        }
        assert_eq!(pool.stats().extent_resident_bytes, 0);
        let len = pool.extent_queue_len();
        assert!(
            len <= 32,
            "extent queue holds {len} entries for zero resident extents",
        );
    }

    /// A warm slot reused for a smaller payload round-trips: the tail
    /// release past the new payload must not disturb the payload itself,
    /// and the ledger credits exactly the payload.
    #[mz_ore::test]
    fn warm_reuse_with_smaller_payload_round_trips() {
        // Budget 8 MiB: warm cap = 1 MiB, so a 64 KiB slot parks warm.
        let pool = test_pool(8 << 20);
        let full = insert(&pool, &mut payload(SMALL, 60));
        drop(full);
        assert_eq!(pool.stats().warm_bytes, 64 << 10, "freed slot parks warm");
        // A payload of just over a page reuses the warm slot; the slot's
        // pages past it are released.
        let words = 4096 / WORD_BYTES + 1;
        let orig = payload(words, 61);
        let handle = insert(&pool, &mut orig.clone());
        let stats = pool.stats();
        assert_eq!(stats.warm_reuses, 1, "reused the warm slot");
        assert_eq!(stats.resident_bytes, u64::cast_from(words * WORD_BYTES));
        assert_eq!(read(&handle), orig);
        // Round-trips through the extent as well.
        pool.evict(&handle);
        pool.poison_free_slots();
        assert_eq!(read(&handle), orig);
        drop(handle);
        assert_eq!(pool.stats().resident_bytes, 0);
    }

    /// Heap-backed chunks count as resident but can never be evicted, so
    /// the budget must not force slotted chunks out on their account: with
    /// unevictable bytes alone exceeding the budget, a slotted chunk that
    /// fits the budget stays resident.
    #[mz_ore::test]
    fn unevictable_bytes_do_not_force_eviction() {
        // One 64 KiB slot per class: the second and third inserts fall
        // back to the heap.
        let pool = Pool::with_class_capacity(64 << 10).expect("pool creation");
        pool.set_budget(64 << 10);
        let slotted = insert(&pool, &mut payload(SMALL, 91));
        let heap_a = insert(&pool, &mut payload(SMALL, 92));
        let heap_b = insert(&pool, &mut payload(SMALL, 93));
        assert_eq!(heap_a.residency(), Residency::Oversize);
        assert_eq!(heap_b.residency(), Residency::Oversize);
        let stats = pool.stats();
        assert!(stats.oversize_bytes > 64 << 10, "unevictable exceed budget");
        assert_eq!(slotted.residency(), Residency::UnbackedResident);
        assert_eq!(stats.evictions_compress, 0);
        assert_eq!(read(&slotted), payload(SMALL, 91));
        assert_eq!(read(&heap_a), payload(SMALL, 92));
    }

    /// A slotless empty chunk survives an explicit evict with spill
    /// scheduling enabled: nothing is handed to the spill threads and the
    /// chunk stays readable.
    #[mz_ore::test]
    fn evict_of_empty_chunk_is_a_no_op() {
        let pool = test_pool(usize::MAX);
        pool.enable_spill_without_threads();
        let empty = insert(&pool, &mut Vec::new());
        pool.evict(&empty);
        assert_eq!(empty.residency(), Residency::UnbackedResident);
        assert!(!pool.spill_step(), "nothing was scheduled");
        assert_eq!(pool.stats().spill_scheduled, 0);
        assert!(read(&empty).is_empty());
    }

    #[mz_ore::test]
    fn queue_stays_bounded_under_budget() {
        // Chunk churn that never exceeds the budget: the enforcer's eviction
        // loop never runs, so stale queue entries must be reclaimed by
        // pruning alone.
        let pool = test_pool(256 << 20);
        for seed in 0..rounds(1000, 48) {
            let handle = insert(&pool, &mut payload(SMALL, seed));
            drop(handle);
        }
        let len = pool.queue_len();
        assert!(len <= 32, "queue holds {len} entries for zero live chunks");
    }

    #[mz_ore::test]
    fn budget_pass_charges_each_hand_off_once() {
        let pool = test_pool(usize::MAX);
        pool.enable_spill_without_threads();
        let handles: Vec<_> = (0..16)
            .map(|seed| insert(&pool, &mut payload(SMALL, 500 + seed)))
            .collect();
        // The first sweep hands off the 12 untouched chunks and spends the
        // 4 touched chunks' second chance. The second sweep revisits the
        // handed-off entries before it reaches the touched ones, and
        // charging those again would exhaust the quota first.
        for handle in &handles[12..] {
            let _ = read(handle);
        }
        pool.set_budget(0);
        for handle in &handles {
            assert_eq!(
                handle.residency(),
                Residency::WriteInFlight,
                "the pass hands off the whole overage it saw",
            );
        }
        while pool.spill_step() {}
        for (i, handle) in handles.iter().enumerate() {
            assert_eq!(read(handle), payload(SMALL, 500 + u64::cast_from(i)));
        }
    }

    #[mz_ore::test]
    fn budget_pass_trims_the_tier_between_evictions() {
        const CHUNKS: u64 = 32;
        let pool = test_pool(256 << 20);
        pool.set_rss_target(1 << 30);
        let handles: Vec<_> = (0..CHUNKS)
            .map(|seed| insert(&pool, &mut payload(SMALL, 600 + seed)))
            .collect();
        // The largest extent a chunk evicts to, measured on a probe chunk.
        let extent = {
            let probe = insert(&pool, &mut payload(SMALL, 600));
            pool.evict(&probe);
            pool.stats().extent_resident_bytes
        };
        assert!(extent > 0);
        let cap = extent + extent / 2;
        // Spill threads that exist but take no hand-off: the backstop then
        // applies to inline passes, and nothing else pages out.
        pool.0.spill.threads.store(1, Ordering::Relaxed);
        // With a zero budget the slot budget, insertion slack, and warm cap
        // are all zero, so the whole target is tier capacity.
        pool.set_rss_target(usize::cast_from(cap));

        // Shrinking the budget evicts every chunk inline in one pass. The
        // hook fires after the evicting pass and before the trim that
        // follows it, so it observes the tier the pass left behind.
        let after_pass = std::rc::Rc::new(std::cell::Cell::new(0));
        let observed = std::rc::Rc::clone(&after_pass);
        let inner = Arc::clone(&pool.0);
        ENFORCE_BUDGET_HOOK.with(|cell| {
            *cell.borrow_mut() = Some(Box::new(move || {
                observed.set(inner.counters.extent_resident_bytes.load(Ordering::Relaxed));
            }));
        });
        pool.set_budget(0);
        assert_eq!(pool.0.compressed_cap(), cap);
        assert!(
            after_pass.get() <= 2 * cap + extent,
            "tier {} after the pass exceeds the backstop {} plus one extent {}",
            after_pass.get(),
            2 * cap,
            extent,
        );
        for (i, handle) in handles.iter().enumerate() {
            assert_eq!(read(handle), payload(SMALL, 600 + u64::cast_from(i)));
        }
    }

    #[mz_ore::test]
    fn spill_async_evict_round_trip() {
        let pool = test_pool(usize::MAX);
        pool.enable_spill_without_threads();
        let h = insert(&pool, &mut payload(SMALL, 400));
        pool.evict(&h);
        assert_eq!(h.residency(), Residency::WriteInFlight);
        // Readable while in flight: the slot is still populated, and the
        // copy-out coexists with the spill thread's compression read.
        assert_eq!(read(&h), payload(SMALL, 400));
        // Reads leave no trace, so the eviction commits.
        assert!(pool.spill_step());
        assert_eq!(h.residency(), Residency::Evicted);
        let stats = pool.stats();
        assert_eq!(stats.spill_scheduled, 1);
        assert_eq!(stats.evictions_compress, 1);
        pool.poison_free_slots();
        assert_eq!(read(&h), payload(SMALL, 400));
    }

    #[mz_ore::test]
    fn spill_freed_while_queued_is_elided() {
        let pool = test_pool(usize::MAX);
        pool.enable_spill_without_threads();
        let h = insert(&pool, &mut payload(SMALL, 401));
        pool.evict(&h);
        assert_eq!(h.residency(), Residency::WriteInFlight);
        drop(h);
        assert!(pool.spill_step());
        let stats = pool.stats();
        assert_eq!(stats.spill_cancelled, 1);
        assert_eq!(stats.writes_elided, 1, "freed before compression: elided");
        assert_eq!(stats.extent_bytes_written, 0, "no extent was written");
        assert_eq!(stats.resident_bytes, 0, "slot accounting settled");
    }

    #[mz_ore::test]
    fn spill_take_in_flight_cancels_write() {
        let pool = test_pool(usize::MAX);
        pool.enable_spill_without_threads();
        let orig = payload(SMALL, 402);
        let h = insert(&pool, &mut orig.clone());
        pool.evict(&h);
        assert_eq!(h.residency(), Residency::WriteInFlight);
        let mut out = Vec::new();
        h.take(&mut out);
        assert_eq!(out, orig);
        assert!(pool.spill_step());
        let stats = pool.stats();
        assert_eq!(stats.frees, 1);
        assert_eq!(stats.spill_cancelled, 1);
        assert_eq!(stats.writes_elided, 1, "taken before compression: elided");
        assert_eq!(stats.extent_bytes_written, 0, "no extent was written");
        assert_eq!(stats.resident_bytes, 0, "slot accounting settled");
        assert_eq!(stats.live_chunks, 0);
    }

    #[mz_ore::test]
    #[cfg_attr(miri, ignore)] // too slow
    fn spill_threads_end_to_end() {
        let pool = test_pool(128 << 10);
        pool.set_spill_threads(2);
        let mut handles = Vec::new();
        for seed in 0..rounds(16, 6) {
            handles.push(insert(&pool, &mut payload(SMALL, 500 + seed)));
        }
        pool.quiesce_spill();
        let stats = pool.stats();
        assert!(
            stats.spill_scheduled > 0,
            "budget pressure should have scheduled spills",
        );
        for (i, h) in handles.iter().enumerate() {
            assert_eq!(read(h), payload(SMALL, 500 + u64::cast_from(i)));
        }
        pool.join_spill_threads();
    }

    #[mz_ore::test]
    #[cfg_attr(miri, ignore)] // too slow
    fn spill_threads_count_the_bytes_they_evict() {
        let pool = test_pool(usize::MAX);
        assert_eq!(pool.stats().spill_threads, 0, "none spawned yet");
        pool.set_spill_threads(2);
        assert_eq!(pool.stats().spill_threads, 2);
        let handle = insert(&pool, &mut payload(SMALL, 1));
        pool.evict(&handle);
        pool.quiesce_spill();
        let stats = pool.stats();
        assert_eq!(stats.evictions_compress, 1);
        assert_eq!(
            stats.spill_evicted_bytes,
            u64::cast_from(SMALL * WORD_BYTES),
            "uncompressed bytes, not the extent's"
        );
        pool.set_spill_threads(0);
        assert_eq!(pool.stats().spill_threads, 0, "evictions run inline");
        pool.join_spill_threads();
    }

    #[mz_ore::test]
    fn evictions_in_flight_leave_out_eager_backing() {
        let pool = test_pool(usize::MAX);
        pool.enable_spill_without_threads();
        let _backed = insert(&pool, &mut payload(SMALL, 1));
        let evicted = insert(&pool, &mut payload(SMALL, 2));
        pool.evict(&evicted);
        let in_flight = |pool: &Pool| {
            let stats = pool.stats();
            (stats.spill_in_flight, stats.spill_evictions_in_flight)
        };
        assert_eq!(in_flight(&pool), (1, 1), "the queued eviction");
        assert!(pool.back_step(), "backs the other chunk");
        assert_eq!(in_flight(&pool), (1, 1));
        assert!(pool.spill_step());
        assert_eq!(in_flight(&pool), (0, 0));

        let pool = test_pool(usize::MAX);
        pool.set_rss_target(usize::MAX / 2);
        pool.set_spill_threads(2);
        pool.set_eager_backing(true);
        let _chunks: Vec<_> = (0..64)
            .map(|i| insert(&pool, &mut payload(SMALL, i)))
            .collect();
        while pool.stats().eager_backs < 64 {
            assert_eq!(pool.stats().spill_evictions_in_flight, 0);
            std::thread::yield_now();
        }
        pool.set_eager_backing(false);
        pool.quiesce_spill();
        pool.join_spill_threads();
    }

    /// Races the `WriteInFlight` protocol in its true concurrent form:
    /// spill threads compress slots without the state lock while owner
    /// threads copy the same chunks out under it and drop chunks mid-flight
    /// (both cancellation windows). Contents are asserted on every read, so
    /// a compression or slot release racing a copy-out shows up as
    /// corruption; under Miri the aliasing itself is checked.
    #[mz_ore::test]
    fn spill_threads_race_reads_and_drops() {
        let pool = test_pool(usize::MAX);
        pool.set_spill_threads(2);
        let iters = rounds(50, 6);
        let mut threads = Vec::new();
        for t in 0..2u64 {
            let pool = pool.clone();
            threads.push(std::thread::spawn(move || {
                for round in 0..iters {
                    let orig = payload(SMALL, t * 10_000 + round);
                    let handle = insert(&pool, &mut orig.clone());
                    // Hands the chunk to the spill threads (`WriteInFlight`).
                    pool.evict(&handle);
                    // Copy-out read racing the unlocked compression read.
                    assert_eq!(read(&handle), orig);
                    if round % 2 == 0 {
                        // Free while queued or mid-compression: the
                        // cancellation windows own the deferred cleanup.
                        drop(handle);
                    } else {
                        assert_eq!(read(&handle), orig);
                    }
                }
            }));
        }
        for thread in threads {
            thread.join().expect("worker thread panicked");
        }
        pool.quiesce_spill();
        pool.join_spill_threads();
        assert_eq!(pool.stats().resident_bytes, 0);
    }

    #[mz_ore::test]
    fn read_in_place_races_eviction_and_slot_reuse() {
        // In-place readers verify contents twice per borrow, with a yield
        // between, while an enforcer evicts (the budget fits two of the four
        // shared chunks), admitting reads steal slots back, spill threads
        // back and evict, and a churner recycles freed slots. A slot released
        // under a live borrow shows up as corruption on the second check.
        let pool = test_pool(2 * SMALL * WORD_BYTES);
        pool.set_spill_threads(2);
        pool.set_eager_backing(true);
        let shared: Arc<Vec<(Vec<u64>, ChunkHandle)>> = Arc::new(
            (0..4u64)
                .map(|seed| {
                    let orig = payload(SMALL, 950 + seed);
                    let handle = insert(&pool, &mut orig.clone());
                    (orig, handle)
                })
                .collect(),
        );
        let churn = rounds(300, 6);
        let mut threads = Vec::new();
        for t in 0..2u64 {
            let shared = Arc::clone(&shared);
            threads.push(std::thread::spawn(move || {
                for round in 0..churn {
                    let (orig, handle) = &shared[usize::cast_from((t + round) % 4)];
                    assert_eq!(&read_admit(handle), orig);
                    if let Some(borrowed) = handle.read_in_place() {
                        assert_eq!(borrowed.words(), &orig[..]);
                        std::thread::yield_now();
                        assert_eq!(borrowed.words(), &orig[..]);
                    }
                }
            }));
        }
        {
            let pool = pool.clone();
            threads.push(std::thread::spawn(move || {
                for _ in 0..2 * churn {
                    pool.enforce_budget();
                }
            }));
        }
        {
            let pool = pool.clone();
            threads.push(std::thread::spawn(move || {
                for round in 0..churn {
                    let orig = payload(SMALL, 1_000 + round);
                    let handle = insert(&pool, &mut orig.clone());
                    assert_eq!(read(&handle), orig);
                }
            }));
        }
        for thread in threads {
            thread.join().expect("worker thread panicked");
        }
        drop(shared);
        pool.quiesce_spill();
        pool.join_spill_threads();
        assert_eq!(pool.stats().resident_bytes, 0);
    }

    /// The identity codec stores the body verbatim: eviction and reads,
    /// whole and by range, reconstruct it unchanged.
    #[mz_ore::test]
    fn identity_codec_round_trips() {
        let pool = test_pool(usize::MAX);
        let want = payload(SMALL, 601);
        let h = pool.insert_with(SMALL, ChunkHints::default(), &IDENTITY_CODEC, |dst| {
            dst.copy_from_slice(&want);
        });
        assert_eq!(read(&h), want);
        pool.evict(&h);
        assert_eq!(read(&h), want, "round-trips through the extent");
        pool.evict(&h);
        let mut range = Vec::new();
        h.read_range_into(8..24, &mut range);
        assert_eq!(range, want[8..24], "range reads copy the range directly");
    }

    #[mz_ore::test]
    fn insert_with_fills_in_place() {
        let pool = test_pool(usize::MAX);
        let want = payload(SMALL, 600);
        let h = pool.insert_with(SMALL, ChunkHints::default(), &TEST_CODEC, |dst| {
            assert_eq!(dst.len(), SMALL, "fill sees exactly the chunk length");
            dst.copy_from_slice(&want);
        });
        assert_eq!(h.residency(), Residency::UnbackedResident);
        assert_eq!(read(&h), want);
        pool.evict(&h);
        assert_eq!(read(&h), want, "round-trips through the extent");

        // Empty and oversize take their fallback paths.
        let empty = pool.insert_with(0, ChunkHints::default(), &TEST_CODEC, |dst| {
            assert!(dst.is_empty())
        });
        assert!(read(&empty).is_empty());
        let big_len = (SIZE_CLASSES[SIZE_CLASSES.len() - 1] / WORD_BYTES) + 1;
        let big = pool.insert_with(big_len, ChunkHints::default(), &TEST_CODEC, |dst| {
            dst.fill(7)
        });
        assert_eq!(big.residency(), Residency::Oversize);
        assert_eq!(read(&big).len(), big_len);
    }

    #[mz_ore::test]
    fn slot_exhaustion_degrades_to_heap() {
        // Two 64 KiB slots per class at this capacity; the third insert finds
        // no slot and must fall back to the heap rather than panic.
        let pool = Pool::with_class_capacity(128 << 10).expect("pool creation");
        let a = insert(&pool, &mut payload(SMALL, 700));
        let b = insert(&pool, &mut payload(SMALL, 701));
        let c = insert(&pool, &mut payload(SMALL, 702));
        assert_eq!(a.residency(), Residency::UnbackedResident);
        assert_eq!(b.residency(), Residency::UnbackedResident);
        assert_eq!(
            c.residency(),
            Residency::Oversize,
            "fallback is heap-backed"
        );
        assert_eq!(pool.stats().slot_exhausted_fallbacks, 1);
        assert_eq!(read(&c), payload(SMALL, 702));
        // Freeing a slotted chunk lets the next insert use the region again.
        drop(a);
        let d = insert(&pool, &mut payload(SMALL, 703));
        assert_eq!(d.residency(), Residency::UnbackedResident);
        assert_eq!(read(&d), payload(SMALL, 703));
    }

    /// A typed body whose serialized form is its words.
    #[derive(Debug, PartialEq)]
    struct Words(Vec<u64>);

    impl TypedBody for Words {
        fn words(&self) -> usize {
            self.0.len()
        }

        fn serialize_into(&self, dst: &mut [u64]) {
            dst.copy_from_slice(&self.0);
        }

        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        fn into_any(self: Box<Self>) -> Box<dyn std::any::Any> {
            self
        }
    }

    fn insert_typed(pool: &Pool, words: Vec<u64>) -> ChunkHandle {
        pool.insert_typed(Box::new(Words(words)), ChunkHints::default(), &TEST_CODEC)
    }

    fn borrowed(handle: &ChunkHandle) -> Option<Vec<u64>> {
        handle.with_typed(|typed| {
            typed.map(|typed| {
                let words = typed.as_any().downcast_ref::<Words>().expect("test body");
                words.0.clone()
            })
        })
    }

    fn taken(typed: Box<dyn TypedBody>) -> Vec<u64> {
        typed.into_any().downcast::<Words>().expect("test body").0
    }

    #[mz_ore::test]
    fn typed_insert_borrows_and_takes_without_serializing() {
        let pool = test_pool(256 << 20);
        let orig = payload(SMALL, 800);
        let handle = insert_typed(&pool, orig.clone());
        assert_eq!(handle.residency(), Residency::UnbackedResident);
        assert!(handle.is_typed());
        assert_eq!(pool.stats().resident_bytes, 64 << 10);
        assert_eq!(borrowed(&handle), Some(orig.clone()));
        assert_eq!(read(&handle), orig, "copy-out serializes on demand");
        let body = handle.take_typed().expect("resident typed body");
        assert_eq!(taken(body), orig);
        let stats = pool.stats();
        assert_eq!(stats.resident_bytes, 0);
        assert_eq!(stats.live_chunks, 0);
        assert_eq!(stats.frees, 1);
        assert_eq!(stats.extent_bytes_written, 0);
    }

    #[mz_ore::test]
    fn typed_ranged_reads_match_full_read_slice() {
        let pool = test_pool(256 << 20);
        let orig = payload(SMALL, 801);
        let handle = insert_typed(&pool, orig.clone());
        for range in [0..1, 7..SMALL - 3, SMALL - 1..SMALL, 0..SMALL] {
            let mut out = Vec::new();
            handle.read_range_into(range.clone(), &mut out);
            assert_eq!(out, orig[range]);
        }
    }

    #[mz_ore::test]
    fn typed_evict_then_read_and_admit() {
        let pool = test_pool(256 << 20);
        let orig = payload(SMALL, 802);
        let handle = insert_typed(&pool, orig.clone());
        pool.evict(&handle);
        assert_eq!(handle.residency(), Residency::Evicted);
        assert!(!handle.is_typed());
        let stats = pool.stats();
        assert_eq!(stats.evictions_compress, 1);
        assert_eq!(stats.resident_bytes, 0);
        assert_eq!(borrowed(&handle), None);
        pool.poison_free_slots();
        assert_eq!(read(&handle), orig);
        assert_eq!(read_admit(&handle), orig);
        assert_eq!(handle.residency(), Residency::BackedResident);
        assert_eq!(pool.stats().admissions_budget, 1);
        assert_eq!(read(&handle), orig, "admitted chunk reads from its slot");
        let handle = handle
            .take_typed()
            .expect_err("an admitted chunk holds a slot, not a typed body");
        drop(handle);
        assert_eq!(pool.stats().resident_bytes, 0);
    }

    #[mz_ore::test]
    fn typed_eager_backing_keeps_the_body_and_makes_eviction_cheap() {
        let pool = test_pool(256 << 20);
        let orig = payload(SMALL, 803);
        let handle = insert_typed(&pool, orig.clone());
        assert!(pool.back_step(), "one chunk is backable");
        assert_eq!(handle.residency(), Residency::BackedResident);
        assert_eq!(borrowed(&handle), Some(orig.clone()));
        pool.evict(&handle);
        assert_eq!(handle.residency(), Residency::Evicted);
        let stats = pool.stats();
        assert_eq!(stats.eager_backs, 1);
        assert_eq!(stats.evictions_cheap, 1);
        assert_eq!(stats.evictions_compress, 0);
        assert_eq!(stats.resident_bytes, 0);
        assert_eq!(read(&handle), orig);
    }

    #[mz_ore::test]
    fn typed_take_after_backing_releases_the_extent() {
        let pool = test_pool(256 << 20);
        pool.set_rss_target(usize::MAX / 2);
        let orig = payload(SMALL, 804);
        let handle = insert_typed(&pool, orig.clone());
        assert!(pool.back_step());
        assert_eq!(handle.residency(), Residency::BackedResident);
        assert!(pool.stats().extent_resident_bytes > 0);
        let body = handle.take_typed().expect("backed typed body");
        assert_eq!(taken(body), orig);
        let stats = pool.stats();
        assert_eq!(stats.resident_bytes, 0);
        assert_eq!(stats.extent_resident_bytes, 0);
        assert_eq!(stats.live_chunks, 0);
    }

    #[mz_ore::test]
    fn typed_take_races_eager_backing() {
        let pool = test_pool(usize::MAX);
        pool.set_rss_target(usize::MAX / 2);
        pool.set_spill_threads(4);
        pool.set_eager_backing(true);
        for round in 0..rounds(20_000, 20) {
            let orig = payload(SMALL, round);
            match insert_typed(&pool, orig.clone()).take_typed() {
                Ok(body) => assert_eq!(taken(body), orig),
                // A spill thread is backing the body.
                Err(handle) => assert_eq!(read(&handle), orig),
            }
        }
        pool.set_eager_backing(false);
        pool.quiesce_spill();
        pool.join_spill_threads();
        assert_eq!(pool.stats().resident_bytes, 0);
    }

    #[mz_ore::test]
    fn typed_spill_evict_round_trip() {
        let pool = test_pool(usize::MAX);
        pool.enable_spill_without_threads();
        let orig = payload(SMALL, 805);
        let handle = insert_typed(&pool, orig.clone());
        pool.evict(&handle);
        assert_eq!(handle.residency(), Residency::WriteInFlight);
        assert_eq!(borrowed(&handle), Some(orig.clone()), "readable in flight");
        let handle = handle
            .take_typed()
            .expect_err("a spill thread owns an in-flight body");
        assert!(pool.spill_step());
        assert_eq!(handle.residency(), Residency::Evicted);
        let stats = pool.stats();
        assert_eq!(stats.evictions_compress, 1);
        assert_eq!(stats.resident_bytes, 0);
        pool.poison_free_slots();
        assert_eq!(read(&handle), orig);
    }

    #[mz_ore::test]
    fn typed_resident_bytes_track_typed_bodies() {
        let pool = test_pool(usize::MAX);
        let small = u64::cast_from(SMALL * WORD_BYTES);
        let typed = insert_typed(&pool, payload(SMALL, 807));
        let taken = insert_typed(&pool, payload(SMALL, 808));
        let slotted = insert(&pool, &mut payload(SMALL, 809));
        let stats = pool.stats();
        assert_eq!(stats.resident_bytes, 3 * small);
        assert_eq!(stats.typed_resident_bytes, 2 * small, "slots are not typed");
        let _body = taken.take_typed().expect("resident and unqueued");
        pool.evict(&typed);
        drop(slotted);
        assert_eq!(pool.stats().typed_resident_bytes, 0);
    }

    #[mz_ore::test]
    fn typed_spill_freed_while_queued_is_elided() {
        let pool = test_pool(usize::MAX);
        pool.enable_spill_without_threads();
        let handle = insert_typed(&pool, payload(SMALL, 806));
        pool.evict(&handle);
        assert_eq!(handle.residency(), Residency::WriteInFlight);
        drop(handle);
        assert!(pool.spill_step());
        let stats = pool.stats();
        assert_eq!(stats.spill_cancelled, 1);
        assert_eq!(stats.writes_elided, 1);
        assert_eq!(stats.extent_bytes_written, 0);
        assert_eq!(stats.resident_bytes, 0);
    }

    #[mz_ore::test]
    fn typed_budget_is_enforced_on_insert() {
        let budget = 4 * (64 << 10);
        let pool = test_pool(budget);
        let handles: Vec<_> = (0..16)
            .map(|seed| insert_typed(&pool, payload(SMALL, 900 + seed)))
            .collect();
        let stats = pool.stats();
        assert!(
            stats.resident_bytes <= u64::cast_from(budget) + insert_slack(u64::cast_from(budget)),
            "resident {} over budget {budget}",
            stats.resident_bytes,
        );
        assert!(stats.evictions_compress > 0);
        for (seed, handle) in handles.iter().enumerate() {
            assert_eq!(read(handle), payload(SMALL, 900 + u64::cast_from(seed)));
        }
        drop(handles);
        let stats = pool.stats();
        assert_eq!(stats.resident_bytes, 0);
        assert_eq!(stats.live_chunks, 0);
    }

    #[mz_ore::test]
    fn typed_body_beyond_the_classes_is_serialized_to_the_heap() {
        let pool = test_pool(256 << 20);
        let words = SIZE_CLASSES[SIZE_CLASSES.len() - 1] / WORD_BYTES + 1;
        let orig = payload(words, 807);
        let handle = insert_typed(&pool, orig.clone());
        assert_eq!(handle.residency(), Residency::Oversize);
        assert!(!handle.is_typed());
        assert_eq!(read(&handle), orig);
    }

    #[mz_ore::test]
    fn budget_with_footprint_within_is_the_largest_that_fits() {
        let gib = 1_u64 << 30;
        let edges = [
            0,
            1,
            7,
            8,
            9,
            10,
            19,
            20,
            100 << 20,
            10 * gib - 1,
            10 * gib,
            10 * gib + 1,
            10 * gib + 9,
        ];
        for bytes in edges.into_iter().chain((0..2_000).map(|i| i * 7_919_993)) {
            let budget = budget_with_footprint_within(bytes);
            assert!(
                budget_footprint(budget) <= bytes,
                "{budget} overfills {bytes}"
            );
            assert!(
                budget_footprint(budget + 1) > bytes,
                "{} also fits in {bytes}",
                budget + 1
            );
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod file_mode_tests;
