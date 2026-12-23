// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Durable storage for pinned plans.
//!
//! Pins live in a persist shard named by a catalog setting, so the catalog
//! does not grow with plan size and plans decode in parallel at open.
//!
//! A record is keyed by the `GlobalId` of the index or materialized view it
//! pins and by the LIR version it was written at. Applying a materialized view
//! replacement keeps the replacement's `GlobalId` while its `CatalogItemId`
//! goes away, so a record keyed by `GlobalId` survives the apply untouched. The
//! LIR version is in the key because live processes may run different
//! versions, as during a 0dt upgrade.
//!
//! Records are written after the catalog transaction that creates their item
//! commits, so a crash in between leaves the item without a record. The
//! watermark, the first user `GlobalId` allocated while pinning was enabled,
//! lets [`OpenedPins::take`] tell such a lost write from an item created before
//! pinning. That is why an item that cannot be pinned still gets a record,
//! [`PinRecord::Unpinnable`]. The watermark is a catalog setting, not an entry
//! in this shard, so a boot with pinning disabled clears it in the catalog
//! transaction it commits anyway and never opens the shard.
//!
//! # Why it is correct
//!
//! The shard changes only by compare-and-append, so its changes are totally
//! ordered, and the [`DurableCache`] holds exactly the shard's state as of the
//! upper it last synced to. Each property below is owned by one mechanism.
//!
//! 1. *One writer at a time.* A writable open appends its catalog epoch as the
//!    fence. Every write checks the fence in its local copy and then appends
//!    against that copy's upper, without syncing in between (it holds `&mut`),
//!    so it checks exactly the state it appends to. A copy that is behind
//!    cannot append: its upper no longer matches, so the append fails and
//!    resyncs, and the retry checks the fence again. A write ordered after a
//!    newer fence therefore sees it and is dropped, and a write ordered before
//!    it is seen by the open. Without the fence, a fenced-out leader's queued
//!    write could overwrite the new leader's record for the same key, since
//!    the LIR version need not change between releases. This relies on
//!    catalog epochs increasing with each writable open, and on a writable
//!    open that cannot append its fence failing without writing anything. A
//!    process that wrote unfenced could have its records overwritten by an
//!    older one that still sees the older fence. The fence supports one writer
//!    at a time, the catalog's leader: concurrent writable processes would
//!    fence each other out.
//! 2. *A writable open returns the state it fenced.* Each attempt rescans
//!    before building its append, so the contents returned are those the
//!    successful append was made against. A read-only open returns some
//!    earlier state and writes nothing, except that opening a shard no
//!    process has opened makes its first timestamp readable. That happens when
//!    a read-only process's catalog savepoint allocates the shard, and the
//!    shard is then never used again.
//! 3. *An open removes only stale entries:* unparsable ones, records under ids
//!    outside `item_ids`, and records superseded by a newer version not
//!    after the open's own. It never removes an id's newest record at or below
//!    its version, nor any record at a newer version.
//! 4. *A batch has the effect of its operations applied in order.*
//!    Operations on different ids commute, so it suffices that each id's
//!    operations compose correctly. A removal deletes the id's records at
//!    every version. A record writes the store's version and deletes older
//!    ones. So an id's last operation determines the result, except that a
//!    removal followed by a record must still delete the newer versions, which
//!    is why `PinChange` keeps `clear`. Retrying a batch recomputes its
//!    deletions, so a retry is idempotent.
//! 5. *Taking an id at or above the watermark that has no record finds a lost
//!    write.* User
//!    `GlobalId`s are allocated in increasing order, so an item created before
//!    pinning was enabled is below the watermark. A crash before the write, a
//!    write dropped after its retries, and a fenced write all leave the same
//!    missing record. The watermark covers only the latest enable: a boot
//!    with pinning disabled clears it and the next enabled boot sets it anew,
//!    so a write lost while pinning was enabled before then reads as
//!    predating pinning. Pinning is only turned off and on again after
//!    something has already gone wrong, so this is accepted.
//! 6. *Every write finishes or shows as stuck.* A batch is written, fenced, or
//!    dropped within `pinned_plan_write_retry_max_duration` plus one persist
//!    call, and its callers' futures resolve in every case. The queue is
//!    applied in order, so the oldest pending write's age, which the metrics
//!    expose, also grows while a persist call hangs. The queue is unbounded,
//!    so only the caller bounds the plans it holds.
//!
//! These rely on the caller to pass every catalog item's ids when opening (3);
//! to record every index and materialized view created while pinning is
//! enabled, commit the watermark to the catalog before writing the first such
//! record, clear it whenever a boot has pinning disabled, pass the committed
//! watermark when opening, and take every index and materialized view at boot,
//! since a lost write is found only by taking its id (5); and to pass its
//! current catalog epoch when writable, running without pinned plans if the
//! open fails (1); and to keep one `update` outstanding at a time, so that a
//! hung persist call holds back at most one batch of plans (6).
//!
//! `pinned_plans_model_tests.rs` checks 1, 3, 4, and 5's computation against
//! a model of the shard's contents, and `pinned_plans_turmoil_tests.rs` checks
//! 1, 2, 5, and 6 under simulated races, crashes, and partitions.
//!
//! The stored form must stay readable across releases. Keys are UTF-8:
//! `fence`, whose value is a catalog epoch in decimal, and `pin/<GlobalId>/<LIR
//! version>`, whose value is a tag byte followed by the payload, `P` and the
//! pin's JSON or `U` and the UTF-8 reason it could not be pinned.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::num::NonZeroUsize;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use mz_adapter_types::dyncfgs::PINNED_PLAN_WRITE_RETRY_MAX_DURATION;
use mz_compute_types::plan::LIR_VERSION;
use mz_compute_types::plan::pinned::{self, PinnedDataflow};
use mz_durable_cache::{DurableCache, DurableCacheCodec};
use mz_dyncfg::ConfigSet;
use mz_ore::channel::trigger;
use mz_ore::metric;
use mz_ore::metrics::{IntCounter, MetricsRegistry};
use mz_ore::soft_panic_or_log;
use mz_ore::task::{spawn, spawn_blocking};
use mz_persist_client::PersistClient;
use mz_persist_types::codec_impls::VecU8Schema;
use mz_persist_types::{Codec, ShardId};
use mz_repr::GlobalId;
use prometheus::Gauge;
use tokio::sync::mpsc;
// Under turmoil and tokio's paused clock, `tokio::time::sleep` advances a
// simulated clock that `std::time::Instant` does not see, and the retry budget
// must be measured on the clock the backoff sleeps on.
use tokio::time::Instant;
use tracing::{error, info, warn};

use crate::durable::Epoch;

const FENCE_KEY: &str = "fence";
const PINNED_TAG: u8 = b'P';
const UNPINNABLE_TAG: u8 = b'U';

// Chunks hold equal numbers of records, but plan sizes are skewed. With one
// chunk per core, a chunk that draws several large plans delays the whole
// decode, and more, smaller chunks even that out.
const DECODE_CHUNKS_PER_CORE: usize = 4;

const INITIAL_BACKOFF: Duration = Duration::from_millis(10);
const MAX_BACKOFF: Duration = Duration::from_secs(1);

/// What is stored for one index or materialized view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PinRecord {
    /// The plan the dataflow runs.
    Pinned(PinnedDataflow),
    /// The dataflow could not be pinned, for the given reason, and runs
    /// whatever the optimizer produces.
    Unpinnable(String),
}

impl PinRecord {
    fn encode(&self) -> Bytes {
        let (tag, payload) = match self {
            PinRecord::Pinned(pinned) => (PINNED_TAG, pinned::to_json(pinned)),
            PinRecord::Unpinnable(reason) => (UNPINNABLE_TAG, reason.as_bytes().to_vec()),
        };
        let mut bytes = Vec::with_capacity(1 + payload.len());
        bytes.push(tag);
        bytes.extend(payload);
        Bytes::from(bytes)
    }

    fn decode(bytes: &[u8]) -> Result<Self, String> {
        match bytes.split_first() {
            Some((&PINNED_TAG, json)) => pinned::from_json(json)
                .map(PinRecord::Pinned)
                .map_err(|e| e.to_string()),
            Some((&UNPINNABLE_TAG, reason)) => String::from_utf8(reason.to_vec())
                .map(PinRecord::Unpinnable)
                .map_err(|e| e.to_string()),
            Some((tag, _)) => Err(format!("unknown record tag {tag:#04x}")),
            None => Err("empty record".to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Key {
    Fence,
    Pin { id: GlobalId, lir_version: u64 },
}

impl Key {
    fn encode(&self) -> Bytes {
        match self {
            Key::Fence => Bytes::from_static(FENCE_KEY.as_bytes()),
            Key::Pin { id, lir_version } => Bytes::from(format!("pin/{id}/{lir_version}")),
        }
    }

    /// The range of keys holding `id`'s records, at every LIR version.
    fn pin_range(id: GlobalId) -> (Bound<Bytes>, Bound<Bytes>) {
        // `0` is the byte after `/`, so the range ends after the last
        // `pin/<id>/...` key and before any key of an id that extends `id`'s
        // string form, such as `u10` for `u1`.
        (
            Bound::Included(Bytes::from(format!("pin/{id}/"))),
            Bound::Excluded(Bytes::from(format!("pin/{id}0"))),
        )
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let key = std::str::from_utf8(bytes).ok()?;
        if key == FENCE_KEY {
            return Some(Key::Fence);
        }
        let (id, lir_version) = key.strip_prefix("pin/")?.split_once('/')?;
        Some(Key::Pin {
            id: id.parse().ok()?,
            lir_version: lir_version.parse().ok()?,
        })
    }
}

/// Keys and values stay raw bytes in the cache, so that an entry this release
/// cannot parse is reported and removed rather than panicking in the codec.
#[derive(Debug, PartialEq, Eq)]
struct PinCodec;

impl DurableCacheCodec for PinCodec {
    type Key = Bytes;
    type Val = Bytes;
    type KeyCodec = Bytes;
    type ValCodec = Bytes;

    fn schemas() -> (
        <Self::KeyCodec as Codec>::Schema,
        <Self::ValCodec as Codec>::Schema,
    ) {
        (VecU8Schema::default(), VecU8Schema::default())
    }

    fn encode(key: &Self::Key, val: &Self::Val) -> (Self::KeyCodec, Self::ValCodec) {
        (key.clone(), val.clone())
    }

    fn decode(key: &Self::KeyCodec, val: &Self::ValCodec) -> (Self::Key, Self::Val) {
        (key.clone(), val.clone())
    }
}

/// How the opening process may use the store.
#[derive(Debug, Clone, Copy)]
pub enum Access {
    /// Never writes: neither fences nor removes stale records at open, and
    /// refuses writes.
    ReadOnly,
    /// Writes, fenced by the catalog epoch the process holds.
    Writable { epoch: Epoch },
}

/// Configuration for [`PinnedPlanStoreHandle::spawn`].
#[derive(Debug, Clone)]
pub struct PinnedPlanStoreConfig {
    pub persist: PersistClient,
    pub shard_id: ShardId,
    /// Every `GlobalId` of every catalog item. A writable open removes the
    /// records of any id left out, which are those of dropped items.
    pub item_ids: BTreeSet<GlobalId>,
    pub access: Access,
    /// The `pinned_plan_watermark` catalog setting: the first user `GlobalId`
    /// allocated while pinning was enabled, or `None` if it is not. See
    /// [`Lookup::Lost`].
    pub watermark: Option<GlobalId>,
    /// Holds [`PINNED_PLAN_WRITE_RETRY_MAX_DURATION`], read at each write.
    pub dyncfgs: ConfigSet,
    pub metrics: PinnedPlanStoreMetrics,
}

/// Metrics for the pinned plan store.
#[derive(Debug, Clone)]
pub struct PinnedPlanStoreMetrics {
    write_retries: IntCounter,
    writes_dropped: IntCounter,
    writes_fenced: IntCounter,
    oldest_pending_write: Gauge,
}

impl PinnedPlanStoreMetrics {
    pub fn register(registry: &MetricsRegistry) -> Self {
        PinnedPlanStoreMetrics {
            write_retries: registry.register(metric!(
                name: "mz_pinned_plan_store_write_retries_total",
                help: "Writes to the pinned plan store retried after a conflict.",
            )),
            writes_dropped: registry.register(metric!(
                name: "mz_pinned_plan_store_writes_dropped_total",
                help: "Writes to the pinned plan store dropped after retrying for \
                       pinned_plan_write_retry_max_duration. The next boot reports the \
                       dropped pins as lost.",
            )),
            writes_fenced: registry.register(metric!(
                name: "mz_pinned_plan_store_writes_fenced_total",
                help: "Writes to the pinned plan store dropped because a newer process \
                       fenced this one out.",
            )),
            oldest_pending_write: registry.register(metric!(
                name: "mz_pinned_plan_store_oldest_pending_write_timestamp_seconds",
                help: "When the oldest write not yet applied to the pinned plan store was \
                       requested, in seconds since the Unix epoch, or 0 if none is pending.",
            )),
        }
    }
}

/// What the store holds for one id, see [`OpenedPins::take`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Lookup {
    /// The record at the newest LIR version not after this release's.
    Recorded { lir_version: u64, record: PinRecord },
    /// The record at the newest LIR version not after this release's could
    /// not be decoded.
    Unreadable(String),
    /// Only a newer release wrote a record. Not a lost write.
    NewerOnly,
    /// No record, at or above the watermark: the item committed but its record
    /// never landed. See the module docs, property 5.
    Lost,
    /// No record, and the item predates the watermark or there is none.
    Unrecorded,
}

/// The store's contents at open, restricted to `item_ids`.
#[derive(Debug, Default)]
pub struct OpenedPins {
    newest: BTreeMap<GlobalId, (u64, Result<PinRecord, String>)>,
    newer: BTreeSet<GlobalId>,
    watermark: Option<GlobalId>,
    taken: BTreeSet<GlobalId>,
}

impl OpenedPins {
    /// Removes and returns what the store holds for `id`.
    ///
    /// Taking an id twice reports a bug and returns [`Lookup::Unrecorded`],
    /// since the second take cannot tell a lost write from the first take.
    pub fn take(&mut self, id: GlobalId) -> Lookup {
        if !self.taken.insert(id) {
            soft_panic_or_log!("pinned plan record for {id} taken twice");
            return Lookup::Unrecorded;
        }
        match self.newest.remove(&id) {
            Some((lir_version, Ok(record))) => Lookup::Recorded {
                lir_version,
                record,
            },
            Some((_, Err(e))) => Lookup::Unreadable(e),
            None if self.newer.contains(&id) => Lookup::NewerOnly,
            None if self.watermark.is_some_and(|watermark| id >= watermark) => Lookup::Lost,
            None => Lookup::Unrecorded,
        }
    }
}

/// One reading of the store's entries, see [`PinnedPlanStore::scan`].
#[derive(Debug, Default)]
struct Scan {
    /// The newest record not after the store's LIR version for each live
    /// id, with that version.
    newest: BTreeMap<GlobalId, (u64, Bytes)>,
    /// Ids with a record at a version after the store's. Unreadable here, but
    /// not lost.
    newer: BTreeSet<GlobalId>,
    /// Entries a writable open removes.
    stale: Vec<Bytes>,
    unparsable: usize,
    dropped_item: usize,
    superseded: usize,
}

/// A writable open could not write its fence within
/// [`PINNED_PLAN_WRITE_RETRY_MAX_DURATION`], and changed nothing in the shard.
#[derive(Debug, thiserror::Error)]
#[error("could not fence the pinned plan store")]
pub struct CouldNotFence;

enum WriteOutcome {
    Written,
    /// A newer process fenced this one out.
    Fenced,
    /// The write kept conflicting for the whole retry budget.
    GaveUp,
}

struct PinnedPlanStore {
    lir_version: u64,
    /// `None` in a read-only process.
    epoch: Option<Epoch>,
    durable_cache: DurableCache<PinCodec>,
    dyncfgs: ConfigSet,
    metrics: PinnedPlanStoreMetrics,
    // `fence` runs on every write attempt. A process holds one epoch for its
    // lifetime, so one report is enough.
    reported_unparsable_fence: AtomicBool,
}

impl PinnedPlanStore {
    /// Opens the store at `lir_version`, the running release's LIR version
    /// outside of tests.
    ///
    /// Records under an id not in `item_ids` are stale, as are records
    /// superseded by one at a newer version not after `lir_version`. Records
    /// at versions after `lir_version` were written by a newer release and
    /// are kept but not returned. A writable open fences and removes stale
    /// records; a read-only open leaves both to the next writable open.
    async fn open_at(
        PinnedPlanStoreConfig {
            persist,
            shard_id,
            item_ids,
            access,
            watermark,
            dyncfgs,
            metrics,
        }: PinnedPlanStoreConfig,
        lir_version: u64,
    ) -> Result<(Self, OpenedPins), CouldNotFence> {
        let durable_cache = DurableCache::new(&persist, shard_id, "pinned plans").await;
        let epoch = match access {
            Access::ReadOnly => None,
            Access::Writable { epoch } => Some(epoch),
        };
        let mut store = PinnedPlanStore {
            lir_version,
            epoch,
            durable_cache,
            dyncfgs,
            metrics,
            reported_unparsable_fence: AtomicBool::new(false),
        };

        let mut scan = store.scan(&item_ids);
        if let Some(epoch) = epoch {
            // Each attempt rescans, so on success the returned contents are
            // exactly those the fence was written against.
            let outcome = store
                .write(|store| {
                    scan = store.scan(&item_ids);
                    let fence = (Key::Fence.encode(), Some(Bytes::from(epoch.to_string())));
                    let stale = scan.stale.iter().map(|key| (key.clone(), None));
                    std::iter::once(fence).chain(stale).collect()
                })
                .await;
            match outcome {
                WriteOutcome::Written => store.durable_cache.upgrade_version().await,
                WriteOutcome::Fenced => warn!(
                    %epoch,
                    "pinned plan store is fenced by a newer process; this process will not write"
                ),
                WriteOutcome::GaveUp => {
                    error!(
                        %epoch,
                        "could not fence the pinned plan store; running without pinned plans"
                    );
                    return Err(CouldNotFence);
                }
            }
        }

        // `take` compares user ids against the watermark, and a system id
        // compares below every user id.
        let watermark = match watermark {
            Some(watermark @ GlobalId::User(_)) => Some(watermark),
            Some(watermark) => {
                soft_panic_or_log!("pinned plan watermark {watermark} is not a user id");
                None
            }
            None => None,
        };
        let undecoded = std::mem::take(&mut scan.newest);
        let newest = decode_in_parallel(undecoded).await;

        info!(
            lir_version,
            read_only = epoch.is_none(),
            records = newest.len(),
            unreadable = newest.values().filter(|(_, r)| r.is_err()).count(),
            newer_only = scan.newer.len(),
            ?watermark,
            stale_unparsable = scan.unparsable,
            stale_dropped_item = scan.dropped_item,
            stale_superseded = scan.superseded,
            "opened the pinned plan store"
        );
        let opened = OpenedPins {
            newest,
            newer: scan.newer,
            watermark,
            taken: BTreeSet::new(),
        };
        Ok((store, opened))
    }

    /// Classify every entry in the local copy of the pinned plan shard.
    ///
    /// A pin record's disposition is that of the first row it matches:
    ///
    /// | pin record                                       | disposition |
    /// | :---                                             |:---|
    /// | at a version after the store's                   | kept, not returned, listed in `newer` |
    /// | under an id not in `item_ids`                    | stale |
    /// | its id's newest at or before the store's version | returned |
    /// | otherwise                                        | stale, superseded |
    fn scan(&self, item_ids: &BTreeSet<GlobalId>) -> Scan {
        let mut scan = Scan::default();
        for (key, val) in self.durable_cache.entries_local() {
            match Key::decode(key) {
                None => {
                    warn!(?key, "unparsable pinned plan key");
                    scan.unparsable += 1;
                    scan.stale.push(key.clone());
                }
                // Read before each write, see `fence`.
                Some(Key::Fence) => {}
                Some(Key::Pin { id, lir_version }) if lir_version > self.lir_version => {
                    scan.newer.insert(id);
                }
                Some(Key::Pin { id, .. }) if !item_ids.contains(&id) => {
                    scan.dropped_item += 1;
                    scan.stale.push(key.clone());
                }
                Some(Key::Pin { id, lir_version }) => {
                    let superseded = match scan.newest.get(&id).map(|(newest, _)| *newest) {
                        None => {
                            scan.newest.insert(id, (lir_version, val.clone()));
                            continue;
                        }
                        Some(newest) if newest > lir_version => lir_version,
                        Some(newest) => {
                            scan.newest.insert(id, (lir_version, val.clone()));
                            newest
                        }
                    };
                    scan.superseded += 1;
                    let superseded = Key::Pin {
                        id,
                        lir_version: superseded,
                    };
                    scan.stale.push(superseded.encode());
                }
            }
        }
        scan
    }

    /// The epoch of the newest process to open the store writable, as of the
    /// last sync.
    fn fence(&self) -> Option<i64> {
        let val = self.durable_cache.get_local(&Key::Fence.encode())?;
        let fence = std::str::from_utf8(val).ok().and_then(|s| s.parse().ok());
        // Failing closed would wedge the store, since the open's own fence
        // write is checked here too. Every writable open upgrades the shard's
        // persist version, and older builds halt rather than read it (see
        // `assert_code_can_read_data` in persist), so a fence in a newer format
        // never reaches this. Only corruption does.
        if fence.is_none() && !self.reported_unparsable_fence.swap(true, Ordering::Relaxed) {
            soft_panic_or_log!(
                "unparsable pinned plan fence {val:?}; writes are unfenced until the next \
                 writable open"
            );
        }
        fence
    }

    /// Applies the entries `entries` computes, retrying conflicts with backoff
    /// for up to [`PINNED_PLAN_WRITE_RETRY_MAX_DURATION`].
    ///
    /// A conflict syncs the cache, so `entries` is called again against the
    /// state that won, and the fence is checked against it.
    async fn write(
        &mut self,
        mut entries: impl FnMut(&Self) -> Vec<(Bytes, Option<Bytes>)>,
    ) -> WriteOutcome {
        let Some(epoch) = self.epoch else {
            soft_panic_or_log!("read-only process writing pinned plans");
            return WriteOutcome::Fenced;
        };
        let budget = PINNED_PLAN_WRITE_RETRY_MAX_DURATION.get(&self.dyncfgs);
        let start = Instant::now();
        let mut backoff = INITIAL_BACKOFF;
        loop {
            // TODO: Revisit before a pin decides what runs on concurrent
            // adapters. The fence admits one writer at a time.
            if self.fence().is_some_and(|fence| fence > epoch.get()) {
                return WriteOutcome::Fenced;
            }
            let entries = entries(self);
            let entries: Vec<_> = entries
                .iter()
                .map(|(key, val)| (key, val.as_ref()))
                .collect();
            let Err(err) = self.durable_cache.try_set_many(&entries).await else {
                return WriteOutcome::Written;
            };
            if start.elapsed() + backoff > budget {
                warn!(
                    "giving up on a pinned plan store write after {:?}: {err}",
                    start.elapsed()
                );
                return WriteOutcome::GaveUp;
            }
            self.metrics.write_retries.inc();
            warn!("pinned plan store write conflicted, retrying in {backoff:?}: {err}");
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
    }

    /// Writes `batch`, see [`Batch::add`].
    async fn write_batch(&mut self, batch: &Batch) -> WriteOutcome {
        self.write(|store| {
            let mut entries = BTreeMap::new();
            for (id, change) in &batch.pins {
                let keys = store.durable_cache.range_local(Key::pin_range(*id));
                for key in keys.map(|(key, _)| key) {
                    let Some(Key::Pin { lir_version, .. }) = Key::decode(key) else {
                        continue;
                    };
                    if change.clear || (change.record.is_some() && lir_version < store.lir_version)
                    {
                        entries.insert(key.clone(), None);
                    }
                }
            }
            for (id, change) in &batch.pins {
                if let Some(val) = &change.record {
                    let key = Key::Pin {
                        id: *id,
                        lir_version: store.lir_version,
                    };
                    entries.insert(key.encode(), Some(val.clone()));
                }
            }
            entries.into_iter().collect()
        })
        .await
    }
}

/// Decodes `undecoded` on blocking threads, [`DECODE_CHUNKS_PER_CORE`] chunks per
/// available core.
async fn decode_in_parallel(
    undecoded: BTreeMap<GlobalId, (u64, Bytes)>,
) -> BTreeMap<GlobalId, (u64, Result<PinRecord, String>)> {
    let cores = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
    let chunk_size = undecoded
        .len()
        .div_ceil(cores * DECODE_CHUNKS_PER_CORE)
        .max(1);
    let mut chunks = Vec::new();
    let mut undecoded = undecoded.into_iter().peekable();
    while undecoded.peek().is_some() {
        let chunk: Vec<_> = undecoded.by_ref().take(chunk_size).collect();
        chunks.push(spawn_blocking(
            || "pinned-plan-decode",
            move || {
                chunk
                    .into_iter()
                    .map(|(id, (lir_version, val))| (id, lir_version, PinRecord::decode(&val)))
                    .collect::<Vec<_>>()
            },
        ));
    }

    let mut decoded = BTreeMap::new();
    for chunk in futures::future::join_all(chunks).await {
        for (id, lir_version, record) in chunk {
            if let Err(e) = &record {
                warn!("pinned plan for {id} at LIR version {lir_version}: {e}");
            }
            decoded.insert(id, (lir_version, record));
        }
    }
    decoded
}

struct Operation {
    records: Vec<(GlobalId, PinRecord)>,
    remove: BTreeSet<GlobalId>,
    trigger: trigger::Trigger,
}

/// The operations queued since the last write, merged into one.
#[derive(Default)]
struct Batch {
    pins: BTreeMap<GlobalId, PinChange>,
    operations: usize,
    /// Fired, by dropping them, once the batch is written or dropped.
    _triggers: Vec<trigger::Trigger>,
}

/// The net effect of a batch's operations on one id.
#[derive(Default)]
struct PinChange {
    /// Remove the id's records at every version, as a removal does. Otherwise
    /// writing `record` removes only versions older than the store's.
    clear: bool,
    /// The encoded record to write at the store's version, if any.
    record: Option<Bytes>,
}

impl Batch {
    /// Merges `op` in, so that writing the batch has the effect of applying
    /// its operations in order. Within an update, removals apply before
    /// records.
    fn add(
        &mut self,
        Operation {
            records,
            remove,
            trigger,
        }: Operation,
    ) {
        self.operations += 1;
        for id in remove {
            self.pins.insert(
                id,
                PinChange {
                    clear: true,
                    record: None,
                },
            );
        }
        // "Newer" here means a higher LIR version, not a later write. A removal
        // invalidates the id's records at every LIR version. A record
        // supersedes only those at or below the store's version, because a
        // record at a higher version is a newer release's plan for the same
        // dataflow and stays valid for that release. So a record after a
        // removal must keep the removal's `clear`, or the merged batch would
        // leave the higher versions the removal deleted.
        for (id, record) in records {
            self.pins.entry(id).or_default().record = Some(record.encode());
        }
        self._triggers.push(trigger);
    }
}

/// When each queued operation was requested, oldest first, mirrored into the
/// `oldest_pending_write` gauge. The task applies operations in the order
/// they were sent, so the oldest pending operation is always at the front.
#[derive(Debug, Clone)]
struct PendingWrites {
    requested: Arc<Mutex<VecDeque<f64>>>,
    gauge: Gauge,
}

impl PendingWrites {
    fn push(&self) {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0.0, |d| d.as_secs_f64());
        let mut requested = self.requested.lock().expect("lock poisoned");
        requested.push_back(now);
        self.gauge.set(requested[0]);
    }

    fn pop(&self, n: usize) {
        let mut requested = self.requested.lock().expect("lock poisoned");
        let n = n.min(requested.len());
        requested.drain(..n);
        self.gauge.set(requested.front().copied().unwrap_or(0.0));
    }
}

/// A handle to the task that owns the pinned plan store.
#[derive(Debug, Clone)]
pub struct PinnedPlanStoreHandle {
    tx: mpsc::UnboundedSender<Operation>,
    pending: PendingWrites,
    read_only: bool,
}

impl PinnedPlanStoreHandle {
    /// Opens the store at this release's LIR version and spawns the task
    /// that writes to it. See [`PinnedPlanStoreConfig`] and [`OpenedPins`].
    ///
    /// Only a writable open fails, and the caller must then run without
    /// pinned plans (property 1 in the module docs).
    pub async fn spawn(config: PinnedPlanStoreConfig) -> Result<(Self, OpenedPins), CouldNotFence> {
        Self::spawn_at(config, LIR_VERSION).await
    }

    async fn spawn_at(
        config: PinnedPlanStoreConfig,
        lir_version: u64,
    ) -> Result<(Self, OpenedPins), CouldNotFence> {
        let read_only = matches!(config.access, Access::ReadOnly);
        let pending = PendingWrites {
            requested: Arc::new(Mutex::new(VecDeque::new())),
            gauge: config.metrics.oldest_pending_write.clone(),
        };
        let (mut store, opened) = PinnedPlanStore::open_at(config, lir_version).await?;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let task_pending = pending.clone();
        spawn(|| "pinned-plan-store", async move {
            while let Some(op) = rx.recv().await {
                let mut batch = Batch::default();
                batch.add(op);
                while let Ok(op) = rx.try_recv() {
                    batch.add(op);
                }
                let operations = u64::try_from(batch.operations).expect("fits");
                match store.write_batch(&batch).await {
                    WriteOutcome::Written => {}
                    WriteOutcome::Fenced => store.metrics.writes_fenced.inc_by(operations),
                    WriteOutcome::GaveUp => store.metrics.writes_dropped.inc_by(operations),
                }
                task_pending.pop(batch.operations);
            }
        });
        let handle = PinnedPlanStoreHandle {
            tx,
            pending,
            read_only,
        };
        Ok((handle, opened))
    }

    fn send(&self, op: Operation) {
        if self.read_only {
            soft_panic_or_log!("read-only process writing pinned plans");
            return;
        }
        self.pending.push();
        // If the send fails, we are shutting down.
        let _ = self.tx.send(op);
    }

    /// Removes every record under an id in `remove`, at every version, then
    /// writes `records` at this release's LIR version, removing each written
    /// id's records at older versions.
    ///
    /// The returned future resolves once the write is durable, dropped, or
    /// refused, which happens at once in a read-only process. A write is
    /// dropped when it conflicts for longer than
    /// [`PINNED_PLAN_WRITE_RETRY_MAX_DURATION`] or the process is fenced, and
    /// the next boot reports the dropped records as lost.
    pub fn update(
        &self,
        records: Vec<(GlobalId, PinRecord)>,
        remove: BTreeSet<GlobalId>,
    ) -> impl Future<Output = ()> + use<> {
        let (trigger, rx) = trigger::channel();
        self.send(Operation {
            records,
            remove,
            trigger,
        });
        rx
    }
}

/// Inspects and damages the store from outside it, for tests.
#[cfg(any(test, feature = "test"))]
pub mod testing {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use bytes::Bytes;
    use mz_compute_types::plan::LIR_VERSION;
    use mz_durable_cache::{DurableCache, DurableCacheCodec};
    use mz_persist_client::{Diagnostics, PersistClient};
    use mz_persist_types::ShardId;
    use mz_repr::GlobalId;
    use timely::progress::Antichain;

    use super::{Key, PinCodec, PinRecord};

    /// Every record in the shard, decoded, by id and LIR version.
    pub async fn records(
        persist: &PersistClient,
        shard_id: ShardId,
    ) -> BTreeMap<(GlobalId, u64), Result<PinRecord, String>> {
        let cache = DurableCache::<PinCodec>::new(persist, shard_id, "testing").await;
        cache
            .entries_local()
            .filter_map(|(key, val)| match Key::decode(key)? {
                Key::Pin { id, lir_version } => Some(((id, lir_version), PinRecord::decode(val))),
                Key::Fence => None,
            })
            .collect()
    }

    /// Replaces `id`'s record at this release's LIR version with bytes no
    /// release can decode.
    pub async fn corrupt(persist: &PersistClient, shard_id: ShardId, id: GlobalId) {
        let mut cache = DurableCache::<PinCodec>::new(persist, shard_id, "testing").await;
        let key = Key::Pin {
            id,
            lir_version: LIR_VERSION,
        }
        .encode();
        cache
            .set(&key, Some(&Bytes::from_static(b"not a pinned plan")))
            .await;
    }

    /// Removes `id`'s record at this release's LIR version, as a write lost
    /// after its item's catalog commit would leave it.
    pub async fn remove(persist: &PersistClient, shard_id: ShardId, id: GlobalId) {
        let mut cache = DurableCache::<PinCodec>::new(persist, shard_id, "testing").await;
        let key = Key::Pin {
            id,
            lir_version: LIR_VERSION,
        }
        .encode();
        cache.set(&key, None).await;
    }

    /// The shard's upper, which advances with every write.
    pub async fn upper(persist: &PersistClient, shard_id: ShardId) -> Antichain<u64> {
        let (key_schema, val_schema) = PinCodec::schemas();
        let mut write = persist
            .open_writer::<Bytes, Bytes, u64, i64>(
                shard_id,
                Arc::new(key_schema),
                Arc::new(val_schema),
                Diagnostics::for_tests(),
            )
            .await
            .expect("shard codecs should not change");
        write.fetch_recent_upper().await.clone()
    }
}

#[cfg(test)]
#[path = "pinned_plans_model_tests.rs"]
mod model_tests;

#[cfg(test)]
#[path = "pinned_plans_turmoil_tests.rs"]
mod turmoil_tests;

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use timely::progress::Antichain;

    use bytes::Bytes;
    use mz_dyncfg::ConfigUpdates;
    use mz_persist_client::PersistClient;
    use mz_persist_types::ShardId;
    use mz_repr::GlobalId;

    use super::*;

    fn epoch(n: i64) -> Access {
        Access::Writable {
            epoch: Epoch::new(n).expect("nonzero"),
        }
    }

    /// A distinct pin per `n`. The store never instantiates what it holds,
    /// so the pin need not describe a dataflow `PinnedDataflow::pin` accepts.
    fn pin(n: u64) -> PinRecord {
        PinRecord::Pinned(PinnedDataflow {
            source_imports: BTreeMap::new(),
            index_imports: BTreeMap::new(),
            objects_to_build: Vec::new(),
            index_exports: BTreeMap::from([(GlobalId::User(n), GlobalId::User(n))]),
            sink_exports: BTreeMap::new(),
            inlined_builtins: BTreeSet::new(),
        })
    }

    fn dyncfgs(retry_max_duration: Duration) -> ConfigSet {
        let dyncfgs = ConfigSet::default().add(&PINNED_PLAN_WRITE_RETRY_MAX_DURATION);
        let mut updates = ConfigUpdates::default();
        updates.add(&PINNED_PLAN_WRITE_RETRY_MAX_DURATION, retry_max_duration);
        updates.apply(&dyncfgs);
        dyncfgs
    }

    fn config(
        persist: &PersistClient,
        shard_id: ShardId,
        item_ids: impl IntoIterator<Item = u64>,
        access: Access,
    ) -> PinnedPlanStoreConfig {
        PinnedPlanStoreConfig {
            persist: persist.clone(),
            shard_id,
            item_ids: item_ids.into_iter().map(GlobalId::User).collect(),
            access,
            watermark: None,
            dyncfgs: dyncfgs(Duration::from_secs(30)),
            metrics: PinnedPlanStoreMetrics::register(&MetricsRegistry::new()),
        }
    }

    fn with_watermark(mut config: PinnedPlanStoreConfig, id: u64) -> PinnedPlanStoreConfig {
        config.watermark = Some(GlobalId::User(id));
        config
    }

    /// Writes raw entries, as an older or newer release or a corruption would.
    async fn write_raw(persist: &PersistClient, shard_id: ShardId, entries: &[(&str, &[u8])]) {
        let mut cache = DurableCache::<PinCodec>::new(persist, shard_id, "test").await;
        let entries: Vec<_> = entries
            .iter()
            .map(|(key, val)| (Bytes::from(key.to_string()), Bytes::from(val.to_vec())))
            .collect();
        let entries: Vec<_> = entries.iter().map(|(key, val)| (key, Some(val))).collect();
        cache.set_many(&entries).await;
    }

    async fn raw_keys(persist: &PersistClient, shard_id: ShardId) -> BTreeSet<Bytes> {
        let raw = DurableCache::<PinCodec>::new(persist, shard_id, "test").await;
        raw.entries_local().map(|(key, _)| key.clone()).collect()
    }

    /// The readable records, without taking them.
    fn records(opened: &OpenedPins) -> BTreeMap<GlobalId, (u64, PinRecord)> {
        opened
            .newest
            .iter()
            .filter_map(|(id, (version, record))| {
                Some((*id, (*version, record.as_ref().ok()?.clone())))
            })
            .collect()
    }

    fn versions(opened: &OpenedPins) -> BTreeMap<GlobalId, u64> {
        records(opened)
            .into_iter()
            .map(|(id, (version, _))| (id, version))
            .collect()
    }

    fn take(opened: &mut OpenedPins, ids: impl IntoIterator<Item = u64>) -> BTreeMap<u64, Lookup> {
        ids.into_iter()
            .map(|id| (id, opened.take(GlobalId::User(id))))
            .collect()
    }

    fn recorded(record: PinRecord) -> Lookup {
        Lookup::Recorded {
            lir_version: LIR_VERSION,
            record,
        }
    }

    #[mz_ore::test]
    fn stored_keys_keep_their_format() {
        // NOTE: Keys are persisted. If this fails, this release can no longer
        // read pins written by earlier releases, and its writable opens remove
        // them as unparsable.
        let keys = [
            (Key::Fence, "fence"),
            (
                Key::Pin {
                    id: GlobalId::User(42),
                    lir_version: 7,
                },
                "pin/u42/7",
            ),
            (
                Key::Pin {
                    id: GlobalId::System(3),
                    lir_version: 1,
                },
                "pin/s3/1",
            ),
        ];
        for (key, encoded) in keys {
            assert_eq!(key.encode(), encoded.as_bytes());
            assert_eq!(Key::decode(encoded.as_bytes()), Some(key));
        }
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn records_round_trip() {
        let persist = PersistClient::new_for_tests().await;
        let shard_id = ShardId::new();
        let unpinnable = PinRecord::Unpinnable("reads a builtin".to_string());

        let (handle, opened) =
            PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [], epoch(1)))
                .await
                .expect("open fences");
        assert!(records(&opened).is_empty());
        handle
            .update(
                vec![
                    (GlobalId::User(1), pin(1)),
                    (GlobalId::User(2), unpinnable.clone()),
                ],
                BTreeSet::new(),
            )
            .await;

        let config = with_watermark(config(&persist, shard_id, [1, 2], epoch(1)), 1);
        let (_, mut opened) = PinnedPlanStoreHandle::spawn(config)
            .await
            .expect("open fences");
        assert_eq!(
            take(&mut opened, [1, 2]),
            BTreeMap::from([(1, recorded(pin(1))), (2, recorded(unpinnable))])
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn lost_writes_are_ids_at_or_above_the_watermark_without_records() {
        let persist = PersistClient::new_for_tests().await;
        let shard_id = ShardId::new();

        let (handle, _) = PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [], epoch(1)))
            .await
            .expect("open fences");
        handle
            .update(vec![(GlobalId::User(6), pin(6))], BTreeSet::new())
            .await;

        let config = with_watermark(config(&persist, shard_id, [4, 5, 6], epoch(1)), 5);
        let (_, mut opened) = PinnedPlanStoreHandle::spawn(config)
            .await
            .expect("open fences");
        assert_eq!(
            take(&mut opened, [4, 5, 6]),
            BTreeMap::from([
                (4, Lookup::Unrecorded),
                (5, Lookup::Lost),
                (6, recorded(pin(6))),
            ]),
            "u4 predates the watermark and u6 has a record"
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn a_record_from_a_newer_release_is_not_lost() {
        let persist = PersistClient::new_for_tests().await;
        let shard_id = ShardId::new();
        let newer = pin(1).encode();
        write_raw(&persist, shard_id, &[("pin/u1/2", &newer[..])]).await;

        let config = with_watermark(config(&persist, shard_id, [1], epoch(1)), 1);
        let (_, mut opened) = PinnedPlanStoreHandle::spawn_at(config, 1)
            .await
            .expect("open fences");
        assert_eq!(
            opened.take(GlobalId::User(1)),
            Lookup::NewerOnly,
            "u1's only record is at a version after the store's"
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn nothing_is_lost_without_a_watermark() {
        let persist = PersistClient::new_for_tests().await;
        let shard_id = ShardId::new();
        let (_, mut opened) =
            PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [1, 2], epoch(1)))
                .await
                .expect("open fences");
        assert_eq!(
            take(&mut opened, [1, 2]),
            BTreeMap::from([(1, Lookup::Unrecorded), (2, Lookup::Unrecorded)])
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    #[should_panic(expected = "taken twice")]
    async fn taking_an_id_twice_is_a_bug() {
        let persist = PersistClient::new_for_tests().await;
        let (_, mut opened) =
            PinnedPlanStoreHandle::spawn(config(&persist, ShardId::new(), [1], epoch(1)))
                .await
                .expect("open fences");
        opened.take(GlobalId::User(1));
        opened.take(GlobalId::User(1));
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn update_removes_every_version_of_removed_ids() {
        let persist = PersistClient::new_for_tests().await;
        let shard_id = ShardId::new();
        let (handle, _) =
            PinnedPlanStoreHandle::spawn_at(config(&persist, shard_id, [], epoch(1)), 1)
                .await
                .expect("open fences");
        handle
            .update(
                vec![(GlobalId::User(1), pin(1)), (GlobalId::User(2), pin(2))],
                BTreeSet::new(),
            )
            .await;
        let (handle, _) =
            PinnedPlanStoreHandle::spawn_at(config(&persist, shard_id, [1, 2], epoch(1)), 2)
                .await
                .expect("open fences");
        handle
            .update(
                vec![(GlobalId::User(2), pin(2))],
                BTreeSet::from([GlobalId::User(1)]),
            )
            .await;

        assert_eq!(
            raw_keys(&persist, shard_id).await,
            BTreeSet::from([Bytes::from("fence"), Bytes::from("pin/u2/2")]),
            "u1 is removed at every version and u2's version 1 is rewritten"
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn open_returns_the_newest_version_not_after_its_own() {
        let persist = PersistClient::new_for_tests().await;
        let shard_id = ShardId::new();
        // Written raw: writing through the store at a version removes the
        // id's records at older versions.
        let entries: Vec<_> = [(1, 1), (2, 1), (3, 1), (2, 2), (3, 2), (3, 3)]
            .into_iter()
            .map(|(id, version)| (format!("pin/u{id}/{version}"), pin(id).encode()))
            .collect();
        let entries: Vec<_> = entries
            .iter()
            .map(|(key, val)| (key.as_str(), &val[..]))
            .collect();
        write_raw(&persist, shard_id, &entries).await;

        let (_, opened) =
            PinnedPlanStoreHandle::spawn_at(config(&persist, shard_id, [1, 2, 3], epoch(1)), 2)
                .await
                .expect("open fences");
        assert_eq!(
            versions(&opened),
            BTreeMap::from([
                (GlobalId::User(1), 1),
                (GlobalId::User(2), 2),
                (GlobalId::User(3), 2),
            ]),
            "u3's version 3 record is from a newer release"
        );
        assert_eq!(
            raw_keys(&persist, shard_id).await,
            BTreeSet::from([
                Bytes::from("fence"),
                Bytes::from("pin/u1/1"),
                Bytes::from("pin/u2/2"),
                Bytes::from("pin/u3/2"),
                Bytes::from("pin/u3/3"),
            ]),
            "superseded records are removed and newer ones are kept"
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn only_a_writable_open_removes_dropped_items() {
        let persist = PersistClient::new_for_tests().await;
        let shard_id = ShardId::new();
        let (handle, _) = PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [], epoch(1)))
            .await
            .expect("open fences");
        handle
            .update(
                vec![(GlobalId::User(1), pin(1)), (GlobalId::User(2), pin(2))],
                BTreeSet::new(),
            )
            .await;

        let (_, opened) =
            PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [2], Access::ReadOnly))
                .await
                .expect("open fences");
        assert_eq!(
            versions(&opened),
            BTreeMap::from([(GlobalId::User(2), LIR_VERSION)])
        );
        let (_, opened) =
            PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [1, 2], Access::ReadOnly))
                .await
                .expect("open fences");
        assert_eq!(
            versions(&opened).len(),
            2,
            "the read-only open left u1's record in place"
        );

        PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [2], epoch(1)))
            .await
            .expect("open fences");
        let (_, opened) =
            PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [1, 2], Access::ReadOnly))
                .await
                .expect("open fences");
        assert_eq!(
            versions(&opened),
            BTreeMap::from([(GlobalId::User(2), LIR_VERSION)])
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn a_read_only_open_does_not_write() {
        let persist = PersistClient::new_for_tests().await;
        let shard_id = ShardId::new();
        PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [], Access::ReadOnly))
            .await
            .expect("open fences");
        assert_eq!(
            testing::upper(&persist, shard_id).await,
            Antichain::from_elem(1),
            "opening a new shard makes its first timestamp readable, and nothing more"
        );

        let (writer, _) = PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [], epoch(1)))
            .await
            .expect("open fences");
        writer
            .update(
                vec![(GlobalId::User(1), pin(1)), (GlobalId::User(2), pin(2))],
                BTreeSet::new(),
            )
            .await;

        // u2 is dropped, so a writable open would remove its record, and the
        // newer epoch would fence.
        let before = testing::upper(&persist, shard_id).await;
        PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [1], Access::ReadOnly))
            .await
            .expect("open fences");
        assert_eq!(testing::upper(&persist, shard_id).await, before);
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn a_fenced_writer_drops_its_writes() {
        let persist = PersistClient::new_for_tests().await;
        let shard_id = ShardId::new();
        let old_config = config(&persist, shard_id, [], epoch(1));
        let old_metrics = old_config.metrics.clone();
        let (old, _) = PinnedPlanStoreHandle::spawn(old_config)
            .await
            .expect("open fences");
        old.update(vec![(GlobalId::User(1), pin(1))], BTreeSet::new())
            .await;

        let (new, opened) =
            PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [1, 2], epoch(2)))
                .await
                .expect("open fences");
        assert_eq!(
            versions(&opened),
            BTreeMap::from([(GlobalId::User(1), LIR_VERSION)]),
            "a write before the fence is seen by the open"
        );
        new.update(vec![(GlobalId::User(2), pin(2))], BTreeSet::new())
            .await;
        old.update(
            vec![(GlobalId::User(2), PinRecord::Unpinnable("stale".into()))],
            BTreeSet::new(),
        )
        .await;
        assert_eq!(old_metrics.writes_fenced.get(), 1);

        let (_, opened) =
            PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [1, 2], Access::ReadOnly))
                .await
                .expect("open fences");
        assert_eq!(records(&opened)[&GlobalId::User(2)], (LIR_VERSION, pin(2)));

        // An open with an older epoch neither fences nor removes anything.
        let stale_config = config(&persist, shard_id, [2], epoch(1));
        let stale_metrics = stale_config.metrics.clone();
        let (stale, _) = PinnedPlanStoreHandle::spawn(stale_config)
            .await
            .expect("open fences");
        assert!(
            raw_keys(&persist, shard_id)
                .await
                .contains("pin/u1/1".as_bytes())
        );
        stale
            .update(vec![(GlobalId::User(3), pin(3))], BTreeSet::new())
            .await;
        assert_eq!(stale_metrics.writes_fenced.get(), 1);
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn a_write_that_keeps_conflicting_is_dropped() {
        let persist = PersistClient::new_for_tests().await;
        let shard_id = ShardId::new();
        let mut writer_config = config(&persist, shard_id, [1], epoch(1));
        // No time to retry, so the first conflict drops the write.
        writer_config.dyncfgs = dyncfgs(Duration::ZERO);
        let metrics = writer_config.metrics.clone();
        let (handle, _) = PinnedPlanStoreHandle::spawn(writer_config)
            .await
            .expect("open fences");
        // Another writer advances the shard past what the store last saw.
        write_raw(&persist, shard_id, &[("not a key", b"")]).await;

        handle
            .update(vec![(GlobalId::User(1), pin(1))], BTreeSet::new())
            .await;
        assert_eq!(metrics.write_retries.get(), 0);
        assert_eq!(metrics.writes_dropped.get(), 1);
        assert_eq!(metrics.oldest_pending_write.get(), 0.0);
        assert!(
            !raw_keys(&persist, shard_id)
                .await
                .contains("pin/u1/1".as_bytes())
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn queued_operations_are_merged_in_order() {
        let persist = PersistClient::new_for_tests().await;
        let shard_id = ShardId::new();
        let writer_config = config(&persist, shard_id, [], epoch(1));
        let metrics = writer_config.metrics.clone();
        let (handle, _) = PinnedPlanStoreHandle::spawn(writer_config)
            .await
            .expect("open fences");

        let writes = [
            handle.update(
                vec![(GlobalId::User(1), pin(1)), (GlobalId::User(2), pin(2))],
                BTreeSet::new(),
            ),
            handle.update(Vec::new(), BTreeSet::from([GlobalId::User(1)])),
            handle.update(
                vec![(GlobalId::User(2), PinRecord::Unpinnable("later".into()))],
                BTreeSet::new(),
            ),
        ];
        futures::future::join_all(writes).await;
        assert_eq!(metrics.oldest_pending_write.get(), 0.0);

        let (_, opened) =
            PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [1, 2], Access::ReadOnly))
                .await
                .expect("open fences");
        assert_eq!(
            records(&opened),
            BTreeMap::from([(
                GlobalId::User(2),
                (LIR_VERSION, PinRecord::Unpinnable("later".into()))
            )])
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn a_record_after_a_removal_still_clears_newer_versions() {
        let persist = PersistClient::new_for_tests().await;
        let shard_id = ShardId::new();
        let newer = pin(1).encode();
        write_raw(&persist, shard_id, &[("pin/u1/3", &newer[..])]).await;

        let (handle, _) =
            PinnedPlanStoreHandle::spawn_at(config(&persist, shard_id, [1], epoch(1)), 2)
                .await
                .expect("open fences");
        // Sent without awaiting, so the task merges both into one batch.
        let writes = [
            handle.update(Vec::new(), BTreeSet::from([GlobalId::User(1)])),
            handle.update(vec![(GlobalId::User(1), pin(1))], BTreeSet::new()),
        ];
        futures::future::join_all(writes).await;
        assert_eq!(
            raw_keys(&persist, shard_id).await,
            BTreeSet::from([Bytes::from("fence"), Bytes::from("pin/u1/2")]),
            "the removal deletes u1's version 3 record, which the record alone would keep"
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn a_write_touches_only_its_own_ids_records() {
        let persist = PersistClient::new_for_tests().await;
        let shard_id = ShardId::new();
        let (u1, u10) = (pin(1).encode(), pin(10).encode());
        write_raw(
            &persist,
            shard_id,
            &[("pin/u1/1", &u1[..]), ("pin/u10/1", &u10[..])],
        )
        .await;

        let (handle, _) =
            PinnedPlanStoreHandle::spawn_at(config(&persist, shard_id, [1, 10], epoch(1)), 2)
                .await
                .expect("open fences");
        handle
            .update(vec![(GlobalId::User(1), pin(1))], BTreeSet::new())
            .await;
        assert_eq!(
            raw_keys(&persist, shard_id).await,
            BTreeSet::from([
                Bytes::from("fence"),
                Bytes::from("pin/u1/2"),
                Bytes::from("pin/u10/1"),
            ]),
            "rewriting u1 removes its older version and leaves u10's"
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn malformed_entries_are_reported_or_removed() {
        let persist = PersistClient::new_for_tests().await;
        let shard_id = ShardId::new();
        let version = LIR_VERSION.to_string();
        write_raw(
            &persist,
            shard_id,
            &[
                ("not a key", b"P{}"),
                (&format!("pin/u1/{version}"), b"Pnot json"),
                (&format!("pin/u2/{version}"), b"Xwhat"),
                (&format!("pin/u3/{version}"), b""),
            ],
        )
        .await;

        let (_, mut opened) =
            PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [1, 2, 3], epoch(1)))
                .await
                .expect("open fences");
        for (id, lookup) in take(&mut opened, [1, 2, 3]) {
            assert!(matches!(lookup, Lookup::Unreadable(_)), "u{id}: {lookup:?}");
        }
        assert!(
            !raw_keys(&persist, shard_id)
                .await
                .contains("not a key".as_bytes()),
            "the unparsable key is removed"
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn decodes_many_records() {
        let persist = PersistClient::new_for_tests().await;
        let shard_id = ShardId::new();
        let ids = 1..=200;
        let (handle, _) = PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [], epoch(1)))
            .await
            .expect("open fences");
        handle
            .update(
                ids.clone()
                    .map(|id| (GlobalId::User(id), pin(id)))
                    .collect(),
                BTreeSet::new(),
            )
            .await;

        let (_, opened) =
            PinnedPlanStoreHandle::spawn(config(&persist, shard_id, ids.clone(), Access::ReadOnly))
                .await
                .expect("open fences");
        let expected: BTreeMap<_, _> = ids
            .map(|id| (GlobalId::User(id), (LIR_VERSION, pin(id))))
            .collect();
        assert_eq!(records(&opened), expected);
    }
}
