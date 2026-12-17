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
//! LIR version is in the key because during a 0dt upgrade two live processes
//! may run different versions.
//!
//! Records are written after the catalog transaction that creates their item
//! commits, so a crash in between leaves the item without a record. The
//! watermark, the first user `GlobalId` allocated while pinning was enabled,
//! lets [`OpenedPins::lost`] tell such a lost write from an item created before
//! pinning. That is why an item that cannot be pinned still gets a record,
//! [`PinRecord::Unpinnable`].
//!
//! The stored form must stay readable across releases. Keys are UTF-8:
//! `watermark`, whose value is a `GlobalId` in its string form, and
//! `pin/<GlobalId>/<LIR version>`, whose value is a tag byte followed by the
//! payload: `P` and the pin's JSON, or `U` and the UTF-8 reason it could not be
//! pinned.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::num::NonZeroUsize;

use bytes::Bytes;
use mz_compute_types::plan::LIR_VERSION;
use mz_compute_types::plan::pinned::{self, PinnedDataflow};
use mz_durable_cache::{DurableCache, DurableCacheCodec};
use mz_ore::channel::trigger;
use mz_ore::soft_panic_or_log;
use mz_ore::task::{spawn, spawn_blocking};
use mz_persist_client::PersistClient;
use mz_persist_types::codec_impls::VecU8Schema;
use mz_persist_types::{Codec, ShardId};
use mz_repr::GlobalId;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

const WATERMARK_KEY: &str = "watermark";
const PINNED_TAG: u8 = b'P';
const UNPINNABLE_TAG: u8 = b'U';

// Chunks hold equal numbers of records, but plan sizes are skewed. With one
// chunk per core, a chunk that draws several large plans delays the whole
// decode, and more, smaller chunks even that out.
const DECODE_CHUNKS_PER_CORE: usize = 4;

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
    Watermark,
    Pin { id: GlobalId, lir_version: u64 },
}

impl Key {
    fn encode(&self) -> Bytes {
        match self {
            Key::Watermark => Bytes::from_static(WATERMARK_KEY.as_bytes()),
            Key::Pin { id, lir_version } => Bytes::from(format!("pin/{id}/{lir_version}")),
        }
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let key = std::str::from_utf8(bytes).ok()?;
        if key == WATERMARK_KEY {
            return Some(Key::Watermark);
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

/// Configuration for [`PinnedPlanStoreHandle::spawn`].
#[derive(Debug, Clone)]
pub struct PinnedPlanStoreConfig {
    pub persist: PersistClient,
    pub shard_id: ShardId,
    /// The ids that may have records: each index's `GlobalId` and each
    /// materialized view's write `GlobalId`.
    pub pinnable_ids: BTreeSet<GlobalId>,
    /// A read-only process neither removes stale records at open nor writes.
    pub read_only: bool,
}

/// The store's contents at open, restricted to `pinnable_ids`.
#[derive(Debug, Default)]
pub struct OpenedPins {
    /// For each id with a readable record, the record at the newest LIR version
    /// not after this release's, and that version.
    pub records: BTreeMap<GlobalId, (u64, PinRecord)>,
    /// Ids whose newest record could not be decoded, and why.
    pub unreadable: BTreeMap<GlobalId, String>,
    /// User ids at or above the watermark with no record. Their item committed
    /// but the record was never written.
    pub lost: BTreeSet<GlobalId>,
    /// The first user `GlobalId` allocated while pinning was enabled, if it
    /// ever was.
    pub watermark: Option<GlobalId>,
}

/// Counts of what [`PinnedPlanStore::open_at`] drops, for its log line. A
/// read-only open only leaves these out of its result.
#[derive(Debug, Default)]
struct Dropped {
    unparsable: usize,
    dropped_item: usize,
    superseded: usize,
}

struct PinnedPlanStore {
    lir_version: u64,
    durable_cache: DurableCache<PinCodec>,
}

impl PinnedPlanStore {
    /// Opens the store at `lir_version`, the running release's LIR version
    /// outside of tests.
    ///
    /// Records under an id not in `pinnable_ids` are dropped, as are records
    /// superseded by one at a newer version not after `lir_version`. Records
    /// at versions after `lir_version` were written by a newer release and
    /// are kept but not returned. A writable open durably removes what it
    /// drops; the next writable open removes what a read-only open dropped.
    async fn open_at(
        PinnedPlanStoreConfig {
            persist,
            shard_id,
            pinnable_ids,
            read_only,
        }: PinnedPlanStoreConfig,
        lir_version: u64,
    ) -> (Self, OpenedPins) {
        let durable_cache = DurableCache::new(&persist, shard_id, "pinned plans").await;
        let mut store = PinnedPlanStore {
            lir_version,
            durable_cache,
        };

        const RETRIES: usize = 100;
        for _ in 0..RETRIES {
            match store.try_open(&pinnable_ids, read_only).await {
                Ok(opened) => return (store, opened),
                Err(err) => debug!("failed to open pinned plan store: {err} ... retrying"),
            }
        }
        panic!("unable to open pinned plan store after {RETRIES} retries");
    }

    async fn try_open(
        &mut self,
        pinnable_ids: &BTreeSet<GlobalId>,
        read_only: bool,
    ) -> Result<OpenedPins, mz_durable_cache::Error> {
        let mut to_remove = Vec::new();
        let mut dropped = Dropped::default();
        let mut watermark = None;
        // The newest record not after `self.lir_version` for each id.
        let mut newest: BTreeMap<GlobalId, (u64, &Bytes, &Bytes)> = BTreeMap::new();

        for (key, val) in self.durable_cache.entries_local() {
            match Key::decode(key) {
                None => {
                    warn!(?key, "unparsable pinned plan key");
                    dropped.unparsable += 1;
                    to_remove.push(key.clone());
                }
                Some(Key::Watermark) => {
                    match std::str::from_utf8(val).ok().and_then(|s| s.parse().ok()) {
                        Some(id) => watermark = Some(id),
                        None => {
                            warn!(?val, "unparsable pinned plan watermark");
                            dropped.unparsable += 1;
                            to_remove.push(key.clone());
                        }
                    }
                }
                Some(Key::Pin { lir_version, .. }) if lir_version > self.lir_version => {}
                Some(Key::Pin { id, .. }) if !pinnable_ids.contains(&id) => {
                    dropped.dropped_item += 1;
                    to_remove.push(key.clone());
                }
                Some(Key::Pin { id, lir_version }) => {
                    let superseded = match newest.get(&id) {
                        Some((newest_version, _, _)) if *newest_version > lir_version => {
                            key.clone()
                        }
                        Some((_, newest_key, _)) => {
                            let superseded = (*newest_key).clone();
                            newest.insert(id, (lir_version, key, val));
                            superseded
                        }
                        None => {
                            newest.insert(id, (lir_version, key, val));
                            continue;
                        }
                    };
                    dropped.superseded += 1;
                    to_remove.push(superseded);
                }
            }
        }

        let lost = match watermark {
            Some(watermark @ GlobalId::User(_)) => pinnable_ids
                .iter()
                .filter(|id| id.is_user() && **id >= watermark && !newest.contains_key(id))
                .copied()
                .collect(),
            Some(watermark) => {
                soft_panic_or_log!("pinned plan watermark {watermark} is not a user id");
                BTreeSet::new()
            }
            None => BTreeSet::new(),
        };

        let undecoded: Vec<_> = newest
            .into_iter()
            .map(|(id, (lir_version, _, val))| (id, lir_version, val.clone()))
            .collect();
        let (records, unreadable) = decode_in_parallel(undecoded).await;

        if !read_only && !to_remove.is_empty() {
            let entries: Vec<_> = to_remove.iter().map(|key| (key, None)).collect();
            self.durable_cache.try_set_many(&entries).await?;
        }
        let Dropped {
            unparsable,
            dropped_item,
            superseded,
        } = dropped;
        info!(
            lir_version = self.lir_version,
            read_only,
            records = records.len(),
            unreadable = unreadable.len(),
            lost = lost.len(),
            ?watermark,
            dropped_unparsable = unparsable,
            dropped_item,
            dropped_superseded = superseded,
            "opened the pinned plan store"
        );

        if !read_only {
            self.durable_cache.upgrade_version().await;
        }

        Ok(OpenedPins {
            records,
            unreadable,
            lost,
            watermark,
        })
    }

    /// Durably writes `records` at this store's LIR version and removes every
    /// record under an id in `remove`. Writing a record removes the id's
    /// records at older versions.
    async fn update(&mut self, records: Vec<(GlobalId, PinRecord)>, remove: BTreeSet<GlobalId>) {
        let written: BTreeSet<_> = records.iter().map(|(id, _)| *id).collect();
        let mut entries: BTreeMap<Bytes, Option<Bytes>> = BTreeMap::new();
        for key in self.durable_cache.entries_local().map(|(key, _)| key) {
            if let Some(Key::Pin { id, lir_version }) = Key::decode(key) {
                let rewritten = lir_version < self.lir_version && written.contains(&id);
                if remove.contains(&id) || rewritten {
                    entries.insert(key.clone(), None);
                }
            }
        }
        for (id, record) in records {
            let key = Key::Pin {
                id,
                lir_version: self.lir_version,
            };
            entries.insert(key.encode(), Some(record.encode()));
        }
        let entries: Vec<_> = entries
            .iter()
            .map(|(key, val)| (key, val.as_ref()))
            .collect();
        self.durable_cache.set_many(&entries).await
    }

    async fn set_watermark(&mut self, watermark: GlobalId) {
        let val = Bytes::from(watermark.to_string());
        self.durable_cache
            .set(&Key::Watermark.encode(), Some(&val))
            .await
    }
}

/// Decodes `undecoded` on blocking threads, [`DECODE_CHUNKS_PER_CORE`] chunks per
/// available core.
async fn decode_in_parallel(
    undecoded: Vec<(GlobalId, u64, Bytes)>,
) -> (
    BTreeMap<GlobalId, (u64, PinRecord)>,
    BTreeMap<GlobalId, String>,
) {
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
                    .map(|(id, lir_version, val)| (id, lir_version, PinRecord::decode(&val)))
                    .collect::<Vec<_>>()
            },
        ));
    }

    let mut records = BTreeMap::new();
    let mut unreadable = BTreeMap::new();
    for chunk in futures::future::join_all(chunks).await {
        for (id, lir_version, decoded) in chunk {
            match decoded {
                Ok(record) => {
                    records.insert(id, (lir_version, record));
                }
                Err(e) => {
                    warn!("pinned plan for {id} at LIR version {lir_version}: {e}");
                    unreadable.insert(id, e);
                }
            }
        }
    }
    (records, unreadable)
}

enum Operation {
    Update {
        records: Vec<(GlobalId, PinRecord)>,
        remove: BTreeSet<GlobalId>,
        _trigger: trigger::Trigger,
    },
    SetWatermark {
        watermark: GlobalId,
        _trigger: trigger::Trigger,
    },
}

/// A handle to the task that owns the pinned plan store.
#[derive(Debug, Clone)]
pub struct PinnedPlanStoreHandle {
    tx: mpsc::UnboundedSender<Operation>,
    read_only: bool,
}

impl PinnedPlanStoreHandle {
    /// Opens the store at this release's LIR version and spawns the task
    /// that writes to it. See [`PinnedPlanStoreConfig`] and [`OpenedPins`].
    pub async fn spawn(config: PinnedPlanStoreConfig) -> (Self, OpenedPins) {
        Self::spawn_at(config, LIR_VERSION).await
    }

    async fn spawn_at(config: PinnedPlanStoreConfig, lir_version: u64) -> (Self, OpenedPins) {
        let read_only = config.read_only;
        let (mut store, opened) = PinnedPlanStore::open_at(config, lir_version).await;
        let (tx, mut rx) = mpsc::unbounded_channel();
        spawn(|| "pinned-plan-store", async move {
            while let Some(op) = rx.recv().await {
                match op {
                    Operation::Update {
                        records,
                        remove,
                        _trigger,
                    } => store.update(records, remove).await,
                    Operation::SetWatermark {
                        watermark,
                        _trigger,
                    } => store.set_watermark(watermark).await,
                }
            }
        });
        (PinnedPlanStoreHandle { tx, read_only }, opened)
    }

    /// Durably writes `records` and removes every record under an id in
    /// `remove`. The returned future resolves once the write is durable, or
    /// at once in a read-only process, which never writes.
    pub fn update(
        &self,
        records: Vec<(GlobalId, PinRecord)>,
        remove: BTreeSet<GlobalId>,
    ) -> impl Future<Output = ()> + use<> {
        let (trigger, rx) = trigger::channel();
        if self.read_only {
            soft_panic_or_log!("read-only process writing pinned plans");
        } else {
            // If the send fails, we are shutting down.
            let _ = self.tx.send(Operation::Update {
                records,
                remove,
                _trigger: trigger,
            });
        }
        rx
    }

    /// Durably sets the watermark. See [`OpenedPins::watermark`].
    pub fn set_watermark(&self, watermark: GlobalId) -> impl Future<Output = ()> + use<> {
        let (trigger, rx) = trigger::channel();
        if self.read_only {
            soft_panic_or_log!("read-only process writing the pinned plan watermark");
        } else {
            let _ = self.tx.send(Operation::SetWatermark {
                watermark,
                _trigger: trigger,
            });
        }
        rx
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use bytes::Bytes;
    use mz_durable_cache::DurableCache;
    use mz_persist_client::PersistClient;
    use mz_persist_types::ShardId;
    use mz_repr::GlobalId;

    use super::*;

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

    fn config(
        persist: &PersistClient,
        shard_id: ShardId,
        pinnable_ids: impl IntoIterator<Item = u64>,
        read_only: bool,
    ) -> PinnedPlanStoreConfig {
        PinnedPlanStoreConfig {
            persist: persist.clone(),
            shard_id,
            pinnable_ids: pinnable_ids.into_iter().map(GlobalId::User).collect(),
            read_only,
        }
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

    fn keys(opened: &OpenedPins) -> BTreeMap<GlobalId, u64> {
        opened
            .records
            .iter()
            .map(|(id, (version, _))| (*id, *version))
            .collect()
    }

    #[mz_ore::test]
    fn stored_keys_keep_their_format() {
        // NOTE: Keys are persisted. If this fails, this release can no longer
        // read pins written by earlier releases, and its writable opens remove
        // them as unparsable.
        let keys = [
            (Key::Fence, "fence"),
            (Key::Watermark, "watermark"),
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
            PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [], false)).await;
        assert!(opened.records.is_empty());
        assert_eq!(opened.watermark, None);
        handle.set_watermark(GlobalId::User(1)).await;
        handle
            .update(
                vec![
                    (GlobalId::User(1), pin(1)),
                    (GlobalId::User(2), unpinnable.clone()),
                ],
                BTreeSet::new(),
            )
            .await;

        let (_, opened) =
            PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [1, 2], false)).await;
        assert_eq!(opened.watermark, Some(GlobalId::User(1)));
        assert_eq!(
            opened.records,
            BTreeMap::from([
                (GlobalId::User(1), (LIR_VERSION, pin(1))),
                (GlobalId::User(2), (LIR_VERSION, unpinnable)),
            ])
        );
        assert!(opened.unreadable.is_empty());
        assert!(opened.lost.is_empty());
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn lost_writes_are_ids_at_or_above_the_watermark_without_records() {
        let persist = PersistClient::new_for_tests().await;
        let shard_id = ShardId::new();

        let (handle, _) = PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [], false)).await;
        handle.set_watermark(GlobalId::User(5)).await;
        handle
            .update(vec![(GlobalId::User(6), pin(6))], BTreeSet::new())
            .await;

        let (_, opened) =
            PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [4, 5, 6], false)).await;
        assert_eq!(
            opened.lost,
            BTreeSet::from([GlobalId::User(5)]),
            "u4 predates the watermark and u6 has a record"
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn nothing_is_lost_without_a_watermark() {
        let persist = PersistClient::new_for_tests().await;
        let shard_id = ShardId::new();
        let (_, opened) =
            PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [1, 2], false)).await;
        assert!(opened.lost.is_empty());
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn update_removes_every_version_of_removed_ids() {
        let persist = PersistClient::new_for_tests().await;
        let shard_id = ShardId::new();
        let (handle, _) =
            PinnedPlanStoreHandle::spawn_at(config(&persist, shard_id, [], false), 1).await;
        handle
            .update(
                vec![(GlobalId::User(1), pin(1)), (GlobalId::User(2), pin(2))],
                BTreeSet::new(),
            )
            .await;
        let (handle, _) =
            PinnedPlanStoreHandle::spawn_at(config(&persist, shard_id, [1, 2], false), 2).await;
        handle
            .update(
                vec![(GlobalId::User(2), pin(2))],
                BTreeSet::from([GlobalId::User(1)]),
            )
            .await;

        let (_, opened) =
            PinnedPlanStoreHandle::spawn_at(config(&persist, shard_id, [1, 2], true), 2).await;
        assert_eq!(keys(&opened), BTreeMap::from([(GlobalId::User(2), 2)]));
        let raw = DurableCache::<PinCodec>::new(&persist, shard_id, "test").await;
        let raw: BTreeSet<_> = raw.entries_local().map(|(key, _)| key.clone()).collect();
        assert_eq!(
            raw,
            BTreeSet::from([Bytes::from("pin/u2/2")]),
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
            PinnedPlanStoreHandle::spawn_at(config(&persist, shard_id, [1, 2, 3], false), 2).await;
        assert_eq!(
            keys(&opened),
            BTreeMap::from([
                (GlobalId::User(1), 1),
                (GlobalId::User(2), 2),
                (GlobalId::User(3), 2),
            ]),
            "u3's version 3 record is from a newer release"
        );
        let raw = DurableCache::<PinCodec>::new(&persist, shard_id, "test").await;
        let raw: BTreeSet<_> = raw.entries_local().map(|(key, _)| key.clone()).collect();
        assert_eq!(
            raw,
            BTreeSet::from([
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
        let (handle, _) = PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [], false)).await;
        handle
            .update(
                vec![(GlobalId::User(1), pin(1)), (GlobalId::User(2), pin(2))],
                BTreeSet::new(),
            )
            .await;

        let (_, opened) = PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [2], true)).await;
        assert_eq!(
            keys(&opened),
            BTreeMap::from([(GlobalId::User(2), LIR_VERSION)])
        );
        let (_, opened) =
            PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [1, 2], true)).await;
        assert_eq!(
            keys(&opened).len(),
            2,
            "the read-only open left u1's record in place"
        );

        PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [2], false)).await;
        let (_, opened) =
            PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [1, 2], true)).await;
        assert_eq!(
            keys(&opened),
            BTreeMap::from([(GlobalId::User(2), LIR_VERSION)])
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

        let (_, opened) =
            PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [1, 2, 3], false)).await;
        assert!(opened.records.is_empty());
        assert_eq!(
            opened.unreadable.keys().copied().collect::<Vec<_>>(),
            [GlobalId::User(1), GlobalId::User(2), GlobalId::User(3)],
        );
        let raw = DurableCache::<PinCodec>::new(&persist, shard_id, "test").await;
        assert!(
            raw.entries_local()
                .all(|(key, _)| key != &Bytes::from("not a key")),
            "the unparsable key is removed"
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn decodes_many_records() {
        let persist = PersistClient::new_for_tests().await;
        let shard_id = ShardId::new();
        let ids = 1..=200;
        let (handle, _) = PinnedPlanStoreHandle::spawn(config(&persist, shard_id, [], false)).await;
        handle
            .update(
                ids.clone()
                    .map(|id| (GlobalId::User(id), pin(id)))
                    .collect(),
                BTreeSet::new(),
            )
            .await;

        let (_, opened) =
            PinnedPlanStoreHandle::spawn(config(&persist, shard_id, ids.clone(), true)).await;
        let expected: BTreeMap<_, _> = ids
            .map(|id| (GlobalId::User(id), (LIR_VERSION, pin(id))))
            .collect();
        assert_eq!(opened.records, expected);
    }
}
