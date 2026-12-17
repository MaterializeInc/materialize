// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Checks the pinned plan store against a model of the shard's contents.
//!
//! Proptest generates sequences of opens, writes, and outside appends across
//! two process slots and runs them against real stores sharing one persist
//! shard. After every step the shard must hold exactly what [`Model`] says,
//! and every open must return what the model predicts. The model states the
//! module docs' properties one operation at a time: a write lands only if its
//! writer's epoch is at least the fence (1), an open removes exactly the stale
//! entries (3), and queued operations take effect in the order sent (4).
//!
//! A slot may send several operations before awaiting any, so its store
//! batches them. Every other step first awaits them, so no step's outcome
//! depends on timing. Races inside one compare-and-append are persist's to
//! order and are not modeled.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use mz_dyncfg::ConfigUpdates;
use mz_ore::metrics::MetricsRegistry;
use mz_persist_client::PersistClient;
use mz_persist_types::ShardId;
use mz_repr::GlobalId;
use proptest::prelude::*;

use super::*;

/// Ids are `u0` through `u5`.
const IDS: u64 = 6;

#[derive(Debug, Clone)]
enum Op {
    /// Replaces the slot's process with one that opens the store.
    Open {
        slot: usize,
        epoch: i64,
        lir_version: u64,
        pinnable: BTreeSet<u64>,
        read_only: bool,
    },
    /// Sends an update without awaiting it. Skipped for an empty or read-only
    /// slot.
    Update {
        slot: usize,
        records: Vec<(u64, u8)>,
        remove: BTreeSet<u64>,
    },
    /// Sends a watermark without awaiting it. Skipped as `Update` is.
    SetWatermark { slot: usize, id: u64 },
    /// Another writer appends an entry no release can parse.
    Outside { n: u8 },
}

/// The record a seed stands for: a pin for an even seed, the reason a
/// dataflow could not be pinned for an odd one. The store never interprets
/// records, so the split only ensures both encodings round-trip.
fn record(seed: u8) -> PinRecord {
    if seed % 2 == 0 {
        let id = GlobalId::User(u64::from(seed));
        PinRecord::Pinned(PinnedDataflow {
            source_imports: BTreeMap::new(),
            index_imports: BTreeMap::new(),
            objects_to_build: Vec::new(),
            index_exports: BTreeMap::from([(id, id)]),
            sink_exports: BTreeMap::new(),
            inlined_builtins: BTreeSet::new(),
        })
    } else {
        PinRecord::Unpinnable(format!("reason {seed}"))
    }
}

/// What the shard holds.
#[derive(Debug, Default)]
struct Model {
    fence: Option<i64>,
    watermark: Option<u64>,
    /// The seed of the record under each `(id, LIR version)`.
    pins: BTreeMap<(u64, u64), u8>,
    /// The `n` of each outside entry.
    outside: BTreeSet<u8>,
}

/// What an open returns, by id and record seed.
#[derive(Debug, PartialEq, Eq)]
struct Opened {
    records: BTreeMap<u64, (u64, u8)>,
    lost: BTreeSet<u64>,
    watermark: Option<u64>,
}

impl Model {
    fn fenced(&self, epoch: i64) -> bool {
        self.fence.is_some_and(|fence| fence > epoch)
    }

    /// The newest record at or below `lir_version` for each pinnable id.
    fn newest(&self, lir_version: u64, pinnable: &BTreeSet<u64>) -> BTreeMap<u64, (u64, u8)> {
        let mut newest = BTreeMap::new();
        for ((id, version), seed) in &self.pins {
            // Ascending versions per id, so a later one replaces an earlier.
            if *version <= lir_version && pinnable.contains(id) {
                newest.insert(*id, (*version, *seed));
            }
        }
        newest
    }

    fn opened(&self, lir_version: u64, pinnable: &BTreeSet<u64>) -> Opened {
        let records = self.newest(lir_version, pinnable);
        let lost = match self.watermark {
            Some(watermark) => pinnable
                .iter()
                .filter(|id| **id >= watermark && !self.pins.keys().any(|(i, _)| i == *id))
                .copied()
                .collect(),
            None => BTreeSet::new(),
        };
        Opened {
            records,
            lost,
            watermark: self.watermark,
        }
    }

    fn open(&mut self, epoch: i64, lir_version: u64, pinnable: &BTreeSet<u64>) {
        if self.fenced(epoch) {
            return;
        }
        let newest = self.newest(lir_version, pinnable);
        self.fence = Some(epoch);
        self.outside.clear();
        self.pins.retain(|(id, version), _| {
            *version > lir_version || newest.get(id).is_some_and(|(v, _)| v == version)
        });
    }

    fn apply(&mut self, epoch: i64, lir_version: u64, op: &Op) {
        if self.fenced(epoch) {
            return;
        }
        match op {
            Op::Update {
                records, remove, ..
            } => {
                for id in remove {
                    self.pins.retain(|(i, _), _| i != id);
                }
                for (id, seed) in records {
                    self.pins.retain(|(i, v), _| !(i == id && *v < lir_version));
                    self.pins.insert((*id, lir_version), *seed);
                }
            }
            Op::SetWatermark { id, .. } => self.watermark = Some(*id),
            Op::Open { .. } | Op::Outside { .. } => unreachable!("not sent to a store"),
        }
    }

    /// The shard's entries, in the stored form the module docs describe.
    fn contents(&self) -> BTreeMap<Bytes, Bytes> {
        let mut contents = BTreeMap::new();
        if let Some(fence) = self.fence {
            contents.insert(Bytes::from("fence"), Bytes::from(fence.to_string()));
        }
        if let Some(watermark) = self.watermark {
            contents.insert(
                Bytes::from("watermark"),
                Bytes::from(format!("u{watermark}")),
            );
        }
        for ((id, version), seed) in &self.pins {
            contents.insert(
                Bytes::from(format!("pin/u{id}/{version}")),
                record(*seed).encode(),
            );
        }
        for n in &self.outside {
            contents.insert(Bytes::from(format!("outside {n}")), Bytes::new());
        }
        contents
    }
}

struct Slot {
    handle: PinnedPlanStoreHandle,
    epoch: i64,
    lir_version: u64,
    read_only: bool,
    /// Sent operations not yet awaited, with their futures.
    sent: Vec<(Op, BoxFuture<'static, ()>)>,
}

struct Harness {
    persist: PersistClient,
    shard_id: ShardId,
    model: Model,
    slots: [Option<Slot>; 2],
}

impl Harness {
    /// Awaits every slot's sent operations and applies them to the model.
    async fn settle(&mut self) {
        for slot in self.slots.iter_mut().flatten() {
            for (op, sent) in std::mem::take(&mut slot.sent) {
                sent.await;
                self.model.apply(slot.epoch, slot.lir_version, &op);
            }
        }
    }

    async fn assert_contents(&self, after: &dyn std::fmt::Debug) {
        let cache = DurableCache::<PinCodec>::new(&self.persist, self.shard_id, "model").await;
        let actual: BTreeMap<Bytes, Bytes> = cache
            .entries_local()
            .map(|(key, val)| (key.clone(), val.clone()))
            .collect();
        assert_eq!(
            actual,
            self.model.contents(),
            "shard contents after {after:?}"
        );
    }

    async fn step(&mut self, op: Op) {
        match &op {
            Op::Open {
                slot,
                epoch,
                lir_version,
                pinnable,
                read_only,
            } => {
                self.settle().await;
                let expected = self.model.opened(*lir_version, pinnable);
                let access = if *read_only {
                    Access::ReadOnly
                } else {
                    Access::Writable {
                        epoch: Epoch::new(*epoch).expect("nonzero"),
                    }
                };
                let dyncfgs = ConfigSet::default().add(&PINNED_PLAN_WRITE_RETRY_MAX_DURATION);
                let mut updates = ConfigUpdates::default();
                updates.add(
                    &PINNED_PLAN_WRITE_RETRY_MAX_DURATION,
                    Duration::from_secs(30),
                );
                updates.apply(&dyncfgs);
                let config = PinnedPlanStoreConfig {
                    persist: self.persist.clone(),
                    shard_id: self.shard_id,
                    pinnable_ids: pinnable.iter().map(|id| GlobalId::User(*id)).collect(),
                    access,
                    dyncfgs,
                    metrics: PinnedPlanStoreMetrics::register(&MetricsRegistry::new()),
                };
                let (handle, opened) = PinnedPlanStoreHandle::spawn_at(config, *lir_version).await;
                if !*read_only {
                    self.model.open(*epoch, *lir_version, pinnable);
                }
                assert!(opened.unreadable.is_empty(), "{op:?}: {opened:?}");
                let actual = Opened {
                    records: opened
                        .records
                        .iter()
                        .map(|(id, (version, actual))| {
                            let GlobalId::User(id) = id else {
                                panic!("{op:?}: unexpected id {id}")
                            };
                            let seed = (0..=u8::MAX)
                                .find(|seed| record(*seed) == *actual)
                                .expect("records come from seeds");
                            (*id, (*version, seed))
                        })
                        .collect(),
                    lost: opened
                        .lost
                        .iter()
                        .map(|id| match id {
                            GlobalId::User(id) => *id,
                            id => panic!("{op:?}: unexpected id {id}"),
                        })
                        .collect(),
                    watermark: opened.watermark.map(|id| match id {
                        GlobalId::User(id) => id,
                        id => panic!("{op:?}: unexpected watermark {id}"),
                    }),
                };
                assert_eq!(actual, expected, "{op:?}");
                self.slots[*slot] = Some(Slot {
                    handle,
                    epoch: *epoch,
                    lir_version: *lir_version,
                    read_only: *read_only,
                    sent: Vec::new(),
                });
            }
            Op::Update { slot, .. } | Op::SetWatermark { slot, .. } => {
                let writable = self.slots[*slot]
                    .as_ref()
                    .is_some_and(|slot| !slot.read_only);
                if !writable {
                    return;
                }
                // Only one slot has unawaited operations at a time, so which
                // process's write lands first never depends on timing.
                let other = 1 - *slot;
                if self.slots[other]
                    .as_ref()
                    .is_some_and(|slot| !slot.sent.is_empty())
                {
                    self.settle().await;
                }
                let slot = self.slots[*slot].as_mut().expect("writable");
                let sent = match &op {
                    Op::Update {
                        records, remove, ..
                    } => slot
                        .handle
                        .update(
                            records
                                .iter()
                                .map(|(id, seed)| (GlobalId::User(*id), record(*seed)))
                                .collect(),
                            remove.iter().map(|id| GlobalId::User(*id)).collect(),
                        )
                        .boxed(),
                    Op::SetWatermark { id, .. } => {
                        slot.handle.set_watermark(GlobalId::User(*id)).boxed()
                    }
                    _ => unreachable!(),
                };
                slot.sent.push((op.clone(), sent));
                // Checked once the slot's operations are awaited.
                return;
            }
            Op::Outside { n } => {
                self.settle().await;
                let mut cache =
                    DurableCache::<PinCodec>::new(&self.persist, self.shard_id, "outside").await;
                let key = Bytes::from(format!("outside {n}"));
                cache.set(&key, Some(&Bytes::new())).await;
                self.model.outside.insert(*n);
            }
        }
        self.assert_contents(&op).await;
    }
}

fn ids(max: usize) -> impl Strategy<Value = BTreeSet<u64>> {
    prop::collection::btree_set(0..IDS, 0..=max)
}

fn op() -> impl Strategy<Value = Op> {
    let open = (0..2usize, 1..=3i64, 1..=2u64, ids(6), any::<bool>()).prop_map(
        |(slot, epoch, lir_version, pinnable, read_only)| Op::Open {
            slot,
            epoch,
            lir_version,
            pinnable,
            read_only,
        },
    );
    let update = (
        0..2usize,
        prop::collection::vec((0..IDS, any::<u8>()), 0..4),
        ids(2),
    )
        .prop_map(|(slot, records, remove)| Op::Update {
            slot,
            records,
            remove,
        });
    let watermark = (0..2usize, 0..IDS).prop_map(|(slot, id)| Op::SetWatermark { slot, id });
    let outside = (0..4u8).prop_map(|n| Op::Outside { n });
    proptest::strategy::Union::new_weighted(vec![
        (2, open.boxed()),
        (4, update.boxed()),
        (1, watermark.boxed()),
        (1, outside.boxed()),
    ])
}

async fn run(ops: Vec<Op>) {
    let mut harness = Harness {
        persist: PersistClient::new_for_tests().await,
        shard_id: ShardId::new(),
        model: Model::default(),
        slots: [None, None],
    };
    for op in ops {
        harness.step(op).await;
    }
    harness.settle().await;
    harness.assert_contents(&"the last operation").await;
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
fn store_matches_model() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let config = ProptestConfig {
        cases: 256,
        failure_persistence: None,
        ..ProptestConfig::default()
    };
    proptest!(config, |(ops in prop::collection::vec(op(), 1..32))| {
        runtime.block_on(run(ops));
    });
}
