// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Cooperative storage frontiers combine committed logical read permission with
//! durable write progress. These rows are not read holds. Catalog views must
//! filter them by current object and shard.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::Arc;
use std::time::Duration;

use mz_ore::now::NowFn;
use mz_persist_client::read::{ListenEvent, ReadHandle, Subscribe};
use mz_persist_client::write::WriteHandle;
use mz_persist_client::{Diagnostics, PersistClient, ShardId};
use mz_persist_types::codec_impls::UnitSchema;
use mz_repr::{Datum, GlobalId, RelationDesc, Row, Timestamp};
use mz_storage_client::controller::CollectionMetadataCertifier;
use mz_storage_client::storage_collections::StorageCollections;
use mz_storage_types::StorageDiff;
use mz_storage_types::sources::SourceData;
use timely::progress::Antichain;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;

const CERTIFICATION_BATCH: usize = 64;

type Key = (String, String);
type Samples = BTreeMap<Key, Observation>;
type Writer = WriteHandle<SourceData, (), Timestamp, StorageDiff>;
type Reader = ReadHandle<SourceData, (), Timestamp, StorageDiff>;
type Subscription = Subscribe<SourceData, (), Timestamp, StorageDiff>;
type Update = ((SourceData, ()), Timestamp, StorageDiff);

/// Unknown is bottom, finite frontiers are ordered by timestamp, and empty is
/// top. Read and write knowledge are independent.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
enum Frontier {
    #[default]
    Unknown,
    At(Timestamp),
    Empty,
}

impl Frontier {
    fn observed(frontier: Antichain<Timestamp>) -> Self {
        frontier.as_option().map_or(Self::Empty, |t| Self::At(*t))
    }

    fn decode(known: Datum<'_>, frontier: Datum<'_>) -> Self {
        if !known.unwrap_bool() {
            Self::Unknown
        } else if frontier.is_null() {
            Self::Empty
        } else {
            Self::At(frontier.unwrap_mz_timestamp())
        }
    }

    fn datum(self) -> Datum<'static> {
        match self {
            Self::At(t) => Datum::MzTimestamp(t),
            Self::Unknown | Self::Empty => Datum::Null,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
struct Observation {
    read: Frontier,
    write: Frontier,
}

impl Observation {
    fn join(self, other: Self) -> Self {
        Self {
            read: self.read.max(other.read),
            write: self.write.max(other.write),
        }
    }

    fn row(self, key: &Key) -> Row {
        Row::pack([
            Datum::String(&key.0),
            Datum::String(&key.1),
            Datum::from(self.read != Frontier::Unknown),
            self.read.datum(),
            Datum::from(self.write != Frontier::Unknown),
            self.write.datum(),
        ])
    }

    fn decode(row: &Row) -> (Key, Self) {
        let d = row.unpack();
        assert_eq!(d.len(), 6);
        (
            (d[0].unwrap_str().to_owned(), d[1].unwrap_str().to_owned()),
            Self {
                read: Frontier::decode(d[2], d[3]),
                write: Frontier::decode(d[4], d[5]),
            },
        )
    }
}

enum Command {
    Upsert(GlobalId, ShardId),
    Remove(GlobalId),
}

/// Samples on the caller's existing maintain cadence. Dropping this owner stops
/// the task, after any submitted conditional write obtains a definitive result.
#[derive(Debug)]
pub(crate) struct StorageFrontierObservations {
    commands: mpsc::UnboundedSender<Command>,
    sample: watch::Sender<()>,
    _shutdown: oneshot::Sender<()>,
}

impl StorageFrontierObservations {
    /// Publishes cached write progress for registered bindings and certified
    /// catalog read bounds. `persist` must address the output binding.
    pub(crate) fn new(
        persist: PersistClient,
        binding: (GlobalId, ShardId, RelationDesc),
        now: NowFn,
        certifier: Arc<dyn CollectionMetadataCertifier>,
        collections: Arc<dyn StorageCollections + Send + Sync>,
    ) -> Self {
        let (commands, rx) = mpsc::unbounded_channel();
        let (sample, ticks) = watch::channel(());
        let (shutdown, shutdown_rx) = oneshot::channel();
        // The shutdown channel owns task lifetime. Aborting the task would also
        // cancel an in-flight conditional write with an indeterminate outcome.
        drop(mz_ore::task::spawn(
            || "storage-frontier-observations",
            run(
                persist,
                binding,
                now,
                certifier,
                collections,
                rx,
                ticks,
                shutdown_rx,
            ),
        ));
        Self {
            commands,
            sample,
            _shutdown: shutdown,
        }
    }

    pub(crate) fn upsert(&self, id: GlobalId, shard: ShardId) {
        let _ = self.commands.send(Command::Upsert(id, shard));
    }

    /// Stops future sampling without retracting any shared observation.
    pub(crate) fn remove(&self, id: GlobalId) {
        let _ = self.commands.send(Command::Remove(id));
    }

    /// Requests a sample. Repeated notifications coalesce while work is pending.
    pub(crate) fn sample(&self) {
        self.sample.send_replace(());
    }
}

#[derive(Default)]
struct Inventory {
    entries: BTreeMap<GlobalId, (ShardId, Option<Observation>)>,
    pending: Samples,
}

impl Inventory {
    fn command(&mut self, command: Command) {
        let (id, replacement) = match command {
            Command::Upsert(id, shard) => (id, Some(shard)),
            Command::Remove(id) => (id, None),
        };
        if let Some((old, _)) = self.entries.get(&id) {
            if replacement.as_ref() == Some(old) {
                return;
            }
            self.pending.remove(&(id.to_string(), old.to_string()));
        }
        self.entries.remove(&id);
        if let Some(shard) = replacement {
            self.entries.insert(id, (shard, None));
        }
    }

    fn retire(&mut self, keys: BTreeSet<Key>) {
        for key in keys {
            self.pending.remove(&key);
            let id = key.0.parse().expect("native observation global id");
            if self
                .entries
                .get(&id)
                .is_some_and(|(shard, _)| shard.to_string() == key.1)
            {
                self.entries.remove(&id);
            }
        }
    }

    async fn sample(&mut self, collections: &dyn StorageCollections) {
        for (id, (shard, previous)) in &mut self.entries {
            let sampled = Observation {
                // Only catalog certification establishes logical read permission.
                read: Frontier::Unknown,
                write: collections
                    .collection_write_frontier(*id, *shard)
                    .map_or(Frontier::Unknown, Frontier::observed),
            };
            let joined = previous.unwrap_or_default().join(sampled);
            if *previous != Some(joined) {
                self.pending
                    .insert((id.to_string(), shard.to_string()), joined);
                *previous = Some(joined);
            }
            tokio::task::yield_now().await;
        }
    }
}

fn diagnostics() -> Diagnostics {
    Diagnostics::from_purpose("storage frontier observations")
}

struct Output {
    writer: Writer,
    reader: Option<Reader>,
    subscription: Option<Subscription>,
    // Retractions and insertions may arrive in different fetched parts. Only
    // the completed prefix is eligible for certification and reconciliation.
    observed: BTreeMap<Key, BTreeMap<Observation, StorageDiff>>,
    observed_upper: Timestamp,
    certifier: Option<Arc<dyn CollectionMetadataCertifier>>,
    dirty: BTreeSet<Key>,
    certify_after: Option<Key>,
    revisit_after: Option<Key>,
    // Drained into inventory after preparation, never retained as tombstones.
    retired: BTreeSet<Key>,
}

#[derive(Debug)]
enum PrepareError {
    Closed,
    Certification(anyhow::Error),
}

struct Attempt {
    updates: Vec<Update>,
    lower: Timestamp,
    upper: Timestamp,
}

impl Output {
    async fn open(persist: &PersistClient, binding: (GlobalId, ShardId, RelationDesc)) -> Self {
        let (id, shard, desc) = binding;
        let (writer, reader) = persist
            .open(
                shard,
                Arc::new(desc),
                Arc::new(UnitSchema),
                Diagnostics {
                    shard_name: id.to_string(),
                    ..diagnostics()
                },
                false,
            )
            .await
            .expect("frontier observation schema and codecs");
        Self {
            writer,
            reader: Some(reader),
            subscription: None,
            observed: BTreeMap::new(),
            observed_upper: Timestamp::MIN,
            certifier: None,
            dirty: BTreeSet::new(),
            certify_after: None,
            revisit_after: None,
            retired: BTreeSet::new(),
        }
    }

    /// Revisit a bounded ordered slice, including rows unchanged since startup.
    fn revisit(&mut self) {
        let start = self.revisit_after.as_ref().map_or(Unbounded, Excluded);
        let keys: Vec<_> = self
            .observed
            .range((start, Unbounded))
            .take(CERTIFICATION_BATCH)
            .map(|(key, _)| key.clone())
            .collect();
        self.revisit_after = if keys.len() == CERTIFICATION_BATCH {
            keys.last().cloned()
        } else {
            None
        };
        self.dirty.extend(keys);
    }

    /// Retains snapshot plus listen across conflicts. Never cancel this future
    /// for ordinary commands: fetching leased parts is not cancellation safe.
    /// Certification failures retain work and must be retried, not close output.
    async fn prepare(
        &mut self,
        samples: &Samples,
        now: &NowFn,
    ) -> Result<Option<Attempt>, PrepareError> {
        // Production registers this exact introspection shard with the same
        // StorageCollections cache before starting Output. Its retained upper
        // watcher supplies notification-loss recovery, including when there are
        // no new samples. No separate poll or watcher is needed here.
        let target = self
            .writer
            .shared_upper()
            .as_option()
            .copied()
            .ok_or(PrepareError::Closed)?;
        if let Some(reader) = &self.reader {
            let since = reader
                .since()
                .as_option()
                .copied()
                .ok_or(PrepareError::Closed)?;
            if target <= since {
                // A snapshot needs a complete timestamp, including on a new
                // shard or when compaction has caught up with the upper.
                return Ok(Some(Attempt {
                    updates: Vec::new(),
                    lower: target,
                    upper: Timestamp::from(now())
                        .max(since.try_step_forward().ok_or(PrepareError::Closed)?),
                }));
            }
            self.subscription = Some(
                self.reader
                    .take()
                    .expect("reader present")
                    .subscribe(Antichain::from_elem(
                        target.step_back().expect("positive upper"),
                    ))
                    .await
                    .expect("leased since protects snapshot"),
            );
        }
        let subscription = self
            .subscription
            .as_mut()
            .expect("subscription initialized");
        while self.observed_upper < target {
            for event in subscription.next(None).await {
                match event {
                    ListenEvent::Updates(parts) => {
                        for part in parts {
                            let fetched = subscription.fetch_batch_part(part).await;
                            for (index, ((data, ()), _, diff)) in fetched.enumerate() {
                                let (key, observation) =
                                    Observation::decode(&data.0.expect("observation row"));
                                if self.certifier.is_some() {
                                    self.dirty.insert(key.clone());
                                }
                                let rows = self.observed.entry(key.clone()).or_default();
                                let count = rows.entry(observation).or_default();
                                *count += diff;
                                if *count == 0 {
                                    rows.remove(&observation);
                                }
                                if rows.is_empty() {
                                    self.observed.remove(&key);
                                }
                                if index % 1024 == 0 {
                                    tokio::task::yield_now().await;
                                }
                            }
                            tokio::task::yield_now().await;
                        }
                    }
                    ListenEvent::Progress(upper) => {
                        self.observed_upper =
                            upper.as_option().copied().ok_or(PrepareError::Closed)?;
                    }
                }
            }
            tokio::task::yield_now().await;
        }
        // Listen may have advanced beyond target. The candidate must use the
        // frontier corresponding to the state we actually incorporated.
        let lower = self.observed_upper;
        let mut updates = Vec::new();
        let mut retired = BTreeSet::new();
        let mut certified_reads = Samples::new();
        if let Some(certifier) = &self.certifier {
            // Rotate independently of the cold-row revisit cursor. Hot low
            // keys can become dirty after every append, but cannot monopolize
            // certification and leave other logical frontiers unknown.
            let start = self.certify_after.as_ref().map_or(Unbounded, Excluded);
            let batch: Vec<_> =
                self.dirty
                    .range((start, Unbounded))
                    .chain(self.dirty.iter().take_while(|key| {
                        self.certify_after.as_ref().is_some_and(|last| *key <= last)
                    }))
                    .take(CERTIFICATION_BATCH)
                    .cloned()
                    .collect();
            let bindings: BTreeSet<_> = batch
                .iter()
                .filter(|key| self.observed.contains_key(*key))
                .map(|key| {
                    (
                        key.0.parse().expect("native observation global id"),
                        key.1.parse().expect("native observation shard id"),
                    )
                })
                .collect();
            // Native observations only follow committed exact bindings, which
            // are never readmitted after deletion. Certifying AFTER consuming
            // this prefix therefore authorizes retracting its exact counts.
            let current = if bindings.is_empty() {
                BTreeMap::new()
            } else {
                certifier
                    .collection_metadata_for_observations(&bindings)
                    .await
                    .map_err(PrepareError::Certification)?
            };
            if let Some(last) = batch.last() {
                self.certify_after = Some(last.clone());
            }
            for key in batch {
                self.dirty.remove(&key);
                if let Some(rows) = self.observed.get(&key) {
                    let id = key.0.parse().expect("native observation global id");
                    let shard = key.1.parse().expect("native observation shard id");
                    if current.get(&id).map(|metadata| metadata.shard) != Some(shard) {
                        for (observation, diff) in rows {
                            updates.push((
                                (SourceData(Ok(observation.row(&key))), ()),
                                lower,
                                -diff,
                            ));
                        }
                        // A conflict must refresh and certify again. Success
                        // also needs subscription confirmation before forgetting.
                        self.dirty.insert(key.clone());
                        retired.insert(key);
                    } else if let Some(bound) = current[&id].compaction_bound.as_ref() {
                        certified_reads.insert(
                            key,
                            Observation {
                                read: Frontier::observed(bound.clone()),
                                write: Frontier::Unknown,
                            },
                        );
                    }
                }
            }
        }
        self.retired.extend(retired.iter().cloned());
        // Overlay the bounded certificate batch without cloning the pending map.
        let proposed = samples
            .iter()
            .map(|(key, sample)| {
                (
                    key,
                    sample.join(certified_reads.get(key).copied().unwrap_or_default()),
                )
            })
            .chain(
                certified_reads
                    .iter()
                    .filter(|(key, _)| !samples.contains_key(*key))
                    .map(|(key, sample)| (key, *sample)),
            );
        for (index, (key, sampled)) in proposed.enumerate() {
            if retired.contains(key) {
                continue;
            }
            let old = self.observed.get(key).map(|rows| {
                assert_eq!(rows.len(), 1, "one shared observation per key");
                let (observation, diff) = rows.first_key_value().expect("nonempty");
                assert_eq!(*diff, 1);
                *observation
            });
            let joined = old.unwrap_or_default().join(sampled);
            if old != Some(joined) {
                if let Some(old) = old {
                    updates.push(((SourceData(Ok(old.row(key))), ()), lower, -1));
                }
                updates.push(((SourceData(Ok(joined.row(key))), ()), lower, 1));
            }
            if index % 1024 == 0 {
                tokio::task::yield_now().await;
            }
        }
        if updates.is_empty() {
            return Ok(None);
        }
        Ok(Some(Attempt {
            updates,
            lower,
            upper: Timestamp::from(now())
                .max(lower.try_step_forward().ok_or(PrepareError::Closed)?),
        }))
    }

    /// Once submitted, await the definitive CAS result, including at shutdown.
    async fn append(&mut self, attempt: Attempt) -> bool {
        self.writer
            .compare_and_append(
                attempt.updates,
                Antichain::from_elem(attempt.lower),
                Antichain::from_elem(attempt.upper),
            )
            .await
            .expect("valid observation append")
            .is_ok()
    }
}

async fn run(
    persist: PersistClient,
    binding: (GlobalId, ShardId, RelationDesc),
    now: NowFn,
    certifier: Arc<dyn CollectionMetadataCertifier>,
    collections: Arc<dyn StorageCollections + Send + Sync>,
    mut commands: mpsc::UnboundedReceiver<Command>,
    mut ticks: watch::Receiver<()>,
    mut shutdown: oneshot::Receiver<()>,
) {
    let mut output = tokio::select! {
        _ = &mut shutdown => return,
        output = Output::open(&persist, binding) => output,
    };
    output.certifier = Some(certifier);
    let mut inventory = Inventory::default();
    let mut retry_at = Instant::now();
    let mut backoff = Duration::from_millis(10);
    // Even unchanged samples must consume peer progress so the retained reader
    // does not pin the observation shard's since indefinitely.
    let mut refresh_due = true;
    loop {
        tokio::select! {
            _ = &mut shutdown => return,
            command = commands.recv() => match command {
                Some(command) => inventory.command(command),
                None => return,
            },
            tick = ticks.changed() => {
                if tick.is_err() { return; }
                refresh_due = true;
                output.revisit();
                // Incorporate queued inventory changes before sampling. Bound
                // the drain so an active producer cannot monopolize CPU.
                for _ in 0..1024 {
                    match commands.try_recv() {
                        Ok(command) => inventory.command(command),
                        Err(_) => break,
                    }
                }
                tokio::select! {
                    _ = &mut shutdown => return,
                    () = inventory.sample(collections.as_ref()) => {},
                }
            },
            _ = tokio::time::sleep_until(retry_at),
                if refresh_due || !inventory.pending.is_empty() || !output.dirty.is_empty() =>
            {
                let prepared = tokio::select! {
                    _ = &mut shutdown => return,
                    result = output.prepare(&inventory.pending, &now) => result,
                };
                inventory.retire(std::mem::take(&mut output.retired));
                match prepared {
                    Err(PrepareError::Closed) => return,
                    Err(PrepareError::Certification(error)) => {
                        tracing::warn!(?error, "certifying storage frontier observations");
                        backoff = (backoff * 2).min(Duration::from_secs(1));
                    }
                    Ok(None) => {
                        refresh_due = false;
                        let pending = std::mem::take(&mut inventory.pending);
                        for (index, entry) in pending.into_iter().enumerate() {
                            drop(entry);
                            if index % 1024 == 0 {
                                tokio::task::yield_now().await;
                            }
                        }
                        backoff = Duration::from_millis(10);
                    }
                    Ok(Some(attempt)) => {
                        // Even a successful bootstrap append needs a subsequent
                        // prepare. Only a fully incorporated no-op clears pending.
                        if output.append(attempt).await {
                            backoff = Duration::from_millis(10);
                        } else {
                            backoff = (backoff * 2).min(Duration::from_secs(1));
                        }
                    }
                }
                // Refresh after backoff, never reuse a pre-conflict candidate.
                retry_at = Instant::now() + backoff;
            },
        }
        tokio::task::yield_now().await;
    }
}
