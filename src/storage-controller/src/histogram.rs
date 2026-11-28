// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Atomic histogram contributions and expiration.
//!
//! A receipt identifies an object and sampling minute, independent of labels,
//! bucket configuration and collector identity. Its bitmap accepts each second
//! once. Receipts and both histogram resolutions must commit in the same CAS.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::ensure;
use mz_dyncfg::ConfigSet;
use mz_repr::{Datum, Row};
use mz_storage_client::lag_histogram::{DAY_MS, HistogramSender, MINUTE_MS, bucket_bounds};
use mz_storage_types::dyncfgs::{
    WALLCLOCK_GLOBAL_LAG_HISTOGRAM_RETENTION_INTERVAL,
    WALLCLOCK_LAG_HISTOGRAM_LATE_ACCEPTANCE_INTERVAL, WALLCLOCK_LAG_HISTOGRAM_MAX_MS,
    WALLCLOCK_LAG_HISTOGRAM_MINUTE_RETENTION_INTERVAL, WALLCLOCK_LAG_HISTOGRAM_SUBDIVISIONS,
};

mod gc;

#[derive(Clone, Debug)]
struct Policy {
    minute_retention_ms: u64,
    daily_retention_ms: u64,
    acceptance_ms: u64,
    subdivisions: u32,
    max_ms: u64,
}

impl Policy {
    fn new(config: &ConfigSet) -> Self {
        let millis = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
        Self {
            minute_retention_ms: millis(
                WALLCLOCK_LAG_HISTOGRAM_MINUTE_RETENTION_INTERVAL.get(config),
            ),
            daily_retention_ms: millis(
                WALLCLOCK_GLOBAL_LAG_HISTOGRAM_RETENTION_INTERVAL.get(config),
            ),
            acceptance_ms: millis(WALLCLOCK_LAG_HISTOGRAM_LATE_ACCEPTANCE_INTERVAL.get(config)),
            subdivisions: WALLCLOCK_LAG_HISTOGRAM_SUBDIVISIONS.get(config),
            max_ms: u64::from(WALLCLOCK_LAG_HISTOGRAM_MAX_MS.get(config)),
        }
    }

    fn cutoff(&self, now: u64) -> u64 {
        now.saturating_sub(self.acceptance_ms) / MINUTE_MS * MINUTE_MS
    }

    fn histogram_expired(&self, start: u64, end: u64, now: u64) -> bool {
        let retention = if end - start == MINUTE_MS {
            self.minute_retention_ms
        } else {
            self.daily_retention_ms
        };
        end.saturating_add(retention) <= now
    }
}

fn timestamp(ms: u64) -> Datum<'static> {
    Datum::TimestampTz(
        mz_ore::now::to_datetime(ms)
            .try_into()
            .expect("timestamp must fit"),
    )
}

fn millis(datum: Datum<'_>) -> u64 {
    u64::try_from(datum.unwrap_timestamptz().timestamp_millis()).expect("nonnegative timestamp")
}

fn metadata_row(kind: &str, start: u64, object: &str, slots: Option<u64>) -> Row {
    let end = if kind == "receipt" {
        start + MINUTE_MS
    } else {
        start
    };
    let mut row = Row::default();
    let mut packer = row.packer();
    packer.extend([
        Datum::String(kind),
        timestamp(start),
        timestamp(end),
        Datum::String(object),
        Datum::Null,
        Datum::Null,
    ]);
    packer.push_dict(std::iter::empty::<(&str, Datum<'_>)>());
    packer.push(slots.map(Datum::UInt64).unwrap_or(Datum::Null));
    row
}

/// Control state for one atomic decision. Histogram counts are additive and
/// are not mirrored by the writer.
#[derive(Default)]
struct Snapshot {
    cutoff: Option<(u64, Row)>,
    receipts: BTreeMap<(String, u64), (Row, u64)>,
    expired: Vec<(Row, i64)>,
    frontiers: BTreeMap<String, u64>,
}

impl Snapshot {
    fn observe(&mut self, row: Row, diff: i64, policy: &Policy, now: u64) -> anyhow::Result<()> {
        if diff == 0 {
            return Ok(());
        }
        let d: Vec<_> = row.iter().collect();
        let kind = d[0].unwrap_str();
        if !is_control(kind) {
            return Ok(());
        }
        ensure!(diff == 1, "invalid histogram control multiplicity");
        let start = millis(d[1]);
        let expired = match kind {
            "cutoff" => {
                ensure!(
                    diff == 1 && self.cutoff.is_none(),
                    "multiple histogram cutoffs"
                );
                self.cutoff = Some((start, row));
                return Ok(());
            }
            "receipt" => {
                ensure!(diff == 1, "duplicate histogram receipt");
                if start >= policy.cutoff(now) {
                    let key = (d[3].unwrap_str().to_owned(), start);
                    let slots = d[7].unwrap_uint64();
                    ensure!(
                        self.receipts.insert(key, (row, slots)).is_none(),
                        "multiple receipt bitmaps"
                    );
                    return Ok(());
                }
                true
            }
            "minute_frontier" | "day_frontier" => {
                ensure!(
                    self.frontiers.insert(kind.to_owned(), start).is_none(),
                    "multiple retention frontiers"
                );
                return Ok(());
            }
            _ => return Ok(()),
        };
        if expired {
            self.expired.push((row, diff));
        }
        Ok(())
    }

    fn plan(mut self, proposals: &[Row], policy: &Policy, now: u64) -> Vec<(Row, i64)> {
        let old_cutoff = self.cutoff.as_ref().map(|(time, _)| *time).unwrap_or(0);
        let cutoff = old_cutoff.max(policy.cutoff(now));
        let mut updates = BTreeMap::<Row, i64>::new();
        let mut add = |row: Row, diff: i64| {
            *updates.entry(row).or_default() += diff;
        };
        for (row, diff) in self.expired {
            add(row, -diff);
        }
        if self.cutoff.is_none() || cutoff > old_cutoff {
            if let Some((_, row)) = self.cutoff {
                add(row, -1);
            }
            add(metadata_row("cutoff", cutoff, "", None), 1);
        }

        // A durable cutoff can be ahead of this process's clock or config.
        // Delete those receipts too, without ever reopening their slots.
        let closed: Vec<_> = self
            .receipts
            .keys()
            .filter(|(_, minute)| *minute < cutoff)
            .cloned()
            .collect();
        for key in closed {
            let (row, _) = self.receipts.remove(&key).expect("present");
            add(row, -1);
        }

        for (kind, width, retention) in [
            ("minute_frontier", MINUTE_MS, policy.minute_retention_ms),
            ("day_frontier", DAY_MS, policy.daily_retention_ms),
        ] {
            if !self.frontiers.contains_key(kind) {
                let start = now.saturating_sub(retention).min(cutoff) / width * width;
                add(metadata_row(kind, start, "", None), 1);
            }
        }

        let mut changed = BTreeMap::<(String, u64), u64>::new();
        for proposal in proposals {
            let d: Vec<_> = proposal.iter().collect();
            assert_eq!(d[0].unwrap_str(), "sample");
            let second = millis(d[1]);
            let minute = second / MINUTE_MS * MINUTE_MS;
            if minute < cutoff || second > now {
                continue;
            }
            let key = (d[3].unwrap_str().to_owned(), minute);
            let bitmap = changed.entry(key.clone()).or_insert_with(|| {
                self.receipts
                    .get(&key)
                    .map(|(_, slots)| *slots)
                    .unwrap_or(0)
            });
            let bit = 1 << ((second - minute) / 1000);
            if *bitmap & bit != 0 {
                continue;
            }
            *bitmap |= bit;
            let lag_ms = if d[4].is_null() {
                None
            } else {
                Some(d[4].unwrap_uint64())
            };
            let (lower, upper) = bucket_bounds(lag_ms, policy.subdivisions, policy.max_ms);
            for width in [MINUTE_MS, DAY_MS] {
                let start = second / width * width;
                let end = start + width;
                if policy.histogram_expired(start, end, now) {
                    continue;
                }
                let row = Row::pack([
                    Datum::String(if width == MINUTE_MS { "minute" } else { "day" }),
                    timestamp(start),
                    timestamp(end),
                    d[3],
                    lower.map(Datum::UInt64).unwrap_or(Datum::Null),
                    upper.map(Datum::UInt64).unwrap_or(Datum::Null),
                    d[6],
                    Datum::Null,
                ]);
                add(row, 1);
            }
        }
        for ((object, minute), bitmap) in changed {
            if let Some((old_row, old_bitmap)) = self.receipts.remove(&(object.clone(), minute)) {
                if old_bitmap == bitmap {
                    continue;
                }
                add(old_row, -1);
            }
            add(metadata_row("receipt", minute, &object, Some(bitmap)), 1);
        }
        updates.into_iter().filter(|(_, diff)| *diff != 0).collect()
    }
}

type WriteHandle = mz_persist_client::write::WriteHandle<
    mz_storage_types::sources::SourceData,
    (),
    mz_repr::Timestamp,
    i64,
>;
type ReadHandle = mz_persist_client::read::ReadHandle<
    mz_storage_types::sources::SourceData,
    (),
    mz_repr::Timestamp,
    i64,
>;
const PROPOSAL_QUEUE_CAPACITY: usize = 64;

fn is_control(kind: &str) -> bool {
    matches!(
        kind,
        "cutoff" | "receipt" | "minute_frontier" | "day_frontier"
    )
}

fn control_part(
    stats: Option<&mz_persist_types::stats::PartStats>,
    metrics: &mz_persist_types::stats::PartStatsMetrics,
) -> bool {
    use mz_repr::{ColumnIndex, RowArena};
    use mz_storage_client::healthcheck::WALLCLOCK_GLOBAL_LAG_HISTOGRAM_RAW_DESC;
    use mz_storage_types::stats::RelationPartStats;
    let Some(stats) = stats else {
        return true;
    };
    let stats = RelationPartStats::new(
        "wallclock histogram",
        metrics,
        &WALLCLOCK_GLOBAL_LAG_HISTOGRAM_RAW_DESC,
        stats,
    );
    if stats.err_count().is_none_or(|count| count > 0) {
        return true;
    }
    let arena = RowArena::new();
    let kind = stats.col_stats(&ColumnIndex::from_raw(0), &arena);
    ["cutoff", "receipt", "minute_frontier", "day_frontier"]
        .into_iter()
        .any(|name| kind.may_contain(Datum::String(name)))
}

/// A fold of durable control records, never an authoritative local-only cache.
struct ControlCache {
    subscribe: mz_persist_client::read::Subscribe<
        mz_storage_types::sources::SourceData,
        (),
        mz_repr::Timestamp,
        i64,
    >,
    progress: mz_repr::Timestamp,
    rows: BTreeMap<Row, i64>,
}

impl ControlCache {
    async fn new(
        write: &mut WriteHandle,
        read: ReadHandle,
        now: u64,
        metrics: &mz_persist_types::stats::PartStatsMetrics,
    ) -> anyhow::Result<Self> {
        // A fresh shard has upper == since. Make a timestamp readable before
        // subscribing, otherwise initialization waits for its own first write.
        super::collection_mgmt::monotonic_append(write, Vec::new(), mz_repr::Timestamp::from(now))
            .await;
        let since = read.since().clone();
        let subscribe = read
            .subscribe(since)
            .await
            .map_err(|e| anyhow::anyhow!("{e:?}"))?;
        let mut cache = Self {
            subscribe,
            progress: mz_repr::Timestamp::MIN,
            rows: BTreeMap::new(),
        };
        let upper = write
            .fetch_recent_upper()
            .await
            .as_option()
            .copied()
            .ok_or_else(|| anyhow::anyhow!("histogram shard sealed"))?;
        cache.sync_to(upper, metrics).await?;
        Ok(cache)
    }

    async fn sync_to(
        &mut self,
        upper: mz_repr::Timestamp,
        metrics: &mz_persist_types::stats::PartStatsMetrics,
    ) -> anyhow::Result<()> {
        use mz_persist_client::read::ListenEvent;
        while self.progress < upper {
            for event in self.subscribe.next(None).await {
                match event {
                    ListenEvent::Updates(parts) => {
                        for part in parts {
                            if !control_part(part.stats().as_ref(), metrics) {
                                continue;
                            }
                            let updates = self.subscribe.fetch_batch_part(part).await;
                            for (i, ((data, ()), _, diff)) in updates.enumerate() {
                                let row = data.0.map_err(|e| anyhow::anyhow!("{e}"))?;
                                if is_control(row.iter().next().expect("kind").unwrap_str()) {
                                    *self.rows.entry(row).or_default() += diff;
                                }
                                if i % 1024 == 0 {
                                    tokio::task::yield_now().await;
                                }
                            }
                        }
                    }
                    ListenEvent::Progress(progress) => {
                        self.progress = progress
                            .into_option()
                            .ok_or_else(|| anyhow::anyhow!("histogram shard sealed"))?;
                        self.rows.retain(|_, diff| *diff != 0);
                        ensure!(
                            self.rows.values().all(|d| *d == 1),
                            "invalid histogram control state"
                        );
                    }
                }
            }
        }
        Ok(())
    }

    fn snapshot(&self, policy: &Policy, now: u64) -> anyhow::Result<Snapshot> {
        let mut snapshot = Snapshot::default();
        for (row, diff) in &self.rows {
            snapshot.observe(row.clone(), *diff, policy, now)?;
        }
        Ok(snapshot)
    }

    fn prepare(&self, proposals: &[Row], policy: &Policy, now: u64) -> anyhow::Result<Mutation> {
        let heartbeat_only = proposals.is_empty()
            && self
                .frontier("cutoff")
                .is_some_and(|cutoff| policy.cutoff(now) <= cutoff)
            && self.frontier("minute_frontier").is_some()
            && self.frontier("day_frontier").is_some();
        let updates = if heartbeat_only {
            Vec::new()
        } else {
            self.snapshot(policy, now)?.plan(proposals, policy, now)
        };
        Ok(Mutation {
            expected: self.progress,
            updates,
        })
    }

    fn frontier(&self, kind: &str) -> Option<u64> {
        self.rows.keys().find_map(|r| {
            let mut d = r.iter();
            (d.next()? == Datum::String(kind)).then(|| millis(d.next().expect("start")))
        })
    }

    fn gc_window(&self, policy: &Policy, now: u64) -> Option<gc::Window> {
        let cutoff = self.frontier("cutoff")?;
        for (kind, frontier_kind, width, retention, step) in [
            (
                "minute",
                "minute_frontier",
                MINUTE_MS,
                policy.minute_retention_ms,
                60 * MINUTE_MS,
            ),
            (
                "day",
                "day_frontier",
                DAY_MS,
                policy.daily_retention_ms,
                DAY_MS,
            ),
        ] {
            let start = self.frontier(frontier_kind)?;
            let target = now.saturating_sub(retention).min(cutoff) / width * width;
            let end = target.min(start.saturating_add(step));
            if end > start {
                return Some(gc::Window {
                    kind,
                    frontier_kind,
                    start,
                    end,
                });
            }
        }
        None
    }
}

struct Mutation {
    expected: mz_repr::Timestamp,
    updates: Vec<(Row, i64)>,
}

impl Mutation {
    async fn commit(self, write: &mut WriteHandle, now: u64) -> anyhow::Result<bool> {
        use mz_repr::Timestamp;
        use mz_storage_types::sources::SourceData;
        use timely::progress::Antichain;
        let Self { expected, updates } = self;
        let upper = Antichain::from_elem(expected);
        let at = expected.max(Timestamp::from(now));
        let next = at.step_forward();
        let mut builder = write.builder(upper.clone());
        for (i, (row, diff)) in updates.into_iter().enumerate() {
            if i % 1024 == 0 {
                tokio::task::yield_now().await;
            }
            builder.add(&SourceData(Ok(row)), &(), &at, &diff).await?;
        }
        let mut batch = builder.finish(Antichain::from_elem(next)).await?;
        let result = write
            .compare_and_append_batch(&mut [&mut batch], upper, Antichain::from_elem(next), true)
            .await
            .expect("valid histogram batch bounds");
        match result {
            Ok(()) => Ok(true),
            Err(_) => {
                batch.delete().await;
                // None of these diffs remain valid after another writer commits.
                Ok(false)
            }
        }
    }
}

type PersistBatch = mz_persist_client::batch::Batch<
    mz_storage_types::sources::SourceData,
    (),
    mz_repr::Timestamp,
    i64,
>;
type GcTask = mz_ore::task::AbortOnDropHandle<
    anyhow::Result<(gc::Window, mz_persist_client::batch::ProtoBatch)>,
>;

async fn sync_current(
    cache: &mut ControlCache,
    write: &mut WriteHandle,
    metrics: &mz_persist_types::stats::PartStatsMetrics,
) -> anyhow::Result<()> {
    let upper = write
        .fetch_recent_upper()
        .await
        .as_option()
        .copied()
        .ok_or_else(|| anyhow::anyhow!("histogram shard sealed"))?;
    cache.sync_to(upper, metrics).await
}

/// A GC batch can be retimestamped only while its durable window frontier
/// remains unchanged. The acceptance cutoff has already closed the window,
/// so no new sample can change its contents during the scan.
async fn commit_gc(
    window: &gc::Window,
    batch: &mut PersistBatch,
    cache: &ControlCache,
    write: &mut WriteHandle,
) -> anyhow::Result<bool> {
    use timely::progress::Antichain;
    ensure!(
        cache.frontier(window.frontier_kind) == Some(window.start),
        "GC window changed"
    );
    // Cache progress cannot regress, including after a failed rewrite and
    // a wall-clock rollback.
    let at = cache.progress;
    let upper = Antichain::from_elem(at.step_forward());
    batch.rewrite_ts(&Antichain::from_elem(at), upper.clone())?;
    Ok(write
        .compare_and_append_batch(
            &mut [batch],
            Antichain::from_elem(cache.progress),
            upper,
            true,
        )
        .await
        .expect("valid histogram GC batch bounds")
        .is_ok())
}

pub(super) fn spawn<R>(
    mut write: WriteHandle,
    mut read_handle_fn: R,
    read_only: bool,
    now: mz_ore::now::NowFn,
    config: std::sync::Arc<ConfigSet>,
    stats_metrics: std::sync::Arc<mz_persist_types::stats::PartStatsMetrics>,
    dropped_samples: mz_ore::metrics::IntCounter,
) -> (
    HistogramSender,
    mz_ore::task::AbortOnDropHandle<()>,
    tokio::sync::oneshot::Sender<()>,
)
where
    R: FnMut() -> futures::future::BoxFuture<'static, ReadHandle> + Send + 'static,
{
    use mz_storage_client::client::{AppendOnlyUpdate, TimestamplessUpdateBuilder};
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<AppendOnlyUpdate>>(PROPOSAL_QUEUE_CAPACITY);
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel();
    let handle = mz_ore::task::spawn(|| "wallclock_histogram", async move {
        let mut gc_task: Option<GcTask> = None;
        let mut gc_ready: Option<(gc::Window, PersistBatch)> = None;
        let run = async {
            // No reader or initial upper write in read-only mode.
            if read_only {
                loop {
                    tokio::select! {
                        _ = &mut shutdown_rx => break,
                        batch = rx.recv() => { if batch.is_none() { break; } }
                    }
                }
                return Ok::<(), anyhow::Error>(());
            }
            let reader = read_handle_fn().await;
            let mut cache = ControlCache::new(&mut write, reader, now(), &stats_metrics).await?;
            let mut pending = BTreeMap::<(String, u64), Row>::new();
            let mut ticker = tokio::time::interval(Duration::from_secs(1));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut gc_retry_at = tokio::time::Instant::now();
            let mut gc_reader: Option<futures::future::BoxFuture<'static, ReadHandle>> = None;
            let mut gc_read: Option<ReadHandle> = None;
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    batch = rx.recv() => {
                        let Some(updates) = batch else { break; };
                        let policy = Policy::new(&config);
                        let cutoff = policy.cutoff(now()).max(cache.frontier("cutoff").unwrap_or(0));
                        for update in updates {
                            let (row, diff) = update.into_row();
                            assert_eq!(diff, mz_repr::Diff::ONE);
                            let d: Vec<_> = row.iter().collect();
                            let second = millis(d[1]);
                            if second / MINUTE_MS * MINUTE_MS >= cutoff {
                                let key = (d[3].unwrap_str().to_owned(), second);
                                pending.entry(key).or_insert(row);
                            }
                        }
                        // Admission never initiates a write. Coalesce all available
                        // collector batches until the next scheduled commit.
                        continue;
                    }
                    reader = async { gc_reader.as_mut().expect("guarded").await },
                        if gc_reader.is_some() => {
                        gc_reader = None;
                        gc_read = Some(reader);
                        continue;
                    }
                    result = async { gc_task.as_mut().expect("guarded").await },
                        if gc_task.is_some() => {
                        gc_task = None;
                        match result {
                            Ok((window, batch)) => {
                                let batch = write.batch_from_transmittable_batch(batch);
                                gc_ready = Some((window, batch));
                            }
                            Err(error) => {
                                tracing::warn!(%error, "histogram GC scan will retry");
                                gc_retry_at = tokio::time::Instant::now() + Duration::from_secs(1);
                            }
                        }
                        continue;
                    }
                    _ = ticker.tick() => {}
                }
                sync_current(&mut cache, &mut write, &stats_metrics).await?;
                let time = now();
                if let Some((window, mut batch)) = gc_ready.take() {
                    if cache.frontier(window.frontier_kind) != Some(window.start) {
                        batch.delete().await;
                    } else if !commit_gc(&window, &mut batch, &cache, &mut write).await? {
                        gc_ready = Some((window, batch));
                    }
                    sync_current(&mut cache, &mut write, &stats_metrics).await?;
                }
                let policy = Policy::new(&config);
                let cutoff = policy
                    .cutoff(time)
                    .max(cache.frontier("cutoff").unwrap_or(0));
                pending.retain(|(_, second), _| *second / MINUTE_MS * MINUTE_MS >= cutoff);
                let proposals: Vec<_> = pending.values().cloned().collect();
                // Empty mutations advance progress and expire receipts too.
                if cache
                    .prepare(&proposals, &policy, time)?
                    .commit(&mut write, time)
                    .await?
                {
                    pending.retain(|(_, second), _| *second > time);
                }
                sync_current(&mut cache, &mut write, &stats_metrics).await?;
                if gc_task.is_none()
                    && gc_ready.is_none()
                    && tokio::time::Instant::now() >= gc_retry_at
                {
                    if let Some(window) = cache.gc_window(&policy, time) {
                        if let Some(reader) = gc_read.take() {
                            // Acquire the hold before choosing the snapshot timestamp.
                            // Opening a reader can take longer than a heartbeat.
                            let as_of = cache.progress.step_back().expect("initialized");
                            if reader
                                .since()
                                .as_option()
                                .is_some_and(|since| *since <= as_of)
                            {
                                let builder = TimestamplessUpdateBuilder::new(&write);
                                let metrics = std::sync::Arc::clone(&stats_metrics);
                                gc_task = Some(
                                    mz_ore::task::spawn(|| "wallclock_histogram_gc", async move {
                                        gc::build(window, reader, as_of, builder, metrics).await
                                    })
                                    .abort_on_drop(),
                                );
                            } else {
                                gc_read = Some(reader);
                            }
                        } else if gc_reader.is_none() {
                            gc_reader = Some(read_handle_fn());
                        }
                    } else {
                        gc_read = None;
                        gc_reader = None;
                    }
                }
            }
            Ok(())
        };
        if let Err(error) = run.await {
            tracing::error!(%error, "histogram writer stopped");
        }
        // A graceful stop must collect a finished scan's staged parts, not
        // abort the task and abandon its transmittable batch.
        rx.close();
        if let Some(task) = gc_task {
            if let Ok((_, batch)) = task.await {
                write.batch_from_transmittable_batch(batch).delete().await;
            }
        }
        if let Some((_, batch)) = gc_ready {
            batch.delete().await;
        }
    });
    (
        HistogramSender::new(tx, dropped_samples),
        handle.abort_on_drop(),
        shutdown_tx,
    )
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod model_tests;
