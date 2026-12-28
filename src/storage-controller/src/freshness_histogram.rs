// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The writer of the freshness histogram shard.
//!
//! Several writers may share the shard, for example two `environmentd`
//! processes that sample the same objects. Every write is a compare-and-append
//! against the upper at which the writer last read the shard's control rows
//! (see [`Record`]), so a writer never acts on state another writer has
//! changed.
//!
//! One resolution, with time running left to right:
//!
//! ```text
//!             GC frontier                    watermark                 now
//!                  |                              |                      |
//!   already gone   | next GC |   closed counts    | next flush |  grace  |
//! -----------------+---------+--------------------+------------+---------+-->
//!                  |-------->|                    |----------->|
//!                   GC commit                       flush
//! ```
//!
//! The arrows show how far each commit moves its boundary. GC only
//! retracts whole expired periods. A flush closes whole seconds, leaving
//! recent samples pending to allow for delivery delays.
//!
//! Counting each object-second once works through the watermark. A flush
//! commits the samples of the seconds between the old and the new watermark
//! together with the watermark's move. Of two writers racing to flush the same
//! seconds, one loses the compare-and-append, reads the new watermark, and
//! drops the samples it covers. A writer that has just started holds the
//! watermark back, see [`plan_flush`].
//!
//! Expiration works through the per-resolution frontiers. A scan stages the
//! retractions for a window of expired periods, and the commit moves the
//! frontier across that window. A commit applies only while the frontier
//! still sits at the window's start, which makes a staged batch safe to retry
//! and impossible to apply twice.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::anyhow;
use futures::future::BoxFuture;
use mz_dyncfg::ConfigSet;
use mz_ore::now::NowFn;
use mz_ore::task::AbortOnDropHandle;
use mz_persist_client::batch::{Batch, ProtoBatch};
use mz_persist_client::read::{ListenEvent, Subscribe};
use mz_persist_types::stats::{PartStats, PartStatsMetrics};
use mz_repr::{ColumnIndex, Datum, GlobalId, Row, RowArena, Timestamp};
use mz_storage_client::client::TimestamplessUpdateBuilder;
use mz_storage_client::freshness_histogram::{
    FRESHNESS_HISTOGRAM_RAW_DESC, FreshnessHistogramSender, Observation, Record, Resolution,
    SECOND_MS,
};
use mz_storage_client::metrics::FreshnessHistogramMetrics;
use mz_storage_types::StorageDiff;
use mz_storage_types::dyncfgs::{
    FRESHNESS_HISTOGRAM_FLUSH_INTERVAL, FRESHNESS_HISTOGRAM_HOUR_RETENTION_INTERVAL,
    FRESHNESS_HISTOGRAM_MINUTE_RETENTION_INTERVAL,
};
use mz_storage_types::sources::SourceData;
use mz_storage_types::stats::RelationPartStats;
use timely::progress::Antichain;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, MissedTickBehavior};

mod gc;

type WriteHandle = mz_persist_client::write::WriteHandle<SourceData, (), Timestamp, StorageDiff>;
type ReadHandle = mz_persist_client::read::ReadHandle<SourceData, (), Timestamp, StorageDiff>;

/// The watermark scope of this writer.
///
/// Every writer samples every object, so there is one scope.
// NOTE: Writers that partition the objects between them need a scope per
// partition, and a handover protocol for an object that changes partition.
const SCOPE: &str = "";

/// How far the watermark trails the clock.
///
/// A flush closes every second up to the watermark, so a sample that reaches
/// the writer later than this is dropped. Controllers send a sample when they
/// take it, which leaves only the queue between them and the writer.
const ADMISSION_GRACE_MS: u64 = 5 * SECOND_MS;

/// How many batches of observations can wait for the writer.
///
/// Each controller sends one batch per second and the writer drains the queue
/// between commits. The capacity bounds how long a commit can stall before
/// samples are dropped: about `capacity / controllers` seconds.
const QUEUE_CAPACITY: usize = 1024;

/// The most expired periods a single scan retracts, per resolution.
const GC_MAX_PERIODS: [(Resolution, u64); 2] = [(Resolution::Minute, 60), (Resolution::Hour, 24)];

/// How often a write is tried per tick before it waits for the next one.
///
/// A lost compare-and-append reveals the current upper, so an immediate retry
/// loses again only to an append that lands while it syncs and replans. A
/// writer that waited a tick instead would lose to every writer that appends
/// once per tick, indefinitely.
const WRITE_ATTEMPTS: usize = 3;

const RESTART_BACKOFF: Duration = Duration::from_secs(10);

#[derive(Clone, Debug)]
struct Policy {
    flush_interval: Duration,
    minute_retention_ms: u64,
    hour_retention_ms: u64,
}

impl Policy {
    fn new(config: &ConfigSet) -> Self {
        let millis = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
        Self {
            flush_interval: FRESHNESS_HISTOGRAM_FLUSH_INTERVAL.get(config),
            minute_retention_ms: millis(FRESHNESS_HISTOGRAM_MINUTE_RETENTION_INTERVAL.get(config)),
            hour_retention_ms: millis(FRESHNESS_HISTOGRAM_HOUR_RETENTION_INTERVAL.get(config)),
        }
    }

    /// The first period of `resolution` that has not expired at `now`.
    fn retained_from(&self, resolution: Resolution, now: u64) -> u64 {
        let retention = match resolution {
            Resolution::Minute => self.minute_retention_ms,
            Resolution::Hour => self.hour_retention_ms,
        };
        // A period expires `retention` after its end, so the period that
        // contains `now - retention` is the oldest one still retained.
        resolution.period_start(now.saturating_sub(retention))
    }
}

/// Samples waiting for the next flush, at most one per object and second.
#[derive(Default)]
struct Pending(BTreeMap<(u64, GlobalId), Observation>);

impl Pending {
    /// Keeps the first sample of each object-second at or after `watermark`
    /// and returns how many of `observations` it did not keep for being late.
    fn admit(&mut self, observations: Vec<Observation>, watermark: u64) -> u64 {
        let mut late = 0;
        for mut observation in observations {
            let second = observation.observed_at_ms - observation.observed_at_ms % SECOND_MS;
            if second < watermark {
                late += 1;
                continue;
            }
            observation.observed_at_ms = second;
            self.0
                .entry((second, observation.object_id))
                .or_insert(observation);
        }
        late
    }

    /// Drops the samples of seconds before `watermark`.
    fn close(&mut self, watermark: u64) {
        self.0.retain(|(second, _), _| *second >= watermark);
    }
}

/// The shard's control rows, folded from a subscription.
struct Control {
    subscribe: Subscribe<SourceData, (), Timestamp, StorageDiff>,
    /// The rows are complete for all times before this.
    progress: Timestamp,
    rows: BTreeMap<Row, StorageDiff>,
}

impl Control {
    /// Folds the subscription until the rows are complete up to `upper`.
    async fn sync(&mut self, upper: Timestamp, metrics: &PartStatsMetrics) -> anyhow::Result<()> {
        while self.progress < upper {
            for event in self.subscribe.next(None).await {
                match event {
                    ListenEvent::Updates(parts) => {
                        for part in parts {
                            if !may_contain_control(part.stats().as_ref(), metrics) {
                                continue;
                            }
                            let updates = self.subscribe.fetch_batch_part(part).await;
                            for (i, ((data, ()), _, diff)) in updates.enumerate() {
                                let row = data.0.map_err(|e| anyhow!("{e}"))?;
                                let kind = row.iter().next().expect("kind").unwrap_str();
                                if Record::is_control_kind(kind) {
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
                            .ok_or_else(|| anyhow!("histogram shard is sealed"))?;
                        self.rows.retain(|_, diff| *diff != 0);
                    }
                }
            }
        }
        Ok(())
    }

    /// The control records that are present.
    ///
    /// Each lookup below takes the maximum over duplicates. A flush retracts
    /// every watermark row it supersedes, so duplicate watermarks heal on the
    /// next move. An expiration retracts one frontier row, so a duplicate
    /// frontier stays, hidden by the maximum.
    fn records(&self) -> impl Iterator<Item = Record> + '_ {
        self.rows
            .iter()
            .filter(|(_, diff)| **diff > 0)
            .filter_map(|(row, _)| Record::from_row(row))
    }

    fn watermark(&self, scope: &str) -> Option<u64> {
        self.records()
            .filter_map(|record| match record {
                Record::Watermark {
                    scope: s,
                    closed_before_ms,
                } if s == scope => Some(closed_before_ms),
                _ => None,
            })
            .max()
    }

    /// A time before which no scope accepts samples, if any scope exists.
    fn min_watermark(&self) -> Option<u64> {
        let mut scopes = BTreeMap::<String, u64>::new();
        for record in self.records() {
            if let Record::Watermark {
                scope,
                closed_before_ms,
            } = record
            {
                let watermark = scopes.entry(scope).or_default();
                *watermark = (*watermark).max(closed_before_ms);
            }
        }
        scopes.into_values().min()
    }

    fn frontier(&self, resolution: Resolution) -> Option<u64> {
        self.records()
            .filter_map(|record| match record {
                Record::Frontier {
                    resolution: r,
                    start_ms,
                } if r == resolution => Some(start_ms),
                _ => None,
            })
            .max()
    }

    /// Retracts every present or over-retracted row that `superseded` selects.
    fn retract(
        &self,
        updates: &mut BTreeMap<Row, StorageDiff>,
        superseded: impl Fn(&Record) -> bool,
    ) {
        for (row, diff) in &self.rows {
            if Record::from_row(row).is_some_and(|record| superseded(&record)) {
                *updates.entry(row.clone()).or_default() -= diff;
            }
        }
    }
}

/// Whether a part can contain control rows, judging by its statistics.
fn may_contain_control(stats: Option<&PartStats>, metrics: &PartStatsMetrics) -> bool {
    let Some(stats) = stats else {
        return true;
    };
    let stats = RelationPartStats::new(
        "freshness histogram",
        metrics,
        &FRESHNESS_HISTOGRAM_RAW_DESC,
        stats,
    );
    if stats.err_count().is_none_or(|count| count > 0) {
        return true;
    }
    let arena = RowArena::new();
    let kind = stats.col_stats(&ColumnIndex::from_raw(0), &arena);
    Record::control_kinds().any(|name| kind.may_contain(Datum::String(name)))
}

/// The updates of one flush, planned against a fixed control state.
struct Flush {
    updates: Vec<(Row, StorageDiff)>,
    /// Whether the watermark stays put because this writer cannot vouch for
    /// the seconds it would close.
    held_back: bool,
}

/// Plans the flush of `pending` at `now`, for a writer that has every sample
/// of the seconds from `collecting_from` on.
///
/// Advances the watermark even without samples: expiration cannot pass the
/// watermark, and must keep going while sampling is disabled.
fn plan_flush(
    control: &Control,
    pending: &Pending,
    policy: &Policy,
    now: u64,
    collecting_from: u64,
) -> Flush {
    let mut updates = BTreeMap::<Row, StorageDiff>::new();

    let old = control.watermark(SCOPE);
    // Moving the watermark closes the seconds it crosses for every writer. A
    // writer that started after the watermark lacks samples that a longer
    // running writer still holds, so it waits for that writer to move the
    // watermark past its start. After two flush intervals plus the grace,
    // assume no other writer is making progress. Advancing the watermark
    // can discard samples held by a slower writer, but avoids waiting forever.
    let flush_interval_ms = u64::try_from(policy.flush_interval.as_millis()).unwrap_or(u64::MAX);
    let alone_at = collecting_from
        .saturating_add(ADMISSION_GRACE_MS)
        .saturating_add(flush_interval_ms.saturating_mul(2));
    let held_back = !old.is_some_and(|old| old >= collecting_from) && now < alone_at;
    let target = now.saturating_sub(ADMISSION_GRACE_MS);
    let target = target - target % SECOND_MS;
    // The watermark never regresses, including when the clock does.
    let watermark = match old {
        _ if held_back => old,
        Some(old) => Some(old.max(target)),
        None => Some(target),
    };
    if let Some(watermark) = watermark.filter(|watermark| old != Some(*watermark)) {
        control.retract(
            &mut updates,
            |record| matches!(record, Record::Watermark { scope, .. } if scope == SCOPE),
        );
        let record = Record::Watermark {
            scope: SCOPE.to_owned(),
            closed_before_ms: watermark,
        };
        *updates.entry(record.to_row()).or_default() += 1;
    }

    let mut frontiers = BTreeMap::new();
    for resolution in Resolution::ALL {
        let frontier = control.frontier(resolution).unwrap_or_else(|| {
            let start_ms = policy.retained_from(resolution, now);
            let record = Record::Frontier {
                resolution,
                start_ms,
            };
            *updates.entry(record.to_row()).or_default() += 1;
            start_ms
        });
        frontiers.insert(resolution, frontier);
    }

    let open = old.unwrap_or(0)..watermark.unwrap_or(0);
    for ((second, _), observation) in &pending.0 {
        if !open.contains(second) {
            continue;
        }
        for resolution in Resolution::ALL {
            let period_start = resolution.period_start(*second);
            if period_start < frontiers[&resolution] {
                continue;
            }
            let record = Record::count(resolution, observation, period_start);
            *updates.entry(record.to_row()).or_default() += 1;
        }
    }

    Flush {
        updates: updates.into_iter().filter(|(_, diff)| *diff != 0).collect(),
        held_back,
    }
}

enum GcCommit {
    Committed,
    /// Another writer moved the frontier. The batch must be deleted.
    Superseded,
    /// Other writers moved the upper on every attempt. The batch is still
    /// valid and can be retried.
    Retry,
}

/// A handle on the shard that tracks its upper and control rows.
struct Writer<'a> {
    write: &'a mut WriteHandle,
    control: Control,
    /// The shard's upper as far as this writer knows. It learns of another
    /// writer's appends when they make its compare-and-append fail.
    upper: Timestamp,
    /// The first second from which this writer has received every sample.
    collecting_from: u64,
    stats_metrics: Arc<PartStatsMetrics>,
}

impl<'a> Writer<'a> {
    async fn open(
        write: &'a mut WriteHandle,
        read: ReadHandle,
        now: u64,
        stats_metrics: Arc<PartStatsMetrics>,
    ) -> anyhow::Result<Self> {
        // A fresh shard has no readable time. Append once before subscribing,
        // or the subscription waits for a write this task has yet to make.
        let mut upper = sealed(write.fetch_recent_upper().await.as_option().copied())?;
        loop {
            match append(write, Vec::new(), upper, now).await? {
                Ok(next) => {
                    upper = next;
                    break;
                }
                Err(current) => upper = current,
            }
        }
        let since = read.since().clone();
        let subscribe = read
            .subscribe(since)
            .await
            .map_err(|since| anyhow!("histogram shard unreadable at its own since: {since:?}"))?;
        let mut writer = Self {
            write,
            control: Control {
                subscribe,
                progress: Timestamp::MIN,
                rows: BTreeMap::new(),
            },
            upper,
            collecting_from: now.next_multiple_of(SECOND_MS),
            stats_metrics,
        };
        writer.sync().await?;
        Ok(writer)
    }

    /// Brings the control rows up to date with the known upper.
    async fn sync(&mut self) -> anyhow::Result<()> {
        self.control.sync(self.upper, &self.stats_metrics).await?;
        self.upper = self.upper.max(self.control.progress);
        Ok(())
    }

    /// Advances the upper to `now` so that the shard stays readable at recent
    /// times. Losing to another writer is fine, because then it advanced.
    async fn heartbeat(&mut self, now: u64) -> anyhow::Result<()> {
        self.upper = match append(self.write, Vec::new(), self.upper, now).await? {
            Ok(next) => next,
            Err(current) => current,
        };
        Ok(())
    }

    /// Commits the samples in `pending` that the watermark can move across.
    ///
    /// Returns whether the flush is done. If not, either other writers won
    /// every attempt or the watermark is held back, and the caller retries
    /// with the same `pending` on its next tick.
    async fn flush(
        &mut self,
        pending: &mut Pending,
        policy: &Policy,
        now: u64,
    ) -> anyhow::Result<bool> {
        for _ in 0..WRITE_ATTEMPTS {
            self.sync().await?;
            // Bounds `pending` for a writer whose samples others commit.
            pending.close(self.control.watermark(SCOPE).unwrap_or(0));
            let flush = plan_flush(&self.control, pending, policy, now, self.collecting_from);
            match append(self.write, flush.updates, self.upper, now).await? {
                Ok(next) => {
                    self.upper = next;
                    // Admission checks samples against the watermark just written.
                    self.sync().await?;
                    pending.close(self.control.watermark(SCOPE).unwrap_or(0));
                    return Ok(!flush.held_back);
                }
                Err(current) => self.upper = current,
            }
        }
        Ok(false)
    }

    /// The next window of expired periods, if the control rows are in sync.
    ///
    /// The window ends at or before every watermark. Samples are accepted
    /// only at or after their scope's watermark, so no count can be added to
    /// the window once it is chosen.
    ///
    /// Returns `None` if control rows are missing or neither resolution has
    /// a complete, closed period to expire. Increasing retention can put the
    /// cutoff behind a frontier. That resolution waits until the cutoff
    /// passes the frontier again.
    // NOTE: A new scope must not reopen an existing GC window. Its watermark
    // must respect every frontier and any scan already in flight.
    fn gc_window(&self, policy: &Policy, now: u64) -> Option<gc::Window> {
        let watermark = self.control.min_watermark()?;
        for (resolution, max_periods) in GC_MAX_PERIODS {
            let start = self.control.frontier(resolution)?;
            let target = policy
                .retained_from(resolution, now)
                .min(resolution.period_start(watermark));
            let end = target.min(start.saturating_add(max_periods * resolution.width_ms()));
            if end > start {
                return Some(gc::Window {
                    resolution,
                    start,
                    end,
                });
            }
        }
        None
    }

    /// The latest time at which a scan sees the state [`Self::gc_window`]
    /// chose its window from.
    ///
    /// The shard stays readable at this time until the next sync: the
    /// subscription's reader holds its since one batch behind its progress.
    /// A scan that opens its reader later than that fails and is retried.
    fn gc_as_of(&self) -> Timestamp {
        self.upper
            .step_back()
            .expect("upper is past the initial append")
    }

    /// Commits the retractions staged by [`gc::build`] for `window`.
    async fn commit_gc(
        &mut self,
        window: &gc::Window,
        batch: &mut Batch<SourceData, (), Timestamp, StorageDiff>,
    ) -> anyhow::Result<GcCommit> {
        for _ in 0..WRITE_ATTEMPTS {
            self.sync().await?;
            if self.control.frontier(window.resolution) != Some(window.start) {
                return Ok(GcCommit::Superseded);
            }
            let at = Antichain::from_elem(self.upper);
            let next = Antichain::from_elem(self.upper.step_forward());
            batch
                .rewrite_ts(&at, next.clone())
                .map_err(|e| anyhow!("cannot move histogram GC batch to {at:?}: {e}"))?;
            let result = self
                .write
                .compare_and_append_batch(&mut [&mut *batch], at, next, true)
                .await
                .expect("valid histogram GC batch bounds");
            match result {
                Ok(()) => {
                    self.upper = self.upper.step_forward();
                    return Ok(GcCommit::Committed);
                }
                Err(mismatch) => self.upper = sealed(mismatch.current.into_option())?,
            }
        }
        Ok(GcCommit::Retry)
    }
}

fn sealed(upper: Option<Timestamp>) -> anyhow::Result<Timestamp> {
    upper.ok_or_else(|| anyhow!("histogram shard is sealed"))
}

/// Appends `updates` if the shard's upper is `expected`.
///
/// Returns the new upper, or the actual upper if it was not `expected`.
async fn append(
    write: &mut WriteHandle,
    updates: Vec<(Row, StorageDiff)>,
    expected: Timestamp,
    now: u64,
) -> anyhow::Result<Result<Timestamp, Timestamp>> {
    let at = expected.max(Timestamp::from(now));
    let next = at.step_forward();
    let lower = Antichain::from_elem(expected);
    let upper = Antichain::from_elem(next);
    let mut builder = write.builder(lower.clone());
    for (i, (row, diff)) in updates.into_iter().enumerate() {
        if i % 1024 == 0 {
            tokio::task::yield_now().await;
        }
        builder
            .add(&SourceData(Ok(row)), &(), &at, &diff)
            .await
            .expect("valid histogram batch bounds");
    }
    let mut batch = builder
        .finish(upper.clone())
        .await
        .expect("valid histogram batch bounds");
    let result = write
        .compare_and_append_batch(&mut [&mut batch], lower, upper, true)
        .await
        .expect("valid histogram batch bounds");
    match result {
        Ok(()) => Ok(Ok(next)),
        Err(mismatch) => {
            batch.delete().await;
            Ok(Err(sealed(mismatch.current.into_option())?))
        }
    }
}

type GcTask = AbortOnDropHandle<anyhow::Result<ProtoBatch>>;

/// An expiration scan, from choosing its window to committing its batch.
#[derive(Default)]
enum Gc {
    /// No outstanding window. A failed scan leaves us here during backoff.
    #[default]
    Idle,
    /// The background task is building retractions for this window.
    Scanning(gc::Window, GcTask),
    /// The batch is ready to commit or retry against a newer upper.
    Staged(gc::Window, Batch<SourceData, (), Timestamp, StorageDiff>),
}

impl Gc {
    /// Wait for a running scan and stage its batch. On failure return to idle.
    /// Pending if there is no scan. Safe to cancel in the writer's select.
    async fn stage(&mut self, write: &WriteHandle) -> anyhow::Result<()> {
        let Gc::Scanning(window, task) = self else {
            return std::future::pending().await;
        };
        match task.await {
            Ok(batch) => {
                *self = Gc::Staged(*window, write.batch_from_transmittable_batch(batch));
                Ok(())
            }
            Err(error) => {
                *self = Gc::Idle;
                Err(error)
            }
        }
    }

    /// Try a staged batch once per writer tick. Keep it staged on contention.
    async fn commit_staged(&mut self, writer: &mut Writer<'_>) -> anyhow::Result<()> {
        // Borrow the state first. Taking it unconditionally would drop
        // the task handle and abort any scan that spans a tick.
        let Gc::Staged(window, batch) = self else {
            return Ok(());
        };
        match writer.commit_gc(window, batch).await? {
            GcCommit::Retry => {}
            GcCommit::Committed => *self = Gc::Idle,
            GcCommit::Superseded => {
                std::mem::replace(self, Gc::Idle)
                    .abandon(writer.write)
                    .await;
            }
        }
        Ok(())
    }

    /// Deletes whatever the scan has written so far.
    async fn abandon(self, write: &WriteHandle) {
        match self {
            Gc::Idle => {}
            // A finished scan has written parts that only its batch refers to.
            Gc::Scanning(_, task) => {
                if let Ok(batch) = task.await {
                    write.batch_from_transmittable_batch(batch).delete().await;
                }
            }
            Gc::Staged(_, batch) => batch.delete().await,
        }
    }
}

/// What the writer task keeps across restarts of [`Task::run`].
struct Task<R> {
    read_handle_fn: R,
    rx: mpsc::Receiver<Vec<Observation>>,
    shutdown_rx: oneshot::Receiver<()>,
    pending: Pending,
    now: NowFn,
    config: Arc<ConfigSet>,
    metrics: FreshnessHistogramMetrics,
}

impl<R> Task<R>
where
    R: FnMut() -> BoxFuture<'static, ReadHandle> + Send + 'static,
{
    /// Runs the writer until shutdown, or returns its first error.
    async fn run(&mut self, write: &mut WriteHandle) -> anyhow::Result<()> {
        let read = (self.read_handle_fn)().await;
        let stats_metrics = Arc::clone(&self.metrics.part_stats);
        let mut writer = Writer::open(write, read, (self.now)(), stats_metrics).await?;
        let mut gc = Gc::Idle;
        let result = self.drive(&mut writer, &mut gc).await;
        gc.abandon(writer.write).await;
        result
    }

    async fn drive(&mut self, writer: &mut Writer<'_>, gc: &mut Gc) -> anyhow::Result<()> {
        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut last_flush: Option<Instant> = None;
        let mut gc_retry_at = Instant::now();
        loop {
            tokio::select! {
                _ = &mut self.shutdown_rx => return Ok(()),
                batch = self.rx.recv() => {
                    let Some(observations) = batch else { return Ok(()) };
                    let watermark = writer.control.watermark(SCOPE).unwrap_or(0);
                    let late = self.pending.admit(observations, watermark);
                    self.metrics.dropped_late.inc_by(late);
                    continue;
                }
                result = gc.stage(writer.write) => {
                    if let Err(error) = result {
                        tracing::warn!(%error, "freshness histogram GC scan will retry");
                        gc_retry_at = Instant::now() + RESTART_BACKOFF;
                    }
                    continue;
                }
                _ = ticker.tick() => {}
            }

            let policy = Policy::new(&self.config);
            let now = (self.now)();

            // Only ticks write to Persist. An unfinished scan need not
            // delay a flush or the heartbeat that keeps the shard readable.
            gc.commit_staged(writer).await?;

            let flush_due = last_flush.is_none_or(|last| last.elapsed() >= policy.flush_interval);
            if flush_due {
                if writer.flush(&mut self.pending, &policy, now).await? {
                    last_flush = Some(Instant::now());
                }
            } else {
                writer.heartbeat(now).await?;
            }

            // Once idle and past any backoff, choose the next expired
            // window from the control rows after this tick's writes.
            if matches!(gc, Gc::Idle) && Instant::now() >= gc_retry_at {
                writer.sync().await?;
                if let Some(window) = writer.gc_window(&policy, now) {
                    let as_of = writer.gc_as_of();
                    let read = (self.read_handle_fn)();
                    let builder = TimestamplessUpdateBuilder::new(writer.write);
                    let metrics = Arc::clone(&writer.stats_metrics);
                    let task = mz_ore::task::spawn(|| "freshness_histogram_gc", async move {
                        gc::build(window, read.await, as_of, builder, metrics).await
                    });
                    *gc = Gc::Scanning(window, task.abort_on_drop());
                }
            }
        }
    }

    /// Discards incoming samples until `until`, or forever without one.
    /// Returns whether the task should shut down.
    async fn drain(&mut self, until: Option<Instant>) -> bool {
        let deadline = async {
            match until {
                Some(until) => tokio::time::sleep_until(until).await,
                None => std::future::pending().await,
            }
        };
        tokio::pin!(deadline);
        loop {
            tokio::select! {
                _ = &mut self.shutdown_rx => return true,
                batch = self.rx.recv() => {
                    let Some(observations) = batch else { return true };
                    let count = u64::try_from(observations.len()).expect("count fits");
                    self.metrics.dropped_overload.inc_by(count);
                }
                _ = &mut deadline => return false,
            }
        }
    }
}

/// Spawns the writer task for the histogram shard.
///
/// In read-only mode the task writes nothing, not even to advance the upper,
/// and discards the samples it is sent.
///
/// The task restarts itself after an error. All of its state is in the shard
/// and every write is a compare-and-append, so a restart only loses the
/// samples that arrive while it backs off.
pub(super) fn spawn<R>(
    mut write: WriteHandle,
    read_handle_fn: R,
    read_only: bool,
    now: NowFn,
    config: Arc<ConfigSet>,
    metrics: FreshnessHistogramMetrics,
) -> (
    FreshnessHistogramSender,
    AbortOnDropHandle<()>,
    oneshot::Sender<()>,
)
where
    R: FnMut() -> BoxFuture<'static, ReadHandle> + Send + 'static,
{
    let (tx, rx) = mpsc::channel(QUEUE_CAPACITY);
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let sender = FreshnessHistogramSender::new(tx, metrics.dropped_overload.clone());
    let mut task = Task {
        read_handle_fn,
        rx,
        shutdown_rx,
        pending: Pending::default(),
        now,
        config,
        metrics,
    };
    let handle = mz_ore::task::spawn(|| "freshness_histogram", async move {
        if read_only {
            task.drain(None).await;
            return;
        }
        while let Err(error) = task.run(&mut write).await {
            tracing::error!(%error, "freshness histogram writer restarts after an error");
            task.metrics.writer_restarts.inc();
            // Another writer can move the watermark during the backoff, past
            // samples this one would otherwise keep.
            task.pending = Pending::default();
            if task.drain(Some(Instant::now() + RESTART_BACKOFF)).await {
                return;
            }
        }
    });
    (sender, handle.abort_on_drop(), shutdown_tx)
}

#[cfg(test)]
mod tests;
