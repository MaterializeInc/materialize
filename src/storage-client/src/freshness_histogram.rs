// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Freshness histogram observations, buckets, and the persisted row format.
//!
//! The histogram shard holds two kinds of rows. Count rows are the histogram
//! itself, with the count carried in the update diff. Control rows are the
//! writer's durable state. They live in the same shard so that a single
//! compare-and-append can commit counts and the state that deduplicates them.
//! [`Record`] is the only place that knows how either is laid out in
//! [`FRESHNESS_HISTOGRAM_RAW_DESC`].

use mz_ore::now::NowFn;
use std::collections::BTreeMap;
use std::sync::LazyLock;
use std::time::Duration;

use mz_ore::metrics::IntCounter;
use mz_repr::{Datum, GlobalId, RelationDesc, Row, SqlScalarType, Timestamp};
use rand::{RngExt, rngs::SmallRng};
use timely::progress::Antichain;
use tokio::sync::mpsc;

pub const SECOND_MS: u64 = 1_000;
pub const MINUTE_MS: u64 = 60 * SECOND_MS;
pub const HOUR_MS: u64 = 60 * MINUTE_MS;
pub const DAY_MS: u64 = 24 * HOUR_MS;

/// Samples at a uniformly random millisecond in each UTC second. A fixed
/// interval can repeatedly observe the same phase of a source's progress.
#[derive(Debug)]
pub struct FreshnessSampler {
    rng: SmallRng,
    next_ms: Option<u64>,
    scheduled: Option<u64>,
}

impl Default for FreshnessSampler {
    fn default() -> Self {
        Self {
            rng: rand::make_rng(),
            next_ms: None,
            scheduled: None,
        }
    }
}

impl FreshnessSampler {
    /// Wait for a sample. Cancellation must not redraw the offset when
    /// another controller event wins the select.
    pub async fn ready(&mut self, now: &NowFn) {
        let mut sample_time =
            |second: u64| second * SECOND_MS + self.rng.random_range(0..SECOND_MS);
        while self.scheduled.is_none() {
            let now_ms = now();
            let second = now_ms / SECOND_MS;
            let target = *self.next_ms.get_or_insert_with(|| sample_time(second));
            let target_second = target / SECOND_MS;
            if target_second < second || target_second > second + 1 {
                // Missed the second or the wall clock moved backwards.
                self.next_ms = Some(sample_time(second));
            } else if now_ms >= target {
                self.scheduled = Some(second);
                self.next_ms = Some(sample_time(second + 1));
            } else {
                tokio::time::sleep(Duration::from_millis(target - now_ms)).await;
            }
        }
    }

    /// Take the scheduled UTC second. Discard the request if it has
    /// expired by the time the frontiers are read.
    pub fn take_scheduled(&mut self) -> Option<u64> {
        self.scheduled.take()
    }
}

/// The schema of `mz_internal.mz_freshness_histogram_raw`.
///
/// Control rows reuse the count columns, see [`Record`].
pub static FRESHNESS_HISTOGRAM_RAW_DESC: LazyLock<RelationDesc> = LazyLock::new(|| {
    RelationDesc::builder()
        .with_column("kind", SqlScalarType::String.nullable(false))
        .with_column(
            "period_start",
            SqlScalarType::TimestampTz { precision: None }.nullable(false),
        )
        .with_column(
            "period_end",
            SqlScalarType::TimestampTz { precision: None }.nullable(false),
        )
        .with_column("object_id", SqlScalarType::String.nullable(false))
        .with_column("lower_bound_ms", SqlScalarType::UInt64.nullable(true))
        .with_column("upper_bound_ms", SqlScalarType::UInt64.nullable(true))
        .with_column("labels", SqlScalarType::Jsonb.nullable(false))
        .finish()
});

/// One sample of an object's wallclock lag.
#[derive(Clone, Debug)]
pub struct Observation {
    pub object_id: GlobalId,
    /// When the sample was taken, in Unix epoch milliseconds.
    pub observed_at_ms: u64,
    /// `None` if the object was unreadable.
    pub lag_ms: Option<u64>,
    pub labels: BTreeMap<&'static str, String>,
}

/// Lag at the observation time. A completed collection has zero lag.
pub fn frontier_lag_ms(now_ms: u64, frontier: &Antichain<Timestamp>) -> u64 {
    frontier
        .as_option()
        .map_or(0, |ts| mz_cluster_client::wallclock_lag_ms(now_ms, ts))
}

/// Bucket widths below one second, as `(range start, width)` in milliseconds,
/// ascending. A range ends where the next one starts, the last one at 1s.
///
/// Halving below 1s the way buckets double above it would need fractional
/// milliseconds, so these are round steps that keep every bucket at most an
/// eighth as wide as its lower bound.
const SUBSECOND_BUCKETS: [(u64, u64); 7] = [
    (0, 10),
    (10, 1),
    (20, 2),
    (50, 5),
    (100, 10),
    (200, 25),
    (500, 50),
];

/// Returns the `[lower, upper)` millisecond bucket containing `lag_ms`.
///
/// From 1s on, every doubling of the lag is split into 8 buckets of equal
/// width: 125ms wide from 1s to 2s, 250ms wide from 2s to 4s, and so on. That
/// makes 1s, 2s, 5s, 10s, 30s, 60s, and 2min bucket bounds. Below 1s the
/// widths are round numbers of milliseconds, and lags below 10ms share one
/// bucket. From 10ms on, a bucket is at most an eighth as wide as its lower
/// bound.
pub fn bucket_bounds(lag_ms: u64) -> (u64, u64) {
    let (start_ms, width_ms) = if lag_ms < SECOND_MS {
        *SUBSECOND_BUCKETS
            .iter()
            .rfind(|(start_ms, _)| *start_ms <= lag_ms)
            .expect("ranges start_ms at zero")
    } else {
        let doubling = (lag_ms / SECOND_MS).ilog2();
        (SECOND_MS << doubling, (SECOND_MS / 8) << doubling)
    };
    let lower = lag_ms - (lag_ms - start_ms) % width_ms;
    // Saturates only for lags within one bucket of `u64::MAX` milliseconds.
    (lower, lower.saturating_add(width_ms))
}

/// A period width at which counts are kept.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Resolution {
    Minute,
    Hour,
}

impl Resolution {
    pub const ALL: [Resolution; 2] = [Resolution::Minute, Resolution::Hour];

    pub fn width_ms(self) -> u64 {
        match self {
            Resolution::Minute => MINUTE_MS,
            Resolution::Hour => HOUR_MS,
        }
    }

    /// The start of the period containing `ms`.
    pub fn period_start(self, ms: u64) -> u64 {
        ms - ms % self.width_ms()
    }

    /// The `kind` of this resolution's count rows.
    pub fn count_kind(self) -> &'static str {
        match self {
            Resolution::Minute => "minute",
            Resolution::Hour => "hour",
        }
    }

    /// The `kind` of this resolution's [`Record::Frontier`] row.
    pub fn frontier_kind(self) -> &'static str {
        match self {
            Resolution::Minute => "minute_frontier",
            Resolution::Hour => "hour_frontier",
        }
    }
}

const WATERMARK_KIND: &str = "watermark";

/// A decoded row of the histogram shard.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Record {
    /// One accepted observation. The shard consolidates equal rows, so the
    /// number of observations in a bucket is the row's multiplicity.
    Count {
        resolution: Resolution,
        period_start_ms: u64,
        object_id: String,
        /// `None` if the object was unreadable.
        bounds: Option<(u64, u64)>,
        labels: BTreeMap<String, String>,
    },
    /// Observations taken before `closed_before_ms` are no longer accepted
    /// from writers of `scope`.
    ///
    /// A scope names a set of objects that one group of interchangeable
    /// writers samples. Writers of the same scope deduplicate against each
    /// other through this row. Writers of different scopes do not interact.
    ///
    /// Encoded with the time in both period columns and the scope in
    /// `object_id`.
    Watermark {
        scope: String,
        closed_before_ms: u64,
    },
    /// Count rows of `resolution` with a period starting before `start_ms`
    /// have been retracted, and none may be added.
    ///
    /// Encoded with the time in both period columns.
    Frontier {
        resolution: Resolution,
        start_ms: u64,
    },
}

impl Record {
    pub fn count(
        resolution: Resolution,
        observation: &Observation,
        period_start_ms: u64,
    ) -> Record {
        Record::Count {
            resolution,
            period_start_ms,
            object_id: observation.object_id.to_string(),
            bounds: observation.lag_ms.map(bucket_bounds),
            labels: observation
                .labels
                .iter()
                .map(|(key, value)| ((*key).to_owned(), value.clone()))
                .collect(),
        }
    }

    /// Panics if a time cannot be represented as a SQL timestamp.
    pub fn to_row(&self) -> Row {
        let timestamp = |ms: u64| {
            Datum::TimestampTz(
                mz_ore::now::to_datetime(ms)
                    .try_into()
                    .expect("timestamp must fit"),
            )
        };
        let no_labels = BTreeMap::new();
        let (kind, start, end, object_id, bounds, labels) = match self {
            Record::Count {
                resolution,
                period_start_ms,
                object_id,
                bounds,
                labels,
            } => (
                resolution.count_kind(),
                *period_start_ms,
                period_start_ms + resolution.width_ms(),
                object_id.as_str(),
                *bounds,
                labels,
            ),
            Record::Watermark {
                scope,
                closed_before_ms,
            } => (
                WATERMARK_KIND,
                *closed_before_ms,
                *closed_before_ms,
                scope.as_str(),
                None,
                &no_labels,
            ),
            Record::Frontier {
                resolution,
                start_ms,
            } => (
                resolution.frontier_kind(),
                *start_ms,
                *start_ms,
                "",
                None,
                &no_labels,
            ),
        };
        let bound = |bound: Option<u64>| bound.map_or(Datum::Null, Datum::UInt64);
        let mut row = Row::default();
        let mut packer = row.packer();
        packer.extend([
            Datum::String(kind),
            timestamp(start),
            timestamp(end),
            Datum::String(object_id),
            bound(bounds.map(|(lower, _)| lower)),
            bound(bounds.map(|(_, upper)| upper)),
        ]);
        packer.push_dict(
            labels
                .iter()
                .map(|(key, value)| (key.as_str(), Datum::String(value))),
        );
        row
    }

    /// Decodes a row of the histogram shard.
    ///
    /// Returns `None` for a `kind` this version does not know, so that a
    /// writer can share the shard with one that adds kinds.
    pub fn from_row(row: &Row) -> Option<Record> {
        let mut datums = row.iter();
        let mut next = || datums.next().expect("row matches the histogram schema");
        let kind = next().unwrap_str();
        let start = Self::millis(next());
        let _end = next();
        let object_id = next().unwrap_str();
        let resolution = |kind_of: fn(Resolution) -> &'static str| {
            Resolution::ALL
                .into_iter()
                .find(|resolution| kind_of(*resolution) == kind)
        };
        if kind == WATERMARK_KIND {
            return Some(Record::Watermark {
                scope: object_id.to_owned(),
                closed_before_ms: start,
            });
        }
        if let Some(resolution) = resolution(Resolution::frontier_kind) {
            return Some(Record::Frontier {
                resolution,
                start_ms: start,
            });
        }
        let resolution = resolution(Resolution::count_kind)?;
        let bound = |datum: Datum| (!datum.is_null()).then(|| datum.unwrap_uint64());
        let bounds = bound(next()).zip(bound(next()));
        let labels = next()
            .unwrap_map()
            .iter()
            .map(|(key, value)| (key.to_owned(), value.unwrap_str().to_owned()))
            .collect();
        Some(Record::Count {
            resolution,
            period_start_ms: start,
            object_id: object_id.to_owned(),
            bounds,
            labels,
        })
    }

    /// Whether `row` is a [`Record::Count`] of `resolution`, and if so, the
    /// start of its period. Cheaper than [`Record::from_row`].
    pub fn count_period_start(row: &Row, resolution: Resolution) -> Option<u64> {
        let mut datums = row.iter();
        (datums.next()?.unwrap_str() == resolution.count_kind())
            .then(|| Self::millis(datums.next().expect("period_start")))
    }

    /// Whether a row of this `kind` is writer state, as opposed to a count.
    pub fn is_control_kind(kind: &str) -> bool {
        Self::control_kinds().any(|control| control == kind)
    }

    /// Every `kind` that holds writer state.
    pub fn control_kinds() -> impl Iterator<Item = &'static str> {
        std::iter::once(WATERMARK_KIND).chain(Resolution::ALL.map(Resolution::frontier_kind))
    }

    fn millis(datum: Datum<'_>) -> u64 {
        u64::try_from(datum.unwrap_timestamptz().timestamp_millis())
            .expect("histogram timestamps are not before the Unix epoch")
    }
}

/// The sending half of the queue that feeds the histogram writer.
#[derive(Clone, Debug)]
pub struct FreshnessHistogramSender {
    tx: mpsc::Sender<Vec<Observation>>,
    dropped: IntCounter,
}

impl FreshnessHistogramSender {
    pub fn new(tx: mpsc::Sender<Vec<Observation>>, dropped: IntCounter) -> Self {
        Self { tx, dropped }
    }

    /// Hands observations to the writer without waiting for it.
    ///
    /// Sampling is best effort. If the queue is full or closed, the
    /// observations are dropped and counted.
    pub fn send(&self, observations: Vec<Observation>) {
        if observations.is_empty() {
            return;
        }
        if let Err(error) = self.tx.try_send(observations) {
            let count = u64::try_from(error.into_inner().len()).expect("count fits");
            self.dropped.inc_by(count);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;
    use rand::SeedableRng;

    #[mz_ore::test(tokio::test)]
    async fn samples_all_phases_of_a_periodic_frontier() {
        let mut sampler = FreshnessSampler {
            rng: SmallRng::seed_from_u64(42),
            ..Default::default()
        };
        let mut quarters = [0; 4];
        // Prime the next deadline, then simulate waking exactly on time.
        sampler.ready(&(|| 999).into()).await;
        assert_eq!(sampler.take_scheduled(), Some(0));
        for second in 1..=10_000 {
            let at = sampler.next_ms.unwrap();
            assert_eq!(at / SECOND_MS, second);
            sampler.ready(&(move || at).into()).await;
            assert_eq!(sampler.take_scheduled(), Some(second));
            let frontier = Antichain::from_elem(Timestamp::new(second * SECOND_MS));
            let lag = frontier_lag_ms(at, &frontier);
            quarters[usize::try_from(lag / 250).unwrap()] += 1;
        }
        for count in quarters {
            assert!((2250..2750).contains(&count), "{quarters:?}");
        }
    }

    #[mz_ore::test(tokio::test)]
    async fn cancelled_wait_keeps_deadline_and_clock_jumps_skip_missed_samples() {
        let mut sampler = FreshnessSampler {
            next_ms: Some(1_500),
            ..Default::default()
        };
        assert!(sampler.ready(&(|| 1_499).into()).now_or_never().is_none());
        assert!(sampler.ready(&(|| 1_500).into()).now_or_never().is_some());
        assert_eq!(sampler.take_scheduled(), Some(1));
        assert!(sampler.ready(&(|| 1_999).into()).now_or_never().is_none());
        for now in [9_999, 3_999] {
            sampler.ready(&(move || now).into()).await;
            assert_eq!(sampler.take_scheduled(), Some(now / SECOND_MS));
        }
    }

    #[mz_ore::test]
    fn freshness_preserves_milliseconds_while_legacy_lag_rounds_up() {
        let legacy = mz_cluster_client::WallclockLagFn::new((|| 10_000).into());
        for lag in [120, 4_999] {
            let ts = Timestamp::new(10_000 - lag);
            assert_eq!(frontier_lag_ms(10_000, &Antichain::from_elem(ts)), lag);
            assert_eq!(legacy(ts).as_secs(), lag.div_ceil(1_000));
        }
    }

    #[mz_ore::test]
    fn round_thresholds_are_bucket_bounds() {
        for (lag, expected) in [
            (0, (0, 10)),
            (9, (0, 10)),
            (10, (10, 11)),
            (49, (48, 50)),
            (100, (100, 110)),
            (249, (225, 250)),
            (250, (250, 275)),
            (500, (500, 550)),
            (999, (950, 1_000)),
            (1_000, (1_000, 1_125)),
            (1_999, (1_875, 2_000)),
            (5_000, (5_000, 5_500)),
            (10_000, (10_000, 11_000)),
            (30_000, (30_000, 32_000)),
            (60_000, (60_000, 64_000)),
            (120_000, (120_000, 128_000)),
            (300_000, (288_000, 320_000)),
        ] {
            assert_eq!(bucket_bounds(lag), expected, "lag {lag}");
        }
    }

    #[mz_ore::test]
    fn buckets_are_contiguous_and_narrow() {
        let mut lower = 0;
        let mut since_doubling = 0;
        while lower < 10 * DAY_MS {
            let (actual_lower, upper) = bucket_bounds(lower);
            assert_eq!(actual_lower, lower);
            assert!(upper > lower);
            assert_eq!(bucket_bounds(upper - 1), (lower, upper));
            if lower >= 10 {
                assert!(
                    (upper - lower) * 8 <= lower,
                    "bucket at {lower} is too wide"
                );
            }
            if lower >= SECOND_MS {
                let doubling = (lower / SECOND_MS).is_power_of_two() && lower % SECOND_MS == 0;
                if doubling && lower > SECOND_MS {
                    assert_eq!(since_doubling, 8, "buckets below {lower}");
                }
                if doubling {
                    since_doubling = 0;
                }
                since_doubling += 1;
            }
            lower = upper;
        }
        assert_eq!(bucket_bounds(u64::MAX).1, u64::MAX);
    }

    #[mz_ore::test]
    fn records_roundtrip() {
        let observation = |lag_ms| Observation {
            object_id: GlobalId::User(7),
            observed_at_ms: 0,
            lag_ms,
            labels: BTreeMap::from([("workload_class", "serving".to_owned())]),
        };
        let records = [
            Record::count(Resolution::Minute, &observation(Some(1_234)), MINUTE_MS),
            Record::count(Resolution::Hour, &observation(None), HOUR_MS),
            Record::Watermark {
                scope: "s".to_owned(),
                closed_before_ms: 5 * SECOND_MS,
            },
            Record::Frontier {
                resolution: Resolution::Hour,
                start_ms: 3 * HOUR_MS,
            },
        ];
        for record in records {
            let row = record.to_row();
            assert_eq!(Record::from_row(&row), Some(record.clone()));
            let kind = row.iter().next().unwrap().unwrap_str();
            let is_count = matches!(record, Record::Count { .. });
            assert_eq!(Record::is_control_kind(kind), !is_count);
        }
    }
}
