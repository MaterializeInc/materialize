// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Staging the retractions of expired histogram periods.

use std::sync::Arc;

use anyhow::anyhow;
use mz_expr::ResultSpec;
use mz_persist_client::batch::ProtoBatch;
use mz_persist_client::read::LazyPartStats;
use mz_persist_types::stats::{PartStats, PartStatsMetrics};
use mz_repr::{ColumnIndex, Datum, RowArena, Timestamp};
use mz_storage_client::client::TimestamplessUpdateBuilder;
use mz_storage_client::freshness_histogram::{FRESHNESS_HISTOGRAM_RAW_DESC, Record, Resolution};
use mz_storage_types::StorageDiff;
use mz_storage_types::sources::SourceData;
use mz_storage_types::stats::RelationPartStats;
use timely::progress::Antichain;

/// The periods of `resolution` that start in `[start, end)`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Window {
    pub resolution: Resolution,
    pub start: u64,
    pub end: u64,
}

impl Window {
    fn contains(&self, period_start: u64) -> bool {
        self.start <= period_start && period_start < self.end
    }
}

/// Fetch parts that may contain counts of this resolution with period
/// starts in the window. Missing or inconclusive statistics cannot rule
/// out a part, even if it contains only retractions.
fn should_fetch(
    window: &Window,
    stats: Option<&LazyPartStats>,
    metrics: &PartStatsMetrics,
) -> bool {
    let Some(stats) = stats else {
        return true;
    };
    let Ok(stats) = stats.try_decode() else {
        metrics.mismatched_count.inc();
        return true;
    };
    may_match(window, &stats, metrics)
}

fn may_match(window: &Window, stats: &PartStats, metrics: &PartStatsMetrics) -> bool {
    let stats = RelationPartStats::new(
        "freshness histogram GC",
        metrics,
        &FRESHNESS_HISTOGRAM_RAW_DESC,
        stats,
    );
    if stats.err_count().is_none_or(|count| count > 0) {
        return true;
    }
    let timestamp = |ms| {
        Datum::TimestampTz(
            mz_ore::now::to_datetime(ms)
                .try_into()
                .expect("timestamp must fit"),
        )
    };
    let arena = RowArena::new();
    let kind = stats.col_stats(&ColumnIndex::from_raw(0), &arena);
    let start = stats.col_stats(&ColumnIndex::from_raw(1), &arena);
    // `ResultSpec` bounds are inclusive, so this also keeps parts that only
    // reach `end`. Fetching them is harmless.
    let interval = ResultSpec::value_between(timestamp(window.start), timestamp(window.end));
    kind.may_contain(Datum::String(window.resolution.count_kind()))
        && start.intersect(interval) != ResultSpec::nothing()
}

/// Stages a batch that retracts every count in `window` as of `as_of` and
/// moves the resolution's frontier from the window's start to its end.
///
/// The batch is correct only for a shard whose frontier is at the window's
/// start and in which no count was added to the window after `as_of`. The
/// caller must ensure both when it appends the batch.
pub(super) async fn build(
    window: Window,
    mut read: super::ReadHandle,
    as_of: Timestamp,
    mut builder: TimestamplessUpdateBuilder<SourceData, (), StorageDiff>,
    metrics: Arc<PartStatsMetrics>,
) -> anyhow::Result<ProtoBatch> {
    let mut cursor = read
        .snapshot_cursor(Antichain::from_elem(as_of), |stats| {
            should_fetch(&window, stats, &metrics)
        })
        .await
        .map_err(|e| anyhow!("histogram GC snapshot unavailable: {e:?}"))?;
    while let Some(chunk) = cursor.next().await {
        for ((data, ()), _, diff) in chunk {
            // A whole chunk can miss the window and never await builder.add.
            tokio::task::consume_budget().await;
            let row = data.0.map_err(|e| anyhow!("{e}"))?;
            // NOTE: The cursor may return a row's updates unconsolidated, and
            // a negative diff among them is fine. Negating every update of
            // the window negates the window, as long as every part that can
            // hold one of its rows was fetched.
            let in_window = Record::count_period_start(&row, window.resolution)
                .is_some_and(|start| window.contains(start));
            if !in_window || diff == 0 {
                continue;
            }
            builder.add(&SourceData(Ok(row)), &(), &-diff).await;
        }
    }
    // The cursor's lease on its parts lives only as long as the reader.
    drop(cursor);
    drop(read);
    for (start_ms, diff) in [(window.start, -1), (window.end, 1)] {
        let frontier = Record::Frontier {
            resolution: window.resolution,
            start_ms,
        };
        builder
            .add(&SourceData(Ok(frontier.to_row())), &(), &diff)
            .await;
    }
    Ok(builder.finish().await)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use mz_ore::metrics::MetricsRegistry;
    use mz_persist_types::codec_impls::UnitSchema;
    use mz_persist_types::part::PartBuilder;
    use mz_repr::{RelationDesc, Row};
    use mz_storage_client::freshness_histogram::MINUTE_MS;

    use super::*;

    fn count(resolution: Resolution, period_start_ms: u64) -> Row {
        Record::Count {
            resolution,
            period_start_ms,
            object_id: "u1".to_owned(),
            bounds: None,
            labels: BTreeMap::new(),
        }
        .to_row()
    }

    #[mz_ore::test]
    fn stats_prune_parts_outside_the_window() {
        let metrics = PartStatsMetrics::new(&MetricsRegistry::new());
        let window = Window {
            resolution: Resolution::Minute,
            start: MINUTE_MS,
            end: 2 * MINUTE_MS,
        };
        assert!(should_fetch(&window, None, &metrics));
        let desc = &*FRESHNESS_HISTOGRAM_RAW_DESC;
        for (rows, expected) in [
            (vec![(Resolution::Minute, 0)], false),
            (vec![(Resolution::Minute, 3 * MINUTE_MS)], false),
            (vec![(Resolution::Hour, 0)], false),
            (vec![(Resolution::Minute, MINUTE_MS)], true),
            (
                vec![(Resolution::Minute, 0), (Resolution::Minute, 3 * MINUTE_MS)],
                true,
            ),
            (
                vec![(Resolution::Hour, 0), (Resolution::Minute, MINUTE_MS)],
                true,
            ),
        ] {
            let mut builder = PartBuilder::new(desc, &UnitSchema);
            for (resolution, start) in rows {
                // Parts of retractions must be selected like parts of additions.
                builder.push(&SourceData(Ok(count(resolution, start))), &(), 1u64, -1i64);
            }
            let part = builder.finish();
            let mut stats = PartStats::new::<SourceData, RelationDesc>(&part, desc).unwrap();
            assert_eq!(may_match(&window, &stats, &metrics), expected);
            stats.key.cols.clear();
            assert!(may_match(&window, &stats, &metrics));
        }
    }
}
