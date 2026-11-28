// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use anyhow::ensure;
use mz_expr::ResultSpec;
use mz_persist_client::batch::ProtoBatch;
use mz_persist_client::read::LazyPartStats;
use mz_persist_types::stats::{PartStats, PartStatsMetrics};
use mz_repr::{ColumnIndex, Datum, Row, RowArena, Timestamp};
use mz_storage_client::client::TimestamplessUpdateBuilder;
use mz_storage_client::healthcheck::WALLCLOCK_GLOBAL_LAG_HISTOGRAM_RAW_DESC;
use mz_storage_types::sources::SourceData;
use mz_storage_types::stats::RelationPartStats;
use timely::progress::Antichain;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Window {
    pub kind: &'static str,
    pub frontier_kind: &'static str,
    pub start: u64,
    pub end: u64,
}

fn matches(window: &Window, row: &Row) -> bool {
    let mut datums = row.iter();
    if datums.next() != Some(Datum::String(window.kind)) {
        return false;
    }
    let start = super::millis(datums.next().expect("histogram period_start"));
    window.start <= start && start < window.end
}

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
        "wallclock histogram GC",
        metrics,
        &WALLCLOCK_GLOBAL_LAG_HISTOGRAM_RAW_DESC,
        stats,
    );
    if stats.err_count().is_none_or(|count| count > 0) {
        return true;
    }
    let arena = RowArena::new();
    let kind = stats.col_stats(&ColumnIndex::from_raw(0), &arena);
    let start = stats.col_stats(&ColumnIndex::from_raw(1), &arena);
    // ResultSpec bounds are inclusive. Keeping parts at `end` is conservative,
    // including when a timestamp has sub-millisecond precision.
    let interval =
        ResultSpec::value_between(super::timestamp(window.start), super::timestamp(window.end));
    kind.may_contain(Datum::String(window.kind))
        && start.intersect(interval) != ResultSpec::nothing()
}

/// Stage retractions for a closed window without committing them.
///
/// The caller must prevent future additions below `window.end` and apply the
/// batch only while the durable frontier equals `window.start`.
pub(super) async fn build(
    window: Window,
    mut read: super::ReadHandle,
    as_of: Timestamp,
    mut builder: TimestamplessUpdateBuilder<SourceData, (), i64>,
    metrics: Arc<PartStatsMetrics>,
) -> anyhow::Result<(Window, ProtoBatch)> {
    let mut cursor = read
        .snapshot_cursor(Antichain::from_elem(as_of), |stats| {
            should_fetch(&window, stats, &metrics)
        })
        .await
        .map_err(|e| anyhow::anyhow!("histogram GC snapshot unavailable: {e:?}"))?;
    while let Some(chunk) = cursor.next().await {
        for (i, ((data, ()), _, diff)) in chunk.into_iter().enumerate() {
            if i % 1024 == 0 {
                tokio::task::yield_now().await;
            }
            let row = data.0.map_err(|e| anyhow::anyhow!("{e}"))?;
            // Part pruning can leave unrelated rows only partly consolidated.
            // Every part containing a matching row must have been fetched.
            if !matches(&window, &row) || diff == 0 {
                continue;
            }
            ensure!(diff > 0, "negative histogram GC state multiplicity");
            builder.add(&SourceData(Ok(row)), &(), &-diff).await;
        }
        tokio::task::yield_now().await;
    }
    drop(cursor);
    // The cursor's lease relies on the reader remaining alive until drained.
    drop(read);
    for (frontier, diff) in [(window.start, -1), (window.end, 1)] {
        let row = super::metadata_row(window.frontier_kind, frontier, "", None);
        builder.add(&SourceData(Ok(row)), &(), &diff).await;
    }
    Ok((window, builder.finish().await))
}

#[cfg(test)]
mod tests {
    use super::*;
    use mz_ore::metrics::MetricsRegistry;
    use mz_persist_types::codec_impls::UnitSchema;
    use mz_persist_types::part::PartBuilder;
    use mz_repr::RelationDesc;

    fn window() -> Window {
        Window {
            kind: "minute",
            frontier_kind: "minute_frontier",
            start: 60_000,
            end: 120_000,
        }
    }

    #[mz_ore::test]
    fn exact_window_is_half_open_and_kind_specific() {
        let window = window();
        for (kind, start, expected) in [
            ("minute", 0, false),
            ("minute", 60_000, true),
            ("minute", 119_999, true),
            ("minute", 120_000, false),
            ("day", 60_000, false),
            ("receipt", 60_000, false),
            ("minute_frontier", 60_000, false),
        ] {
            let row = super::super::metadata_row(kind, start, "", None);
            assert_eq!(matches(&window, &row), expected);
        }
    }

    #[mz_ore::test]
    fn encoded_stats_prune_both_sides_without_losing_matches() {
        let metrics = PartStatsMetrics::new(&MetricsRegistry::new());
        let window = window();
        assert!(should_fetch(&window, None, &metrics));
        let desc = &*WALLCLOCK_GLOBAL_LAG_HISTOGRAM_RAW_DESC;
        for (rows, expected) in [
            (vec![("minute", 0)], false),
            (vec![("minute", 180_000)], false),
            (vec![("day", 60_000)], false),
            (vec![("minute", 60_000)], true),
            (vec![("minute", 119_999)], true),
            (vec![("minute", 0), ("minute", 180_000)], true),
            (vec![("day", 0), ("minute", 60_000)], true),
        ] {
            let mut builder = PartBuilder::new(desc, &UnitSchema);
            for (kind, start) in rows {
                let row = super::super::metadata_row(kind, start, "", None);
                // Retraction parts must have the same selection as additions.
                builder.push(&SourceData(Ok(row)), &(), 1u64, -1i64);
            }
            let part = builder.finish();
            let mut stats = PartStats::new::<SourceData, RelationDesc>(&part, desc).unwrap();
            assert_eq!(may_match(&window, &stats, &metrics), expected);
            stats.key.cols.clear();
            assert!(may_match(&window, &stats, &metrics));
        }
    }
}
