// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Shared wallclock lag histogram sampling and bucket representation.
//!
//! Persisted rows carry explicit bounds so configuration changes never reinterpret
//! old counts. Histogram counts live in the update diff. Receipt rows carry a
//! per-minute slots bitmap. A cutoff row records the first accepted minute in
//! both timestamps, with an empty object ID, empty labels and null bounds/slots.
//! Sample proposals use the same schema but must not be persisted.

use std::collections::BTreeMap;

use mz_ore::cast::CastLossy;
use mz_repr::{Datum, GlobalId, Row};

pub const MINUTE_MS: u64 = 60_000;
pub const DAY_MS: u64 = 24 * 60 * MINUTE_MS;

/// One observation of an object's wallclock lag.
#[derive(Clone, Debug)]
pub struct HistogramObservation {
    pub object_id: GlobalId,
    /// Unix epoch milliseconds, rounded down to a second by `into_row`.
    pub observed_at: u64,
    pub lag_ms: Option<u64>,
    pub labels: BTreeMap<&'static str, String>,
}

impl HistogramObservation {
    /// Encode a sample proposal, not a persisted histogram row.
    ///
    /// Panics if the sampling interval cannot be represented as SQL timestamps.
    pub fn into_row(self) -> Row {
        let start = self.observed_at - self.observed_at % 1000;
        let end = start.checked_add(1000).expect("sampling interval must fit");
        let object_id = self.object_id.to_string();
        let mut row = Row::default();
        let mut packer = row.packer();
        packer.extend([
            Datum::String("sample"),
            Datum::TimestampTz(
                mz_ore::now::to_datetime(start)
                    .try_into()
                    .expect("must fit"),
            ),
            Datum::TimestampTz(mz_ore::now::to_datetime(end).try_into().expect("must fit")),
            Datum::String(&object_id),
            self.lag_ms.map(Datum::UInt64).unwrap_or(Datum::Null),
            Datum::Null,
        ]);
        packer.push_dict(
            self.labels
                .iter()
                .map(|(key, value)| (*key, Datum::String(value))),
        );
        packer.push(Datum::Null);
        row
    }
}

/// Return lower-inclusive, upper-exclusive millisecond bounds for a lag.
///
/// Undefined lag has two null bounds. Overflow has only a lower bound.
/// Subdivisions are clamped to 1..=256 and the maximum to at least 5000 ms.
/// Finite boundaries are geometric, rounded up to whole milliseconds, with
/// additional exact boundaries at 5000 ms and the configured maximum.
pub fn bucket_bounds(
    lag_ms: Option<u64>,
    subdivisions: u32,
    max_ms: u64,
) -> (Option<u64>, Option<u64>) {
    let Some(lag) = lag_ms else {
        return (None, None);
    };
    let subdivisions = subdivisions.clamp(1, 256);
    let max_ms = max_ms.max(5000);
    if lag >= max_ms {
        return (Some(max_ms), None);
    }
    if lag == 0 {
        return (Some(0), Some(1));
    }

    let bound = |index: u32| {
        // The search can probe 2^64, which must saturate before the configured clamp.
        u64::cast_lossy(
            2_f64
                .powf(f64::from(index) / f64::from(subdivisions))
                .ceil(),
        )
        .min(max_ms)
    };
    // Find the first strictly greater bound, skipping duplicate rounded bounds.
    let mut lo = 0;
    let mut hi = 64 * subdivisions;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if bound(mid) <= lag {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    let mut lower = bound(lo - 1);
    let mut upper = bound(lo);
    if lag < 5000 {
        upper = upper.min(5000);
    } else {
        lower = lower.max(5000);
    }
    (Some(lower), Some(upper))
}

#[derive(Clone, Debug)]
pub struct HistogramSender {
    tx: tokio::sync::mpsc::Sender<Vec<crate::client::AppendOnlyUpdate>>,
    dropped: mz_ore::metrics::IntCounter,
}

impl HistogramSender {
    /// Wrap a bounded proposal channel and its overload counter.
    pub fn new(
        tx: tokio::sync::mpsc::Sender<Vec<crate::client::AppendOnlyUpdate>>,
        dropped: mz_ore::metrics::IntCounter,
    ) -> Self {
        Self { tx, dropped }
    }

    /// Submit proposals without waiting for the writer, dropping and counting
    /// them if the channel is full or closed.
    pub fn send(&self, updates: Vec<crate::client::AppendOnlyUpdate>) {
        if let Err(error) = self.tx.try_send(updates) {
            let count = u64::try_from(error.into_inner().len()).expect("count fits");
            self.dropped.inc_by(count);
            tracing::warn!(count, "histogram writer dropped sample proposals");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test]
    fn special_bounds() {
        assert_eq!(bucket_bounds(None, 16, 600_000), (None, None));
        assert_eq!(bucket_bounds(Some(0), 16, 600_000), (Some(0), Some(1)));
        assert_eq!(bucket_bounds(Some(4999), 16, 600_000).1, Some(5000));
        assert_eq!(bucket_bounds(Some(5000), 16, 600_000).0, Some(5000));
        assert_eq!(bucket_bounds(Some(599_999), 16, 600_000).1, Some(600_000));
        for lag in [600_000, u64::MAX] {
            assert_eq!(bucket_bounds(Some(lag), 16, 600_000), (Some(600_000), None));
        }
    }

    #[mz_ore::test]
    fn contiguous_monotonic_coverage() {
        for subdivisions in [0, 1, 16, 256, u32::MAX] {
            for maximum in [0, 5000, 600_000, u64::MAX] {
                let mut lower = 0;
                loop {
                    let (actual_lower, upper) = bucket_bounds(Some(lower), subdivisions, maximum);
                    assert_eq!(actual_lower, Some(lower));
                    let Some(upper) = upper else {
                        assert_eq!(lower, maximum.max(5000));
                        break;
                    };
                    assert!(upper > lower);
                    assert_eq!(
                        bucket_bounds(Some(upper - 1), subdivisions, maximum),
                        (Some(lower), Some(upper))
                    );
                    lower = upper;
                }
            }
        }
    }
}
