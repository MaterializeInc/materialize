// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The time of a Spanner source. Spanner assigns commit timestamps with
//! microsecond granularity, so [`CommitTimestamp`] loses nothing.

use std::fmt;

use chrono::{DateTime, Utc};
use google_cloud_spanner::value::Timestamp;

use crate::SpannerError;

/// A Spanner commit timestamp, in microseconds since the Unix epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CommitTimestamp(u64);

impl CommitTimestamp {
    pub const fn from_micros(micros: u64) -> Self {
        CommitTimestamp(micros)
    }

    pub const fn micros(&self) -> u64 {
        self.0
    }

    /// The next representable commit timestamp.
    pub fn step_forward(&self) -> Self {
        CommitTimestamp(self.0.saturating_add(1))
    }

    /// Parses an RFC 3339 timestamp and drops anything below a microsecond.
    pub fn parse(s: &str) -> Result<Self, SpannerError> {
        let invalid = || SpannerError::ChangeStream(format!("invalid timestamp {s:?}"));
        let ts = DateTime::parse_from_rfc3339(s).map_err(|_| invalid())?;
        u64::try_from(ts.timestamp_micros())
            .map(CommitTimestamp)
            .map_err(|_| invalid())
    }

    pub fn from_wkt(ts: &Timestamp) -> Option<Self> {
        let micros = ts
            .seconds()
            .checked_mul(1_000_000)?
            .checked_add(i64::from(ts.nanos() / 1_000))?;
        u64::try_from(micros).ok().map(CommitTimestamp)
    }

    pub fn to_wkt(&self) -> Timestamp {
        let seconds = i64::try_from(self.0 / 1_000_000).expect("fits");
        let nanos = i32::try_from(self.0 % 1_000_000).expect("fits") * 1_000;
        // Out of Spanner's range only for years past 9999.
        Timestamp::clamp(seconds, nanos)
    }
}

impl fmt::Display for CommitTimestamp {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let micros = i64::try_from(self.0).unwrap_or(i64::MAX);
        match DateTime::<Utc>::from_timestamp_micros(micros) {
            Some(ts) => write!(f, "{}", ts.format("%Y-%m-%dT%H:%M:%S%.6fZ")),
            None => write!(f, "{}us", self.0),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test]
    fn commit_timestamp_text() {
        let cases = [
            ("2026-12-11T23:28:07.287183Z", 1_797_031_687_287_183),
            ("2026-12-11T23:28:16.97667Z", 1_797_031_696_976_670),
            ("2026-12-11T23:28:16Z", 1_797_031_696_000_000),
            ("2026-12-11T23:28:16.123456789Z", 1_797_031_696_123_456),
        ];
        for (text, micros) in cases {
            assert_eq!(
                CommitTimestamp::parse(text).expect("valid").micros(),
                micros,
                "{text}"
            );
        }
        let t = CommitTimestamp::from_micros(1_797_031_687_287_183);
        assert_eq!(t.to_string(), "2026-12-11T23:28:07.287183Z");
        assert_eq!(CommitTimestamp::from_wkt(&t.to_wkt()), Some(t));
        assert!(CommitTimestamp::parse("yesterday").is_err());
    }
}
