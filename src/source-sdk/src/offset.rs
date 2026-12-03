// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Upstream offsets and frontiers.

use std::fmt;

use serde::{Deserialize, Serialize};

/// A position in the upstream's change history.
///
/// Offsets are totally ordered, and all changes that share an offset form one atomic unit that
/// Materialize makes visible together. The connector chooses what an offset means (the Spanner
/// connector uses commit timestamps in microseconds), but the mapping must be deterministic:
/// reading the same upstream history again yields the same offsets.
///
/// The same type also expresses frontiers, which are always exclusive: "frontier `F`" covers every
/// offset `< F`. Snapshot points, resume points, progress statements and upstream frontiers are all
/// frontiers, so no method in this crate takes an inclusive bound.
///
/// NOTE: `Offset(0)` is reserved. Materialize places snapshot data at offset 0, so a change at
/// offset 0 is a contract violation.
#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize
)]
pub struct Offset(pub u64);

impl Offset {
    /// The frontier just past offset `self`, for example where a stream resumes after a snapshot
    /// whose last change is at `self`.
    ///
    /// Panics at `u64::MAX`, which no upstream position reaches.
    pub fn next(self) -> Offset {
        Offset(self.0.checked_add(1).expect("offset overflow"))
    }

    /// The last offset below frontier `self`, which a snapshot at `self` includes, or `None` at
    /// frontier 0.
    pub fn prev(self) -> Option<Offset> {
        self.0.checked_sub(1).map(Offset)
    }
}

impl fmt::Display for Offset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl From<u64> for Offset {
    fn from(offset: u64) -> Self {
        Offset(offset)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test] // allow(test-attribute)
    fn next_and_prev_step_between_offsets_and_frontiers() {
        assert_eq!(Offset(7).next(), Offset(8));
        assert_eq!(Offset(8).prev(), Some(Offset(7)));
        assert_eq!(Offset(0).prev(), None);
    }
}
