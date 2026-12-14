// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! How far a change stream has progressed, from the state of its partitions.
//!
//! [`PartitionTracker`] keeps a bound for each open partition, the lowest
//! commit timestamp the partition can still deliver:
//!
//! * at start, the timestamp its query started from
//! * after a data record at `c`, `c`, because more records at `c` may follow
//! * after a heartbeat at `h`, the timestamp after `h`
//!
//! The frontier of the stream is the minimum over the open partitions. A
//! child is opened the moment a parent reports it, with the reported start
//! timestamp, so the frontier covers it before the parent closes. The
//! frontier only moves forward, because a bound never decreases and a child
//! never starts behind the frontier. A partition that could deliver below a
//! frontier already handed out would break the promise that frontier made.
//!
//! Merged partitions are reported once per parent, and each must be opened
//! only once. A parent that is not open was finished before this read began
//! and will not report. The query that discovers the initial partitions has
//! no token and uses the empty string as its [`PartitionToken`].

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::SpannerError;
use crate::record::ChildPartitionsRecord;
use crate::timestamp::CommitTimestamp;

pub type PartitionToken = Arc<str>;

/// Tracks the partitions being read and how far the stream has progressed.
#[derive(Debug, Default)]
pub struct PartitionTracker {
    open: BTreeMap<PartitionToken, CommitTimestamp>,
    /// Children that were opened, each with the open parents that may still
    /// report it again.
    reported: BTreeMap<PartitionToken, BTreeSet<PartitionToken>>,
    /// The highest frontier handed out.
    frontier: Option<CommitTimestamp>,
}

impl PartitionTracker {
    pub fn new(root: PartitionToken, start: CommitTimestamp) -> Self {
        PartitionTracker {
            open: BTreeMap::from([(root, start)]),
            reported: BTreeMap::new(),
            frontier: Some(start),
        }
    }

    fn bound(&mut self, token: &PartitionToken) -> Result<&mut CommitTimestamp, SpannerError> {
        self.open.get_mut(token).ok_or_else(|| {
            SpannerError::ChangeStream(format!("record from partition {token} that is not open"))
        })
    }

    pub fn data(
        &mut self,
        token: &PartitionToken,
        commit: CommitTimestamp,
    ) -> Result<(), SpannerError> {
        let bound = self.bound(token)?;
        if commit < *bound {
            return Err(SpannerError::ChangeStream(format!(
                "partition {token} delivered a record at {commit}, before {bound}"
            )));
        }
        *bound = commit;
        Ok(())
    }

    pub fn heartbeat(
        &mut self,
        token: &PartitionToken,
        heartbeat: CommitTimestamp,
    ) -> Result<(), SpannerError> {
        let bound = self.bound(token)?;
        *bound = (*bound).max(heartbeat.step_forward());
        Ok(())
    }

    /// Returns the children whose queries must be started now.
    pub fn child_partitions(
        &mut self,
        parent: &PartitionToken,
        record: &ChildPartitionsRecord,
    ) -> Result<Vec<(PartitionToken, CommitTimestamp)>, SpannerError> {
        self.bound(parent)?;
        let start = record.start_timestamp;
        if self.frontier.is_some_and(|frontier| start < frontier) {
            return Err(SpannerError::ChangeStream(format!(
                "partition {parent} reported children starting at {start}, behind the frontier"
            )));
        }
        let mut to_start = Vec::new();
        for child in &record.child_partitions {
            let token: PartitionToken = child.token.as_str().into();
            if self.reported.contains_key(&token) || self.open.contains_key(&token) {
                continue;
            }
            let parents = child
                .parent_partition_tokens
                .iter()
                .map(|p| PartitionToken::from(p.as_str()))
                .chain([Arc::clone(parent)])
                .filter(|p| self.open.contains_key(p))
                .collect();
            self.reported.insert(Arc::clone(&token), parents);
            self.open.insert(Arc::clone(&token), start);
            to_start.push((token, start));
        }
        Ok(to_start)
    }

    pub fn finish(&mut self, token: &PartitionToken) -> Result<(), SpannerError> {
        self.bound(token)?;
        self.open.remove(token);
        self.reported.retain(|_, parents| {
            parents.remove(token);
            !parents.is_empty()
        });
        Ok(())
    }

    /// Returns `None` if no partition is open.
    pub fn frontier(&mut self) -> Option<CommitTimestamp> {
        let frontier = self.open.values().min().copied()?;
        debug_assert!(self.frontier.is_none_or(|previous| previous <= frontier));
        self.frontier = Some(frontier);
        Some(frontier)
    }

    pub fn open_partitions(&self) -> usize {
        self.open.len()
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use proptest::strategy::Union;

    use super::*;
    use crate::record::ChildPartition;

    fn ts(micros: u64) -> CommitTimestamp {
        CommitTimestamp::from_micros(micros)
    }

    fn token(name: &str) -> PartitionToken {
        name.into()
    }

    fn children(start: u64, children: &[(&str, &[&str])]) -> ChildPartitionsRecord {
        ChildPartitionsRecord {
            start_timestamp: ts(start),
            record_sequence: "00000000".into(),
            child_partitions: children
                .iter()
                .map(|(token, parents)| ChildPartition {
                    token: token.to_string(),
                    parent_partition_tokens: parents.iter().map(|p| p.to_string()).collect(),
                })
                .collect(),
        }
    }

    #[mz_ore::test]
    fn tracker_split() {
        let root = token("");
        let mut tracker = PartitionTracker::new(Arc::clone(&root), ts(100));
        assert_eq!(tracker.frontier(), Some(ts(100)));

        let started = tracker
            .child_partitions(&root, &children(100, &[("a", &[])]))
            .expect("root reports a");
        assert_eq!(started, [(token("a"), ts(100))]);
        tracker.finish(&root).expect("root ends");
        assert_eq!(tracker.frontier(), Some(ts(100)));

        tracker.data(&token("a"), ts(150)).expect("in order");
        assert_eq!(
            tracker.frontier(),
            Some(ts(150)),
            "another record at 150 may follow"
        );
        tracker.heartbeat(&token("a"), ts(200)).expect("open");
        assert_eq!(tracker.frontier(), Some(ts(201)));
        assert!(
            tracker.data(&token("a"), ts(190)).is_err(),
            "a record behind the partition's bound is a broken stream"
        );

        let started = tracker
            .child_partitions(&token("a"), &children(300, &[("b", &["a"]), ("c", &["a"])]))
            .expect("a splits");
        assert_eq!(started.len(), 2);
        assert_eq!(
            tracker.frontier(),
            Some(ts(201)),
            "a is open until its query ends"
        );
        tracker.finish(&token("a")).expect("a ends");
        assert_eq!(tracker.frontier(), Some(ts(300)));

        tracker.heartbeat(&token("b"), ts(400)).expect("open");
        assert_eq!(
            tracker.frontier(),
            Some(ts(300)),
            "c holds the frontier back"
        );
    }

    #[mz_ore::test]
    fn tracker_merge_opens_child_once() {
        let root = token("");
        let mut tracker = PartitionTracker::new(Arc::clone(&root), ts(0));
        tracker
            .child_partitions(&root, &children(0, &[("a", &[]), ("b", &[])]))
            .expect("root reports");
        tracker.finish(&root).expect("root ends");

        let merged = children(50, &[("m", &["a", "b"])]);
        tracker.heartbeat(&token("a"), ts(40)).expect("open");
        let started = tracker
            .child_partitions(&token("a"), &merged)
            .expect("a reports m");
        assert_eq!(started, [(token("m"), ts(50))]);
        tracker.finish(&token("a")).expect("a ends");
        assert_eq!(tracker.frontier(), Some(ts(0)), "b has not moved");

        tracker
            .data(&token("m"), ts(60))
            .expect("m delivers before b ends");
        tracker.heartbeat(&token("b"), ts(45)).expect("open");
        let started = tracker
            .child_partitions(&token("b"), &merged)
            .expect("b reports m");
        assert!(started.is_empty(), "m is already open");
        tracker.finish(&token("b")).expect("b ends");
        assert_eq!(tracker.frontier(), Some(ts(60)));
        assert!(
            tracker.reported.is_empty(),
            "m is forgotten once every parent ended"
        );
    }

    #[mz_ore::test]
    fn tracker_rejects_children_behind_frontier() {
        let root = token("");
        let mut tracker = PartitionTracker::new(Arc::clone(&root), ts(0));
        tracker.heartbeat(&root, ts(100)).expect("open");
        assert_eq!(tracker.frontier(), Some(ts(101)));
        assert!(
            tracker
                .child_partitions(&root, &children(50, &[("a", &[])]))
                .is_err(),
            "a child that starts behind the frontier would deliver late records"
        );
    }

    /// One step of a simulated stream: partition `partition` of the currently
    /// open ones does `action`.
    #[derive(Debug, Clone)]
    enum Step {
        Data {
            partition: usize,
            advance: u64,
        },
        Heartbeat {
            partition: usize,
            advance: u64,
        },
        Split {
            partition: usize,
            advance: u64,
            ways: usize,
        },
        Merge {
            partition: usize,
            advance: u64,
        },
    }

    fn step() -> impl Strategy<Value = Step> {
        let partition = 0..8usize;
        let advance = 0..5u64;
        Union::new_weighted(vec![
            (
                4,
                (partition.clone(), advance.clone())
                    .prop_map(|(partition, advance)| Step::Data { partition, advance })
                    .boxed(),
            ),
            (
                3,
                (partition.clone(), advance.clone())
                    .prop_map(|(partition, advance)| Step::Heartbeat { partition, advance })
                    .boxed(),
            ),
            (
                1,
                (partition.clone(), advance.clone(), 1..4usize)
                    .prop_map(|(partition, advance, ways)| Step::Split {
                        partition,
                        advance,
                        ways,
                    })
                    .boxed(),
            ),
            (
                1,
                (partition, advance)
                    .prop_map(|(partition, advance)| Step::Merge { partition, advance })
                    .boxed(),
            ),
        ])
    }

    proptest! {
        /// Drives the tracker with random data, heartbeats, splits and
        /// merges. Each simulated partition only ever delivers at or after
        /// its own clock, as Spanner promises. The frontier must never move
        /// backwards and must never pass a timestamp a partition can still
        /// deliver at.
        #[mz_ore::test]
        #[cfg_attr(miri, ignore)] // too slow
        fn tracker_frontier_is_safe(steps in proptest::collection::vec(step(), 1..200)) {
            let root = token("");
            let mut tracker = PartitionTracker::new(Arc::clone(&root), ts(0));
            tracker
                .child_partitions(&root, &children(0, &[("p0", &[])]))
                .expect("root reports");
            tracker.finish(&root).expect("root ends");

            // The lowest timestamp each open partition may still deliver at,
            // as the simulated Spanner knows it.
            let mut clocks: BTreeMap<PartitionToken, u64> = BTreeMap::from([(token("p0"), 0)]);
            let mut next_id = 1;
            let mut last_frontier = ts(0);

            for step in steps {
                let open: Vec<PartitionToken> = clocks.keys().cloned().collect();
                let pick = |i: usize| Arc::clone(&open[i % open.len()]);
                match step {
                    Step::Data { partition, advance } => {
                        let p = pick(partition);
                        let at = clocks[&p] + advance;
                        tracker.data(&p, ts(at)).expect("in order");
                        clocks.insert(p, at);
                    }
                    Step::Heartbeat { partition, advance } => {
                        let p = pick(partition);
                        let at = clocks[&p] + advance;
                        tracker.heartbeat(&p, ts(at)).expect("open");
                        clocks.insert(p, at + 1);
                    }
                    Step::Split { partition, advance, ways } => {
                        let p = pick(partition);
                        let start = clocks[&p] + advance;
                        let names: Vec<String> = (0..ways).map(|i| format!("p{}", next_id + i)).collect();
                        next_id += ways;
                        let record = ChildPartitionsRecord {
                            start_timestamp: ts(start),
                            record_sequence: "0".into(),
                            child_partitions: names
                                .iter()
                                .map(|n| ChildPartition {
                                    token: n.clone(),
                                    parent_partition_tokens: vec![p.to_string()],
                                })
                                .collect(),
                        };
                        let started = tracker.child_partitions(&p, &record).expect("valid");
                        prop_assert_eq!(started.len(), ways);
                        tracker.finish(&p).expect("open");
                        clocks.remove(&p);
                        for n in names {
                            clocks.insert(n.as_str().into(), start);
                        }
                    }
                    Step::Merge { partition, advance } => {
                        if open.len() < 2 {
                            continue;
                        }
                        let a = pick(partition);
                        let b = pick(partition + 1);
                        // Both parents stop at the merge point, which neither
                        // has passed.
                        let start = clocks[&a].max(clocks[&b]) + advance;
                        let name = format!("p{next_id}");
                        next_id += 1;
                        let record = ChildPartitionsRecord {
                            start_timestamp: ts(start),
                            record_sequence: "0".into(),
                            child_partitions: vec![ChildPartition {
                                token: name.clone(),
                                parent_partition_tokens: vec![a.to_string(), b.to_string()],
                            }],
                        };
                        let first = tracker.child_partitions(&a, &record).expect("valid");
                        prop_assert_eq!(first.len(), 1);
                        tracker.finish(&a).expect("open");
                        let second = tracker.child_partitions(&b, &record).expect("valid");
                        prop_assert!(second.is_empty());
                        tracker.finish(&b).expect("open");
                        clocks.remove(&a);
                        clocks.remove(&b);
                        clocks.insert(name.as_str().into(), start);
                    }
                }

                let frontier = tracker.frontier().expect("a partition is open");
                prop_assert!(frontier >= last_frontier, "the frontier moved backwards");
                let lowest = clocks.values().min().copied().expect("a partition is open");
                prop_assert!(
                    frontier.micros() <= lowest,
                    "the frontier {} passed a partition that can deliver at {}",
                    frontier,
                    lowest
                );
                last_frontier = frontier;
            }
        }
    }
}
