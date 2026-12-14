// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Reading a Spanner change stream.
//!
//! A change stream is a set of partitions that split and merge over time.
//! Each partition is read with its own long-running query, which returns data
//! change records in commit timestamp order, heartbeats while it is idle, and
//! finally the partitions that take over from it. Nothing orders records of
//! different partitions, and one transaction can leave a record in several of
//! them.
//!
//! [`ChangeStreamReader`] runs those queries and merges them into one stream
//! of records and progress statements. [`PartitionTracker`] owns the rule for
//! how far the merged stream has progressed. An idle partition advances the
//! frontier once per heartbeat. The start timestamp must be inside the
//! stream's retention period. An error ends the reader, and the caller starts
//! a new one from the last progress it durably recorded. Dropping the reader
//! stops its queries.
//!
//! The reader reissues a partition query that breaks, and the client library
//! is told never to retry one. Left to resume a broken stream itself, the
//! client library hid a refused connection for 107 seconds. A query is
//! reissued from the lowest commit timestamp the partition can still deliver.
//! The start of a query is inclusive, so it returns the records at that
//! timestamp again, and the ones already passed on are dropped. The reader
//! fails when the error is definite, or when the next attempt could not start
//! before the partition counts as stalled. That is once it sent nothing for
//! `STALL_HEARTBEATS` heartbeat intervals, and at least `MIN_STALL_TIMEOUT`.
//!
//! A partition query without an end timestamp only ends once it has named its
//! successors. The name of a change stream becomes part of the query text,
//! because it cannot be bound as a parameter.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use google_cloud_gax::retry_policy::NeverRetry;
use google_cloud_spanner::model::Type;
use google_cloud_spanner::statement::Statement;
use google_cloud_spanner::types;
use mz_ore::task::AbortOnDropHandle;
use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::SpannerError;
use crate::config::Client;
use crate::record::{ChangeRecord, DataChangeRecord, malformed, parse_change_records};
use crate::timestamp::CommitTimestamp;
use crate::tracker::{PartitionToken, PartitionTracker};

/// The value capture type that carries enough to rebuild the old row of an
/// update.
pub const REQUIRED_VALUE_CAPTURE_TYPE: &str = "NEW_ROW_AND_OLD_VALUES";

/// The heartbeat intervals Spanner accepts.
pub const MIN_HEARTBEAT: Duration = Duration::from_millis(100);
pub const MAX_HEARTBEAT: Duration = Duration::from_millis(300_000);

const STALL_HEARTBEATS: u32 = 5;
const MIN_STALL_TIMEOUT: Duration = Duration::from_secs(30);

const MAX_REISSUE_BACKOFF: Duration = Duration::from_secs(5);

/// What a [`ChangeStreamReader`] yields.
#[derive(Debug, Clone, PartialEq)]
pub enum ChangeStreamEvent {
    Data(DataChangeRecord),
    /// Every record with a commit timestamp before this one has been yielded.
    Progress(CommitTimestamp),
}

enum PartitionMessage {
    Records(Vec<ChangeRecord>),
    Ended,
    Failed(SpannerError),
}

pub struct ChangeStreamReader {
    client: Client,
    stream: Arc<str>,
    heartbeat: Duration,
    tracker: PartitionTracker,
    tx: mpsc::Sender<(PartitionToken, PartitionMessage)>,
    rx: mpsc::Receiver<(PartitionToken, PartitionMessage)>,
    tasks: BTreeMap<PartitionToken, AbortOnDropHandle<()>>,
    pending: VecDeque<ChangeStreamEvent>,
    frontier: CommitTimestamp,
}

impl ChangeStreamReader {
    /// Reads `stream` from `start`, inclusive.
    pub fn new(
        client: Client,
        stream: &str,
        start: CommitTimestamp,
        heartbeat: Duration,
    ) -> Result<Self, SpannerError> {
        validate_stream_name(stream)?;
        let (tx, rx) = mpsc::channel(256);
        let root: PartitionToken = "".into();
        let mut reader = ChangeStreamReader {
            client,
            stream: stream.into(),
            heartbeat: heartbeat.clamp(MIN_HEARTBEAT, MAX_HEARTBEAT),
            tracker: PartitionTracker::new(Arc::clone(&root), start),
            tx,
            rx,
            tasks: BTreeMap::new(),
            pending: VecDeque::new(),
            frontier: start,
        };
        reader.spawn(root, start);
        Ok(reader)
    }

    fn spawn(&mut self, token: PartitionToken, start: CommitTimestamp) {
        let partition = PartitionQuery {
            client: self.client.clone(),
            stream: Arc::clone(&self.stream),
            token: Arc::clone(&token),
            heartbeat: self.heartbeat,
            tx: self.tx.clone(),
        };
        let handle = mz_ore::task::spawn(
            || format!("spanner-change-stream:{}", self.stream),
            partition.run(start),
        );
        self.tasks.insert(token, handle.abort_on_drop());
    }

    pub fn open_partitions(&self) -> usize {
        self.tracker.open_partitions()
    }

    pub async fn next(&mut self) -> Result<ChangeStreamEvent, SpannerError> {
        loop {
            if let Some(event) = self.pending.pop_front() {
                return Ok(event);
            }
            let (token, message) = self.rx.recv().await.expect("the reader holds a sender");
            match message {
                PartitionMessage::Records(records) => {
                    for record in records {
                        match record {
                            ChangeRecord::Data(data) => {
                                self.tracker.data(&token, data.commit_timestamp)?;
                                self.pending.push_back(ChangeStreamEvent::Data(data));
                            }
                            ChangeRecord::Heartbeat(ts) => self.tracker.heartbeat(&token, ts)?,
                            ChangeRecord::ChildPartitions(children) => {
                                for (child, start) in
                                    self.tracker.child_partitions(&token, &children)?
                                {
                                    self.spawn(child, start);
                                }
                            }
                        }
                    }
                }
                PartitionMessage::Ended => {
                    self.tracker.finish(&token)?;
                    self.tasks.remove(&token);
                }
                PartitionMessage::Failed(error) => return Err(error),
            }
            let frontier = self.tracker.frontier().ok_or_else(|| {
                SpannerError::ChangeStream("the change stream has no partitions left".into())
            })?;
            if frontier > self.frontier {
                self.frontier = frontier;
                self.pending
                    .push_back(ChangeStreamEvent::Progress(frontier));
            }
        }
    }
}

/// Checks that `stream` is a plain identifier.
pub fn validate_stream_name(stream: &str) -> Result<(), SpannerError> {
    let mut chars = stream.chars();
    let valid = chars.next().is_some_and(|c| c.is_ascii_alphabetic())
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if valid {
        Ok(())
    } else {
        Err(SpannerError::ChangeStream(format!(
            "invalid change stream name {stream:?}"
        )))
    }
}

struct PartitionQuery {
    client: Client,
    stream: Arc<str>,
    token: PartitionToken,
    heartbeat: Duration,
    tx: mpsc::Sender<(PartitionToken, PartitionMessage)>,
}

struct ResumePoint {
    /// The lowest commit timestamp the partition can still deliver.
    at: CommitTimestamp,
    /// The records at `at` that were already passed on, by transaction and
    /// record sequence.
    seen: BTreeSet<(String, String)>,
    saw_children: bool,
    /// When the partition last sent a record.
    alive: Instant,
}

enum Outcome {
    Ended,
    ReaderGone,
}

impl PartitionQuery {
    fn stall_timeout(&self) -> Duration {
        (self.heartbeat * STALL_HEARTBEATS).max(MIN_STALL_TIMEOUT)
    }

    async fn run(self, start: CommitTimestamp) {
        let mut resume = ResumePoint {
            at: start,
            seen: BTreeSet::new(),
            saw_children: false,
            alive: Instant::now(),
        };
        let mut attempts = 0;
        loop {
            let before = resume.at;
            let error = match self.read(&mut resume).await {
                Ok(Outcome::ReaderGone) => return,
                Ok(Outcome::Ended) if resume.saw_children => {
                    let _ = self.tx.send((self.token, PartitionMessage::Ended)).await;
                    return;
                }
                Ok(Outcome::Ended) => SpannerError::ChangeStream(format!(
                    "partition {} ended without child partitions",
                    self.token
                )),
                Err(error) => error,
            };
            if resume.at > before {
                attempts = 0;
            }
            attempts += 1;
            let backoff = (Duration::from_secs(1) * attempts).min(MAX_REISSUE_BACKOFF);
            let stalled = resume.alive.elapsed() + backoff >= self.stall_timeout();
            if error.is_definite() || stalled {
                let _ = self
                    .tx
                    .send((self.token, PartitionMessage::Failed(error)))
                    .await;
                return;
            }
            tracing::warn!(
                partition = %self.token,
                resume = %resume.at,
                "reissuing change stream partition query: {error}"
            );
            tokio::time::sleep(backoff).await;
        }
    }

    async fn read(&self, resume: &mut ResumePoint) -> Result<Outcome, SpannerError> {
        let sql = format!(
            "SELECT ChangeRecord FROM READ_{}(\
                start_timestamp => @start, \
                end_timestamp => NULL, \
                partition_token => @token, \
                heartbeat_milliseconds => @heartbeat)",
            self.stream
        );
        let token = (!self.token.is_empty()).then(|| self.token.to_string());
        let heartbeat_ms = i64::try_from(self.heartbeat.as_millis()).expect("bounded");
        let statement = Statement::builder(sql)
            .add_typed_param("start", resume.at.to_wkt(), types::timestamp())
            .add_typed_param("token", token, types::string())
            .add_typed_param("heartbeat", heartbeat_ms, types::int64())
            // NOTE: `run` reissues a broken query, see the module docs.
            .with_retry_policy(NeverRetry)
            .build();
        let stall_timeout = self.stall_timeout();
        let stalled = || {
            SpannerError::ChangeStream(format!(
                "partition {} sent nothing for {stall_timeout:?}",
                self.token
            ))
        };

        let transaction = self.client.database().single_use().build();
        let query = transaction.execute_query(statement);
        let mut results = tokio::time::timeout_at(resume.alive + stall_timeout, query)
            .await
            .map_err(|_| stalled())??;
        let mut record_type: Option<Type> = None;
        loop {
            let row = tokio::time::timeout_at(resume.alive + stall_timeout, results.next())
                .await
                .map_err(|_| stalled())?;
            let Some(row) = row.transpose()? else {
                return Ok(Outcome::Ended);
            };
            resume.alive = Instant::now();
            if record_type.is_none() {
                record_type = results
                    .metadata()
                    .column_types()
                    .first()
                    .cloned()
                    .map(Type::from);
            }
            let (Some(ty), Some(value)) = (&record_type, row.raw_values().first()) else {
                return Err(malformed("the query returned no column"));
            };
            let mut records = parse_change_records(ty, value)?;
            records.retain(|record| match record {
                ChangeRecord::Data(data) => {
                    let id = (
                        data.server_transaction_id.clone(),
                        data.record_sequence.clone(),
                    );
                    if data.commit_timestamp > resume.at {
                        resume.at = data.commit_timestamp;
                        resume.seen.clear();
                    }
                    data.commit_timestamp < resume.at || resume.seen.insert(id)
                }
                ChangeRecord::Heartbeat(ts) => {
                    if ts.step_forward() > resume.at {
                        resume.at = ts.step_forward();
                        resume.seen.clear();
                    }
                    true
                }
                ChangeRecord::ChildPartitions(_) => {
                    resume.saw_children = true;
                    true
                }
            });
            if records.is_empty() {
                continue;
            }
            let message = (Arc::clone(&self.token), PartitionMessage::Records(records));
            if self.tx.send(message).await.is_err() {
                return Ok(Outcome::ReaderGone);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test]
    fn stream_names() {
        assert!(validate_stream_name("mz_stream1").is_ok());
        for bad in ["", "1abc", "a-b", "a b", "a(b)", "a;DROP", "sch.cs"] {
            assert!(
                validate_stream_name(bad).is_err(),
                "{bad:?} must be rejected"
            );
        }
    }
}
