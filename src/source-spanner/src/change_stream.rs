// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Reading a change stream: partitions, the frontier, and transaction
//! assembly.
//!
//! A change stream is read as a tree of partitions, each one long-lived
//! streaming query. Reading from offset F starts one query with
//! `partition_token => NULL`, which returns child partition records covering
//! the key space at F. Every partition later ends with child partition
//! records that hand its key range to new partitions (splits, merges and
//! moves; a merged child is reported by each of its parents).
//!
//! Each partition p has an exclusive frontier F_p: all of p's records before
//! F_p have been seen. A data record at commit timestamp C moves F_p to C,
//! not past it, because commit timestamps are not unique: another
//! transaction at C may still be in flight. A heartbeat at H moves F_p to
//! H + 1µs, since it promises that every record <= H was returned. A child
//! partition record at S moves F_p to S, and each child starts at S. Children
//! are registered before their parent's query ends, so the global frontier
//! G, the minimum F_p over running partitions, never jumps ahead.
//!
//! Records at or past G cannot be released, so partitions are read at most
//! [`ChangeStreamOptions::read_ahead`] past it. A data record beyond that
//! parks its partition: the query is cancelled and the record dropped, and
//! once G catches up the partition is queried again from that record's
//! commit timestamp. This relies on the order the frontier already relies on:
//! a partition returns its records in commit timestamp order, so it has
//! returned every record before the dropped one and none after it. Parked
//! queries are cancelled rather than left unread, because an unread stream
//! holds HTTP/2 flow control window that the partitions still being read
//! share.
//!
//! Records are buffered by `(commit timestamp, server_transaction_id)`. A
//! transaction with commit timestamp below G has all of its records, which
//! is checked against `number_of_records_in_transaction`. Ready transactions
//! are released in commit timestamp order. All transactions at one commit
//! timestamp become one [`Event::Transaction`], and within it the last
//! change to a key wins. Then [`Event::Progress`] reports G.
//!
//! Every insert and update record lists the table's tracked columns at its
//! commit timestamp, and its rows follow that list. When the list differs
//! from the one last reported for the table, an [`Event::Schema`] precedes
//! the transaction. Deciding what a dropped or retyped column means is left
//! to the consumer.
//!
//! Resuming from the last reported progress offset is exact: records at
//! exactly that offset are read again, but they were never released, so no
//! deduplication state is needed. Partition tokens are not persisted.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use futures::stream::{self, AbortHandle, SelectAll, Stream, StreamExt};
use google_cloud_spanner::client::DatabaseClient;
use google_cloud_spanner::model;
use google_cloud_spanner::result::ResultSet;
use google_cloud_spanner::statement::Statement;
use google_cloud_spanner::types::{self, Type};
use google_cloud_spanner::value::Value as SpannerValue;
use mz_source_sdk::Offset;
use mz_source_sdk::catalog::Column;
use mz_source_sdk::reader::ChangeKind;
use mz_source_sdk::types::Value;
use tokio::sync::mpsc;

use crate::client::{Dialect, SpannerClient};
use crate::error::Error;
use crate::record::RowParser;
use crate::types::{CommitTs, TableSchema, cmp_values, offset_to_timestamp};

/// Change stream reader settings.
#[derive(Clone, Debug)]
pub struct ChangeStreamOptions {
    /// How often an idle partition reports a heartbeat. This bounds how
    /// stale [`Event::Progress`] gets when nothing is written. Spanner
    /// accepts 100ms to 300s.
    pub heartbeat: Duration,
    /// How far, in commit time, partitions are read past the global
    /// frontier. Buffered change records are those committed within this
    /// window. A partition that gets further ahead has its query reopened
    /// once the frontier catches up, so a smaller window costs more queries.
    pub read_ahead: Duration,
}

impl ChangeStreamOptions {
    pub const DEFAULT: ChangeStreamOptions = ChangeStreamOptions {
        heartbeat: Duration::from_secs(1),
        read_ahead: Duration::from_secs(10),
    };
}

impl Default for ChangeStreamOptions {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Output of [`ChangeStreamReader::run`]. Tables are named by their index in
/// the reader's table list.
#[derive(Clone, Debug, PartialEq)]
pub enum Event {
    /// The table's tracked columns changed: rows of later changes to it
    /// follow `columns`, until the next `Schema` event for it. Rows start out
    /// in the order of [`TableSchema::columns`]. Nullability is carried over
    /// for known columns and reported as nullable for new ones, because
    /// change records do not carry it.
    Schema { table: usize, columns: Vec<Column> },
    /// Every change committed at `offset`, at most one per key, sorted by
    /// table and key. Offsets strictly increase.
    Transaction {
        offset: Offset,
        changes: Vec<(usize, ChangeKind)>,
    },
    /// Every transaction with a commit timestamp below this offset has been
    /// emitted. Progress offsets strictly increase.
    Progress(Offset),
}

/// Reads one change stream for a fixed set of tables.
#[derive(Clone, Debug)]
pub struct ChangeStreamReader {
    client: SpannerClient,
    ctx: Arc<Context>,
    /// [`ChangeStreamOptions::read_ahead`] in microseconds.
    read_ahead: u64,
}

/// What partition queries need to decode records.
#[derive(Debug)]
pub(crate) struct Context {
    pub(crate) stream: String,
    pub(crate) dialect: Dialect,
    pub(crate) tables: Vec<TableSchema>,
    /// Maps a change record `table_name` to its index in `tables`.
    pub(crate) by_name: BTreeMap<String, usize>,
    heartbeat_millis: i64,
}

impl Context {
    pub(crate) fn new(
        stream: &str,
        dialect: Dialect,
        tables: Vec<TableSchema>,
        heartbeat_millis: i64,
    ) -> Context {
        let by_name = tables
            .iter()
            .enumerate()
            .map(|(i, t)| (t.qualified_name(), i))
            .collect();
        Context {
            stream: stream.to_string(),
            dialect,
            tables,
            by_name,
            heartbeat_millis,
        }
    }
}

impl ChangeStreamReader {
    pub fn new(
        client: SpannerClient,
        stream: &str,
        tables: Vec<TableSchema>,
        options: ChangeStreamOptions,
    ) -> Result<ChangeStreamReader, Error> {
        check_identifier(stream)?;
        let heartbeat_millis = i64::try_from(options.heartbeat.as_millis())
            .ok()
            .filter(|ms| (100..=300_000).contains(ms))
            .ok_or_else(|| {
                Error::Config(format!(
                    "heartbeat must be between 100ms and 300s, got {:?}",
                    options.heartbeat
                ))
            })?;
        let read_ahead = u64::try_from(options.read_ahead.as_micros()).unwrap_or(u64::MAX);
        let ctx = Context::new(stream, client.dialect(), tables, heartbeat_millis);
        Ok(ChangeStreamReader {
            client,
            ctx: Arc::new(ctx),
            read_ahead,
        })
    }

    pub fn tables(&self) -> &[TableSchema] {
        &self.ctx.tables
    }

    /// Reads transactions with commit timestamps at or after `start` and
    /// sends them to `events`, followed by progress.
    ///
    /// With `end`, returns after reporting `Progress(end)`. Spanner rejects an
    /// `end` more than about ten minutes in the future. Without `end`, runs
    /// until `events` is closed. Dropping the future cancels every partition
    /// query. After an error, call again from the last reported progress.
    ///
    /// Dropped and untracked tables leave no trace in the stream, so only
    /// [`ChangeStreamReader::revalidate`] reports them.
    pub async fn run(
        &self,
        start: Offset,
        end: Option<Offset>,
        events: mpsc::Sender<Event>,
    ) -> Result<(), Error> {
        let open = |token, start| {
            partition_stream(
                self.client.db().clone(),
                Arc::clone(&self.ctx),
                token,
                start,
                end,
            )
        };
        run_partitions(
            &self.ctx,
            start,
            end,
            events,
            MAX_BATCH,
            self.read_ahead,
            open,
        )
        .await
    }

    /// Checks what change records do not show: that the stream still
    /// carries full new rows, and that every table still exists and is
    /// tracked. A transient failure of the check is logged and ignored,
    /// since the stream itself is unaffected.
    pub async fn revalidate(&self) -> Result<(), Error> {
        let result = self
            .client
            .revalidate(&self.ctx.stream, &self.ctx.tables)
            .await;
        match result {
            Err(e) if e.is_transient() => {
                tracing::warn!(stream = %self.ctx.stream, "change stream revalidation failed: {e}");
                Ok(())
            }
            other => other,
        }
    }
}

/// The most partition messages handled before ready transactions are
/// released and progress is reported.
pub(crate) const MAX_BATCH: usize = 64;

/// [`ChangeStreamReader::run`] over the partition queries that `open` starts
/// from a token and a start offset, reading at most `read_ahead`
/// microseconds past the global frontier. Messages that are already waiting
/// are handled together, up to `max_batch` of them, before transactions are
/// released, so a backlog costs one release and one progress report per
/// batch instead of per message.
pub(crate) async fn run_partitions(
    ctx: &Context,
    start: Offset,
    end: Option<Offset>,
    events: mpsc::Sender<Event>,
    max_batch: usize,
    read_ahead: u64,
    mut open: impl FnMut(Option<Arc<str>>, Offset) -> PartitionStream,
) -> Result<(), Error> {
    if end.is_some_and(|end| end <= start) {
        return Ok(());
    }
    let mut partitions = SelectAll::new();
    // Every partition, running or parked, by token. `None` is the initial
    // partition-token-NULL query.
    let mut live: BTreeMap<Option<Arc<str>>, Partition> = BTreeMap::new();
    // Parked partitions by the offset they are reopened at.
    let mut parked: BTreeSet<(Offset, Option<Arc<str>>)> = BTreeSet::new();
    let mut started: BTreeSet<Arc<str>> = BTreeSet::new();
    let mut pending = Pending::default();
    let mut reported = start;
    let mut global = start;
    let mut declared: Vec<Vec<Column>> = ctx.tables.iter().map(|t| t.columns.clone()).collect();

    live.insert(None, Partition::parked(start));
    parked.insert((start, None));

    loop {
        // Reopening at half the window gives a query time to start before the
        // frontier reaches it. The partition at the global frontier is always
        // reopened, so some query is always running.
        let reopen = Offset(global.0.saturating_add(read_ahead / 2));
        while let Some(first) = parked.first()
            && first.0 <= reopen
        {
            let (at, token) = parked.pop_first().expect("not empty");
            let (query, handle) = stream::abortable(open(token.clone(), at));
            partitions.push(query);
            live.get_mut(&token)
                .expect("parked partitions are live")
                .query = Some(handle);
        }
        let limit = Offset(global.0.saturating_add(read_ahead));

        let mut msg = partitions.next().await;
        let mut handled = 0;
        let failure = loop {
            match msg {
                Some(Msg::Records(token, records)) => {
                    for record in records {
                        match record {
                            Record::Data(data) if data.commit_ts > limit => {
                                let p = live.get_mut(&token).expect("running partitions are live");
                                p.frontier = p.frontier.max(data.commit_ts);
                                p.query.take().expect("running").abort();
                                parked.insert((p.frontier, token));
                                break;
                            }
                            Record::Data(data) => {
                                advance(&mut live, &token, data.commit_ts);
                                pending.add(data);
                            }
                            Record::Heartbeat(ts) => {
                                advance(&mut live, &token, Offset(ts.0 + 1));
                            }
                            Record::ChildPartitions { start, tokens } => {
                                advance(&mut live, &token, start);
                                // A child starting at or after `end` has
                                // nothing to read.
                                if end.is_some_and(|end| start >= end) {
                                    continue;
                                }
                                for child in tokens {
                                    if started.insert(Arc::clone(&child)) {
                                        tracing::debug!(
                                            stream = %ctx.stream, start = %CommitTs(start),
                                            token = %child, "starting change stream partition"
                                        );
                                        let child = Some(child);
                                        live.insert(child.clone(), Partition::parked(start));
                                        parked.insert((start, child));
                                    }
                                }
                            }
                        }
                    }
                }
                Some(Msg::Finished(token)) => {
                    live.remove(&token);
                }
                // Release what the messages before it made ready first, as
                // handling messages one at a time would have.
                Some(Msg::Failed(err)) => break Some(err),
                // Every running stream ends with `Finished` or `Failed`, or
                // is parked.
                None if live.is_empty() => break None,
                // Only parked partitions are left, and the next batch reopens
                // the one at the global frontier. A batch never starts
                // without a running query.
                None if handled > 0 && !parked.is_empty() => break None,
                None => {
                    return Err(Error::Protocol(
                        "partition queries ended while partitions were live".into(),
                    ));
                }
            }
            handled += 1;
            if handled == max_batch {
                break None;
            }
            match partitions.next().now_or_never() {
                Some(next) => msg = next,
                None => break None,
            }
        };

        let frontier = match (live.values().map(|p| p.frontier).min(), end) {
            (Some(f), Some(end)) => f.min(end),
            (Some(f), None) => f,
            (None, Some(end)) => end,
            (None, None) => {
                return Err(Error::Protocol(
                    "every partition ended without child partitions".into(),
                ));
            }
        };
        global = frontier;
        if frontier > reported {
            for (offset, released) in pending.release(frontier)? {
                let mut out = Vec::with_capacity(released.len() + 1);
                let mut changes = Vec::with_capacity(released.len());
                for change in released {
                    if let Some(columns) = &change.columns {
                        if let Some(columns) = redeclare(&declared[change.table], columns) {
                            declared[change.table].clone_from(&columns);
                            out.push(Event::Schema {
                                table: change.table,
                                columns,
                            });
                        }
                    }
                    changes.push((change.table, change.kind));
                }
                out.push(Event::Transaction { offset, changes });
                for event in out {
                    if events.send(event).await.is_err() {
                        return Ok(());
                    }
                }
            }
            if events.send(Event::Progress(frontier)).await.is_err() {
                return Ok(());
            }
            reported = frontier;
        }
        if let Some(err) = failure {
            return Err(err);
        }
        if end.is_some_and(|end| reported >= end) {
            return Ok(());
        }
    }
}

/// The columns to declare when a record lists `record` for a table whose
/// rows last followed `declared`, or `None` if the two match by name and type.
fn redeclare(declared: &[Column], record: &[Column]) -> Option<Vec<Column>> {
    let same = declared.len() == record.len()
        && (0..declared.len())
            .all(|i| declared[i].name == record[i].name && declared[i].ty == record[i].ty);
    if same {
        return None;
    }
    let columns = record
        .iter()
        .map(|r| Column {
            nullable: declared
                .iter()
                .find(|d| d.name == r.name)
                .is_none_or(|d| d.nullable),
            ..r.clone()
        })
        .collect();
    Some(columns)
}

/// A partition that has not ended.
struct Partition {
    frontier: Offset,
    /// Cancels the running query. `None` while parked, until the query is
    /// reopened at `frontier`.
    query: Option<AbortHandle>,
}

impl Partition {
    fn parked(frontier: Offset) -> Partition {
        Partition {
            frontier,
            query: None,
        }
    }
}

fn advance(live: &mut BTreeMap<Option<Arc<str>>, Partition>, token: &Option<Arc<str>>, to: Offset) {
    if let Some(p) = live.get_mut(token) {
        p.frontier = p.frontier.max(to);
    }
}

/// Rejects names that cannot be spliced into `READ_<name>`.
pub(crate) fn check_identifier(name: &str) -> Result<(), Error> {
    let mut chars = name.chars();
    let valid = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if valid {
        Ok(())
    } else {
        Err(Error::Config(format!(
            "invalid change stream name {name:?}"
        )))
    }
}

/// Runs a zero-width read at `at`, to check that the stream is readable and
/// uses the record format this module understands.
pub(crate) async fn probe(client: &SpannerClient, stream: &str, at: Offset) -> Result<(), Error> {
    let stmt = read_statement(client.dialect(), stream, None, at, Some(at), 1000)?;
    let mut rs = client
        .db()
        .single_use()
        .build()
        .execute_query(stmt)
        .await
        .map_err(|e| Error::change_stream(stream, at, e))?;
    while let Some(row) = rs.next().await {
        row.map_err(|e| Error::change_stream(stream, at, e))?;
        check_record_type(client.dialect(), stream, &rs)?;
    }
    Ok(())
}

fn check_record_type(dialect: Dialect, stream: &str, rs: &ResultSet) -> Result<(), Error> {
    let is_proto = rs
        .metadata()
        .column_types()
        .first()
        .is_some_and(|t| t.code() == google_cloud_spanner::types::TypeCode::Proto);
    if is_proto {
        return Err(Error::InvalidChangeStream {
            stream: stream.to_string(),
            problems: vec![format!(
                "change stream {stream} uses partition_mode MUTABLE_KEY_RANGE, which is not \
                 supported"
            )],
            fixes: vec![
                dialect.alter_change_stream(stream, "partition_mode = 'IMMUTABLE_KEY_RANGE'"),
            ],
        });
    }
    Ok(())
}

/// The query for one partition. `end` is inclusive.
fn read_statement(
    dialect: Dialect,
    stream: &str,
    token: Option<&str>,
    start: Offset,
    end: Option<Offset>,
    heartbeat_millis: i64,
) -> Result<Statement, Error> {
    // NOTE: Every parameter is sent with its type. Cloud Spanner cannot infer the
    // types of the change stream function's arguments and rejects untyped ones
    // with "Failed parameter substitution". The emulator infers them.
    let mut params: Vec<(SpannerValue, Type)> =
        vec![(offset_to_timestamp(start)?.into(), types::timestamp())];
    let mut next_param = |value: SpannerValue, ty: Type| {
        params.push((value, ty));
        dialect.param(params.len())
    };
    let end = match end {
        Some(end) => next_param(offset_to_timestamp(end)?.into(), types::timestamp()),
        None => match dialect {
            Dialect::GoogleSql => "NULL".into(),
            Dialect::PostgreSql => "NULL::timestamptz".into(),
        },
    };
    let token = match token {
        Some(token) => next_param(token.to_string().into(), types::string()),
        None => match dialect {
            Dialect::GoogleSql => "NULL".into(),
            Dialect::PostgreSql => "NULL::text".into(),
        },
    };
    let start = dialect.param(1);
    // Spanner requires literals or parameters here, not expressions.
    let sql = match dialect {
        Dialect::GoogleSql => format!(
            "SELECT ChangeRecord FROM READ_{stream}(start_timestamp => {start}, \
             end_timestamp => {end}, partition_token => {token}, \
             heartbeat_milliseconds => {heartbeat_millis})"
        ),
        Dialect::PostgreSql => format!(
            "SELECT * FROM spanner.read_json_{stream}({start}, {end}, {token}, \
             {heartbeat_millis}, NULL)"
        ),
    };
    let mut builder = Statement::builder(sql);
    for (i, (value, ty)) in params.into_iter().enumerate() {
        builder = builder.add_typed_param(format!("p{}", i + 1), value, ty);
    }
    Ok(builder.build())
}

pub(crate) enum Msg {
    Records(Option<Arc<str>>, Vec<Record>),
    Finished(Option<Arc<str>>),
    Failed(Error),
}

#[derive(Debug)]
pub(crate) enum Record {
    Data(DataRecord),
    Heartbeat(Offset),
    ChildPartitions {
        start: Offset,
        tokens: Vec<Arc<str>>,
    },
}

/// A decoded data change record.
#[derive(Debug)]
pub(crate) struct DataRecord {
    pub(crate) commit_ts: Offset,
    pub(crate) transaction_id: String,
    pub(crate) record_sequence: u64,
    pub(crate) records_in_transaction: u64,
    /// `None` for tables that are not ingested, whose records still count
    /// towards `records_in_transaction`.
    pub(crate) table: Option<usize>,
    /// The columns of the rows in `changes`, in table order. `None` for
    /// deletes, which carry only keys.
    pub(crate) columns: Option<Arc<[Column]>>,
    /// Each change with its key's values.
    pub(crate) changes: Vec<(Vec<Value>, ChangeKind)>,
}

pub(crate) type PartitionStream = Pin<Box<dyn Stream<Item = Msg> + Send>>;

enum PartitionState {
    Start,
    Reading(ResultSet, Option<model::Type>, RowParser),
    Done,
}

/// One partition's query as a stream of messages, ending with
/// [`Msg::Finished`] or [`Msg::Failed`].
fn partition_stream(
    db: DatabaseClient,
    ctx: Arc<Context>,
    token: Option<Arc<str>>,
    start: Offset,
    end: Option<Offset>,
) -> PartitionStream {
    let state = PartitionState::Start;
    Box::pin(stream::unfold(state, move |state| {
        let ctx = Arc::clone(&ctx);
        let db = db.clone();
        let token = token.clone();
        async move {
            let failed = |e| Some((Msg::Failed(e), PartitionState::Done));
            let (mut rs, mut ty, mut parser) = match state {
                PartitionState::Done => return None,
                PartitionState::Reading(rs, ty, parser) => (rs, ty, parser),
                PartitionState::Start => {
                    let stmt = read_statement(
                        ctx.dialect,
                        &ctx.stream,
                        token.as_deref(),
                        start,
                        end.map(|end| Offset(end.0 - 1)),
                        ctx.heartbeat_millis,
                    );
                    let stmt = match stmt {
                        Ok(stmt) => stmt,
                        Err(e) => return failed(e),
                    };
                    match db.single_use().build().execute_query(stmt).await {
                        Ok(rs) => (rs, None, RowParser::new(Arc::clone(&ctx))),
                        Err(e) => return failed(Error::change_stream(&ctx.stream, start, e)),
                    }
                }
            };
            match rs.next().await {
                None => Some((Msg::Finished(token), PartitionState::Done)),
                Some(Err(e)) => failed(Error::change_stream(&ctx.stream, start, e)),
                Some(Ok(row)) => {
                    if ty.is_none() {
                        if let Err(e) = check_record_type(ctx.dialect, &ctx.stream, &rs) {
                            return failed(e);
                        }
                        ty = rs
                            .metadata()
                            .column_types()
                            .first()
                            .cloned()
                            .map(Into::into);
                    }
                    match parser.parse(row.raw_values(), ty.as_ref()) {
                        Ok(records) => Some((
                            Msg::Records(token, records),
                            PartitionState::Reading(rs, ty, parser),
                        )),
                        Err(e) => failed(e),
                    }
                }
            }
        }
    }))
}

/// Transactions read but not yet released.
#[derive(Default)]
struct Pending {
    by_commit: BTreeMap<Offset, BTreeMap<String, PendingTransaction>>,
}

struct PendingTransaction {
    expected_records: u64,
    seen_records: u64,
    /// The records of ingested tables.
    records: Vec<DataRecord>,
}

/// A released change.
#[derive(Debug, PartialEq)]
struct Released {
    table: usize,
    /// See [`DataRecord::columns`].
    columns: Option<Arc<[Column]>>,
    kind: ChangeKind,
}

impl Pending {
    fn add(&mut self, record: DataRecord) {
        let txn = self
            .by_commit
            .entry(record.commit_ts)
            .or_default()
            .entry(record.transaction_id.clone())
            .or_insert_with(|| PendingTransaction {
                expected_records: record.records_in_transaction,
                seen_records: 0,
                records: Vec::new(),
            });
        txn.seen_records += 1;
        if record.table.is_some() {
            txn.records.push(record);
        }
    }

    /// Removes and returns, in commit order, the changes of every commit
    /// timestamp below `frontier`, coalesced to the last change per key.
    ///
    /// Transactions that share a commit timestamp apply in order of their
    /// server transaction ids, which makes "last" deterministic.
    fn release(&mut self, frontier: Offset) -> Result<Vec<(Offset, Vec<Released>)>, Error> {
        let mut out = Vec::new();
        while let Some(entry) = self.by_commit.first_entry() {
            if *entry.key() >= frontier {
                break;
            }
            let (offset, transactions) = entry.remove_entry();
            let mut changes: BTreeMap<(usize, KeyOrd), Released> = BTreeMap::new();
            for (id, mut txn) in transactions {
                if txn.seen_records != txn.expected_records {
                    return Err(Error::Protocol(format!(
                        "transaction {id} at {} has {} records, expected {}",
                        CommitTs(offset),
                        txn.seen_records,
                        txn.expected_records
                    )));
                }
                txn.records.sort_by_key(|r| r.record_sequence);
                for record in txn.records {
                    let table = record.table.expect("only ingested tables are kept");
                    for (key, kind) in record.changes {
                        let released = Released {
                            table,
                            columns: record.columns.clone(),
                            kind,
                        };
                        changes.insert((table, KeyOrd(key)), released);
                    }
                }
            }
            if !changes.is_empty() {
                out.push((offset, changes.into_values().collect()));
            }
        }
        Ok(out)
    }
}

/// A primary key, totally ordered so it can key a map.
struct KeyOrd(Vec<Value>);

impl Ord for KeyOrd {
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_values(&self.0, &other.0)
    }
}

impl PartialOrd for KeyOrd {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for KeyOrd {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for KeyOrd {}

#[cfg(test)]
mod tests {
    use futures::stream;
    use mz_source_sdk::types::{DataType, Key, Row};

    use crate::client::Dialect;

    use super::*;

    fn column(name: &str, ty: DataType) -> Column {
        Column {
            name: name.into(),
            ty,
            nullable: true,
        }
    }

    fn table() -> TableSchema {
        TableSchema {
            reference: vec![String::new(), "t".into()],
            columns: vec![
                Column {
                    nullable: false,
                    ..column("id", DataType::Int64)
                },
                column("a", DataType::Text),
            ],
            key: vec![0],
        }
    }

    fn record(ts: u64, txn: &str, seq: u64, n: u64, changes: Vec<ChangeKind>) -> DataRecord {
        let columns: Arc<[Column]> = table().columns.into();
        DataRecord {
            commit_ts: Offset(ts),
            transaction_id: txn.into(),
            record_sequence: seq,
            records_in_transaction: n,
            table: Some(0),
            columns: Some(columns),
            changes: changes
                .into_iter()
                .map(|kind| {
                    let key = match &kind {
                        ChangeKind::Upsert(row) => vec![row.0[0].clone()],
                        ChangeKind::Delete(key) => key.0.clone(),
                        _ => unreachable!(),
                    };
                    (key, kind)
                })
                .collect(),
        }
    }

    fn upsert(id: i64, a: &str) -> ChangeKind {
        ChangeKind::Upsert(Row(vec![Value::Int64(id), Value::Text(a.into())]))
    }

    fn delete(id: i64) -> ChangeKind {
        ChangeKind::Delete(Key(vec![Value::Int64(id)]))
    }

    fn kinds(released: Vec<(Offset, Vec<Released>)>) -> Vec<(Offset, Vec<ChangeKind>)> {
        released
            .into_iter()
            .map(|(o, changes)| (o, changes.into_iter().map(|c| c.kind).collect()))
            .collect()
    }

    #[test] // allow(test-attribute)
    fn release_waits_for_frontier_and_coalesces_per_key() {
        let mut pending = Pending::default();
        pending.add(record(10, "t1", 1, 2, vec![upsert(1, "late")]));
        pending.add(record(
            10,
            "t1",
            0,
            2,
            vec![upsert(1, "early"), upsert(2, "x")],
        ));
        pending.add(record(20, "t2", 0, 1, vec![delete(2)]));

        // Commit timestamp 10 is not complete until the frontier passes it.
        assert_eq!(kinds(pending.release(Offset(10)).unwrap()), vec![]);
        assert_eq!(
            kinds(pending.release(Offset(11)).unwrap()),
            vec![(Offset(10), vec![upsert(1, "late"), upsert(2, "x")])]
        );
        assert_eq!(
            kinds(pending.release(Offset(100)).unwrap()),
            vec![(Offset(20), vec![delete(2)])]
        );
    }

    #[test] // allow(test-attribute)
    fn ties_apply_in_transaction_id_order() {
        let mut pending = Pending::default();
        pending.add(record(10, "b", 0, 1, vec![upsert(1, "from b")]));
        pending.add(record(10, "a", 0, 1, vec![upsert(1, "from a"), delete(2)]));
        assert_eq!(
            kinds(pending.release(Offset(11)).unwrap()),
            vec![(Offset(10), vec![upsert(1, "from b"), delete(2)])]
        );
    }

    #[test] // allow(test-attribute)
    fn read_statement_types_every_parameter() {
        for dialect in [Dialect::GoogleSql, Dialect::PostgreSql] {
            let stmt = read_statement(dialect, "s", Some("tok"), Offset(1), Some(Offset(2)), 1000)
                .unwrap();
            // The client exposes the declared types only through Debug.
            let debug = format!("{stmt:?}");
            let declared = &debug[debug.find("param_types: ").unwrap()..];
            for (param, code) in [("p1", "Timestamp"), ("p2", "Timestamp"), ("p3", "String")] {
                assert!(
                    declared.contains(&format!("\"{param}\": Type(Type {{ code: {code},")),
                    "{param} is not declared as {code}: {debug}"
                );
            }
        }
    }

    #[test] // allow(test-attribute)
    fn release_rejects_incomplete_transactions() {
        let mut pending = Pending::default();
        pending.add(record(10, "t1", 0, 2, vec![upsert(1, "a")]));
        assert!(matches!(
            pending.release(Offset(11)),
            Err(Error::Protocol(_))
        ));
    }

    #[test] // allow(test-attribute)
    fn untracked_tables_count_towards_the_transaction() {
        let mut pending = Pending::default();
        pending.add(record(10, "t1", 0, 2, vec![upsert(1, "a")]));
        let mut other = record(10, "t1", 1, 2, vec![]);
        other.table = None;
        pending.add(other);
        assert_eq!(
            kinds(pending.release(Offset(11)).unwrap()),
            vec![(Offset(10), vec![upsert(1, "a")])]
        );
    }

    #[test] // allow(test-attribute)
    fn redeclares_only_on_name_or_type_changes() {
        let declared = table().columns;
        let mut same = declared.clone();
        same[0].nullable = true;
        assert_eq!(redeclare(&declared, &same), None);

        let added = vec![
            column("id", DataType::Int64),
            column("a", DataType::Text),
            column("b", DataType::Bytes),
        ];
        let columns = redeclare(&declared, &added).unwrap();
        assert_eq!(columns[..2], declared[..]);
        assert_eq!(columns[2], added[2]);

        let retyped = vec![column("id", DataType::Int64), column("a", DataType::Bytes)];
        assert_eq!(
            redeclare(&declared, &retyped).unwrap()[1].ty,
            DataType::Bytes
        );
    }

    /// A data record of table 0 with one upsert.
    fn data(ts: u64, txn: &str, seq: u64, n: u64, id: i64, columns: &Arc<[Column]>) -> Record {
        let mut row = vec![Value::Int64(id), Value::Text(format!("{txn}/{seq}"))];
        row.resize(columns.len(), Value::Null);
        Record::Data(DataRecord {
            commit_ts: Offset(ts),
            transaction_id: txn.into(),
            record_sequence: seq,
            records_in_transaction: n,
            table: Some(0),
            columns: Some(Arc::clone(columns)),
            changes: vec![(vec![Value::Int64(id)], ChangeKind::Upsert(Row(row)))],
        })
    }

    /// Partition messages by token: the root query hands off to `a` and
    /// `b`, and `a` later hands off to `c`. A transaction spans `b` and `c`,
    /// a column is added, and equal column lists come in distinct `Arc`s.
    fn partitions() -> BTreeMap<Option<Arc<str>>, Vec<Msg>> {
        let token = |t: &str| Some(Arc::<str>::from(t));
        let children = |start, tokens: &[&str]| Record::ChildPartitions {
            start: Offset(start),
            tokens: tokens.iter().map(|t| Arc::from(*t)).collect(),
        };
        let narrow: Arc<[Column]> = table().columns.into();
        let narrow_again: Arc<[Column]> = table().columns.into();
        let mut wide = table().columns;
        wide.push(column("b", DataType::Bool));
        let wide: Arc<[Column]> = wide.into();
        let mut out = BTreeMap::new();
        out.insert(
            None,
            vec![
                Msg::Records(None, vec![children(100, &["a", "b"])]),
                Msg::Finished(None),
            ],
        );
        let mut a = vec![];
        for ts in 100..110 {
            a.push(Msg::Records(
                token("a"),
                vec![data(ts, "a", 0, 1, 1, &narrow)],
            ));
            a.push(Msg::Records(
                token("a"),
                vec![Record::Heartbeat(Offset(ts))],
            ));
        }
        a.push(Msg::Records(token("a"), vec![children(110, &["c"])]));
        a.push(Msg::Finished(token("a")));
        out.insert(token("a"), a);
        let mut b = vec![];
        for ts in (100..130).step_by(3) {
            let columns = if ts < 115 { &narrow_again } else { &wide };
            b.push(Msg::Records(
                token("b"),
                vec![
                    data(ts, "x", 0, if ts < 112 { 1 } else { 2 }, 2, columns),
                    data(ts, "y", 0, 1, 1, columns),
                ],
            ));
        }
        b.push(Msg::Records(
            token("b"),
            vec![Record::Heartbeat(Offset(140))],
        ));
        b.push(Msg::Finished(token("b")));
        out.insert(token("b"), b);
        let mut c = vec![];
        for ts in (112..130).step_by(3) {
            c.push(Msg::Records(
                token("c"),
                vec![data(ts, "x", 1, 2, 3, &narrow)],
            ));
        }
        c.push(Msg::Records(
            token("c"),
            vec![Record::Heartbeat(Offset(140))],
        ));
        c.push(Msg::Finished(token("c")));
        out.insert(token("c"), c);
        out
    }

    /// Runs the reader loop over `partitions()` until `end`, with `fail`
    /// replacing partition `c`'s last message by a failure.
    fn run(max_batch: usize, fail: bool) -> (Vec<Event>, Result<(), String>) {
        let ctx = Context::new("cs", Dialect::GoogleSql, vec![table()], 1000);
        let mut parts = partitions();
        if fail {
            let c = parts.get_mut(&Some(Arc::from("c"))).unwrap();
            *c.last_mut().unwrap() = Msg::Failed(Error::Protocol("failed".into()));
        }
        let open = |token: Option<Arc<str>>, _start| -> PartitionStream {
            Box::pin(stream::iter(parts.remove(&token).expect("started once")))
        };
        let (tx, mut rx) = mpsc::channel(1024);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let result = runtime.block_on(run_partitions(
            &ctx,
            Offset(100),
            Some(Offset(150)),
            tx,
            max_batch,
            u64::MAX,
            open,
        ));
        let mut events = Vec::new();
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }
        (events, result.map_err(|e| e.to_string()))
    }

    #[test] // allow(test-attribute)
    fn batching_changes_only_how_often_progress_is_reported() {
        for fail in [false, true] {
            let (one, one_result) = run(1, fail);
            let progress = |events: &[Event]| -> Vec<Offset> {
                events
                    .iter()
                    .filter_map(|e| match e {
                        Event::Progress(p) => Some(*p),
                        _ => None,
                    })
                    .collect()
            };
            let rest = |events: &[Event]| -> Vec<Event> {
                events
                    .iter()
                    .filter(|e| !matches!(e, Event::Progress(_)))
                    .cloned()
                    .collect()
            };
            assert_eq!(one_result.is_err(), fail);
            // Each offset from 115 on adds column `b` for keys 1 and 2, and
            // drops it again for key 3.
            let widths: Vec<usize> = rest(&one)
                .iter()
                .filter_map(|e| match e {
                    Event::Schema { columns, .. } => Some(columns.len()),
                    _ => None,
                })
                .collect();
            if !fail {
                assert_eq!(widths, [3, 2].repeat(5));
            }
            for max_batch in [2, 3, MAX_BATCH] {
                let (batched, result) = run(max_batch, fail);
                assert_eq!(result, one_result);
                assert_eq!(rest(&batched), rest(&one), "max_batch {max_batch}");
                let (all, some) = (progress(&one), progress(&batched));
                assert!(some.iter().all(|p| all.contains(p)), "{some:?} {all:?}");
                assert_eq!(some.last(), all.last());
                if max_batch == MAX_BATCH {
                    assert!(some.len() < all.len(), "{some:?} {all:?}");
                }
            }
        }
    }

    /// Runs the reader loop over a root partition that hands off to a dense
    /// partition, with a one-change transaction every µs from 1000 to 20999,
    /// and a sparse one, with one every 10µs. Every message holds one record.
    /// A query opened at `start` returns the partition's records at or after
    /// it, as Spanner does. Returns the events, how many queries were opened,
    /// and the most change records buffered at once.
    fn run_skewed(read_ahead: u64) -> (Vec<Event>, usize, usize) {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let ctx = Context::new("cs", Dialect::GoogleSql, vec![table()], 1000);
        let columns: Arc<[Column]> = table().columns.into();
        let records = move |token: &str| -> Vec<Record> {
            let step = if token == "dense" { 1 } else { 10 };
            let id = if token == "dense" { 1 } else { 2 };
            (1000..21000)
                .step_by(step)
                .map(|ts| data(ts, &format!("{token}{ts}"), 0, 1, id, &columns))
                .collect()
        };
        // Records the reader kept, counted when it asks for the next message:
        // it never polls a parked partition's query again. And changes the
        // consumer received.
        let kept = Arc::new(AtomicUsize::new(0));
        let received = Arc::new(AtomicUsize::new(0));
        let max_buffered = Arc::new(AtomicUsize::new(0));
        let mut opened = 0;
        let open = |token: Option<Arc<str>>, start: Offset| -> PartitionStream {
            opened += 1;
            let Some(token) = token else {
                let children = Record::ChildPartitions {
                    start: Offset(1000),
                    tokens: vec![Arc::from("dense"), Arc::from("sparse")],
                };
                return Box::pin(stream::iter([
                    Msg::Records(None, vec![children]),
                    Msg::Finished(None),
                ]));
            };
            let mut msgs: Vec<Msg> = records(&token)
                .into_iter()
                .filter(|r| matches!(r, Record::Data(d) if d.commit_ts >= start))
                .map(|r| Msg::Records(Some(Arc::clone(&token)), vec![r]))
                .collect();
            msgs.push(Msg::Records(
                Some(Arc::clone(&token)),
                vec![Record::Heartbeat(Offset(21000))],
            ));
            msgs.push(Msg::Finished(Some(token)));
            let (kept, received, max_buffered) = (
                Arc::clone(&kept),
                Arc::clone(&received),
                Arc::clone(&max_buffered),
            );
            let mut last_was_data = false;
            Box::pin(stream::iter(msgs).map(move |msg| {
                if last_was_data {
                    let buffered =
                        kept.fetch_add(1, Ordering::Relaxed) + 1 - received.load(Ordering::Relaxed);
                    max_buffered.fetch_max(buffered, Ordering::Relaxed);
                }
                last_was_data =
                    matches!(&msg, Msg::Records(_, r) if matches!(r[..], [Record::Data(_)]));
                msg
            }))
        };
        // A channel of one sends each event only once the one before it was
        // received, so `received` lags the reader by at most one event.
        let (tx, mut rx) = mpsc::channel(1);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let read = run_partitions(
            &ctx,
            Offset(1000),
            Some(Offset(21001)),
            tx,
            MAX_BATCH,
            read_ahead,
            open,
        );
        let write = async {
            let mut events = Vec::new();
            while let Some(event) = rx.recv().await {
                if let Event::Transaction { changes, .. } = &event {
                    received.fetch_add(changes.len(), Ordering::Relaxed);
                }
                events.push(event);
            }
            events
        };
        let (result, events) = runtime.block_on(futures::future::join(read, write));
        result.unwrap();
        (events, opened, max_buffered.load(Ordering::Relaxed))
    }

    #[test] // allow(test-attribute)
    fn parking_bounds_buffered_records_without_changing_output() {
        let transactions = |events: &[Event]| -> Vec<Event> {
            events
                .iter()
                .filter(|e| !matches!(e, Event::Progress(_)))
                .cloned()
                .collect()
        };
        let (unbounded, unbounded_opened, unbounded_max) = run_skewed(u64::MAX);
        let (bounded, bounded_opened, bounded_max) = run_skewed(100);

        // Reading both partitions evenly gets the sparse one far ahead.
        assert_eq!(unbounded_opened, 3);
        assert!(unbounded_max > 1000, "{unbounded_max}");
        // A 100µs window holds about 100 dense and 10 sparse records, and the
        // reader counts at most one record per partition late.
        assert!(bounded_opened > 3, "{bounded_opened}");
        assert!(bounded_max <= 100 + 10 + 2, "{bounded_max}");

        let expected: Vec<u64> = (1000..21000).collect();
        let offsets: Vec<u64> = transactions(&bounded)
            .iter()
            .map(|e| match e {
                Event::Transaction { offset, .. } => offset.0,
                other => panic!("unexpected event {other:?}"),
            })
            .collect();
        assert_eq!(offsets, expected);
        assert_eq!(transactions(&bounded), transactions(&unbounded));
        assert_eq!(bounded.last(), Some(&Event::Progress(Offset(21001))));
        assert_eq!(unbounded.last(), bounded.last());
    }
}
