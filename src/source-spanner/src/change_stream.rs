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

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures::stream::{self, SelectAll, Stream, StreamExt};
use google_cloud_spanner::client::DatabaseClient;
use google_cloud_spanner::model;
use google_cloud_spanner::result::ResultSet;
use google_cloud_spanner::statement::Statement;
use google_cloud_spanner::value::Value as SpannerValue;
use mz_source_sdk::Offset;
use mz_source_sdk::catalog::Column;
use mz_source_sdk::reader::ChangeKind;
use mz_source_sdk::types::{Key, Row, Value};
use serde_json::Value as JsonValue;
use tokio::sync::mpsc;
use tokio::time::{Instant, Interval};

use crate::client::{Dialect, SpannerClient};
use crate::error::Error;
use crate::types::{
    CommitTs, TableSchema, cmp_values, column_type_from_record_type, decode, offset_to_timestamp,
    parse_offset,
};

/// Change stream reader settings.
#[derive(Clone, Debug)]
pub struct ChangeStreamOptions {
    /// How often an idle partition reports a heartbeat. This bounds how
    /// stale [`Event::Progress`] gets when nothing is written. Spanner
    /// accepts 100ms to 300s.
    pub heartbeat: Duration,
    /// How often to recheck the change stream options and table schemas,
    /// which change records do not report, after checking them once when
    /// reading starts. `None` disables the checks.
    pub revalidate_interval: Option<Duration>,
}

impl ChangeStreamOptions {
    pub const DEFAULT: ChangeStreamOptions = ChangeStreamOptions {
        heartbeat: Duration::from_secs(1),
        revalidate_interval: Some(Duration::from_secs(60)),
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
    options: ChangeStreamOptions,
}

/// What partition queries need to decode records.
#[derive(Debug)]
struct Context {
    stream: String,
    dialect: Dialect,
    tables: Vec<TableSchema>,
    /// Maps a change record `table_name` to its index in `tables`.
    by_name: BTreeMap<String, usize>,
    heartbeat_millis: i64,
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
        let by_name = tables
            .iter()
            .enumerate()
            .map(|(i, t)| (t.qualified_name(), i))
            .collect();
        let ctx = Context {
            stream: stream.to_string(),
            dialect: client.dialect(),
            tables,
            by_name,
            heartbeat_millis,
        };
        Ok(ChangeStreamReader {
            client,
            ctx: Arc::new(ctx),
            options,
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
    pub async fn run(
        &self,
        start: Offset,
        end: Option<Offset>,
        events: mpsc::Sender<Event>,
    ) -> Result<(), Error> {
        if end.is_some_and(|end| end <= start) {
            return Ok(());
        }
        let mut partitions = SelectAll::new();
        // Running partitions and their frontiers. `None` is the initial
        // partition-token-NULL query.
        let mut live: BTreeMap<Option<Arc<str>>, Offset> = BTreeMap::new();
        let mut started: BTreeSet<Arc<str>> = BTreeSet::new();
        let mut pending = Pending::default();
        let mut reported = start;
        let mut declared: Vec<Vec<Column>> =
            self.ctx.tables.iter().map(|t| t.columns.clone()).collect();
        let mut revalidate = self
            .options
            .revalidate_interval
            .map(|i| tokio::time::interval_at(Instant::now() + i, i));
        // Dropped and untracked tables leave no trace in the stream, so a
        // reader started after such a change reports it before reading.
        if revalidate.is_some() {
            self.revalidate().await?;
        }

        live.insert(None, start);
        partitions.push(self.partition_stream(None, start, end));

        loop {
            let msg = tokio::select! {
                msg = partitions.next() => msg,
                () = tick(&mut revalidate) => {
                    self.revalidate().await?;
                    continue;
                }
            };
            match msg {
                Some(Msg::Records(token, records)) => {
                    for record in records {
                        match record {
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
                                            stream = %self.ctx.stream, start = %CommitTs(start),
                                            token = %child, "starting change stream partition"
                                        );
                                        live.insert(Some(Arc::clone(&child)), start);
                                        partitions.push(self.partition_stream(
                                            Some(child),
                                            start,
                                            end,
                                        ));
                                    }
                                }
                            }
                        }
                    }
                }
                Some(Msg::Finished(token)) => {
                    live.remove(&token);
                }
                Some(Msg::Failed(err)) => return Err(err),
                // Every stream ends with `Finished` or `Failed`, so no
                // streams are left only once every partition is removed.
                None if live.is_empty() => {}
                None => {
                    return Err(Error::Protocol(
                        "partition queries ended while partitions were live".into(),
                    ));
                }
            }

            let frontier = match (live.values().min(), end) {
                (Some(f), Some(end)) => (*f).min(end),
                (Some(f), None) => *f,
                (None, Some(end)) => end,
                (None, None) => {
                    return Err(Error::Protocol(
                        "every partition ended without child partitions".into(),
                    ));
                }
            };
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
            if end.is_some_and(|end| reported >= end) {
                return Ok(());
            }
        }
    }

    fn partition_stream(
        &self,
        token: Option<Arc<str>>,
        start: Offset,
        end: Option<Offset>,
    ) -> PartitionStream {
        partition_stream(
            self.client.db().clone(),
            Arc::clone(&self.ctx),
            token,
            start,
            end,
        )
    }

    async fn revalidate(&self) -> Result<(), Error> {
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

async fn tick(interval: &mut Option<Interval>) {
    match interval {
        Some(interval) => {
            interval.tick().await;
        }
        None => std::future::pending().await,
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

fn advance(live: &mut BTreeMap<Option<Arc<str>>, Offset>, token: &Option<Arc<str>>, to: Offset) {
    if let Some(frontier) = live.get_mut(token) {
        *frontier = (*frontier).max(to);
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
    let mut params: Vec<SpannerValue> = vec![offset_to_timestamp(start)?.into()];
    let mut next_param = |value: SpannerValue| {
        params.push(value);
        dialect.param(params.len())
    };
    let end = match end {
        Some(end) => next_param(offset_to_timestamp(end)?.into()),
        None => match dialect {
            Dialect::GoogleSql => "NULL".into(),
            Dialect::PostgreSql => "NULL::timestamptz".into(),
        },
    };
    let token = match token {
        Some(token) => next_param(token.to_string().into()),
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
    for (i, value) in params.into_iter().enumerate() {
        builder = builder.add_param(format!("p{}", i + 1), value);
    }
    Ok(builder.build())
}

enum Msg {
    Records(Option<Arc<str>>, Vec<Record>),
    Finished(Option<Arc<str>>),
    Failed(Error),
}

#[derive(Debug)]
enum Record {
    Data(DataRecord),
    Heartbeat(Offset),
    ChildPartitions {
        start: Offset,
        tokens: Vec<Arc<str>>,
    },
}

/// A decoded data change record.
#[derive(Debug)]
struct DataRecord {
    commit_ts: Offset,
    transaction_id: String,
    record_sequence: u64,
    records_in_transaction: u64,
    /// `None` for tables that are not ingested, whose records still count
    /// towards `records_in_transaction`.
    table: Option<usize>,
    /// The columns of the rows in `changes`, in table order. `None` for
    /// deletes, which carry only keys.
    columns: Option<Arc<[Column]>>,
    /// Each change with its key's values.
    changes: Vec<(Vec<Value>, ChangeKind)>,
}

type PartitionStream = Pin<Box<dyn Stream<Item = Msg> + Send>>;

enum PartitionState {
    Start,
    Reading(ResultSet, Option<model::Type>),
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
            let (mut rs, mut ty) = match state {
                PartitionState::Done => return None,
                PartitionState::Reading(rs, ty) => (rs, ty),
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
                        Ok(rs) => (rs, None),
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
                    match parse_row(&ctx, row.raw_values(), ty.as_ref()) {
                        Ok(records) => Some((
                            Msg::Records(token, records),
                            PartitionState::Reading(rs, ty),
                        )),
                        Err(e) => failed(e),
                    }
                }
            }
        }
    }))
}

/// Parses one result row into records. GoogleSQL rows hold an
/// `ARRAY<STRUCT<...>>` that is converted to JSON by field name. PostgreSQL
/// rows hold the same structure as JSONB text.
fn parse_row(
    ctx: &Context,
    values: &[SpannerValue],
    ty: Option<&model::Type>,
) -> Result<Vec<Record>, Error> {
    let value = values
        .first()
        .ok_or_else(|| Error::Protocol("empty change stream row".into()))?;
    let json = match ctx.dialect {
        Dialect::GoogleSql => {
            let ty = ty.ok_or_else(|| Error::Protocol("change stream row has no type".into()))?;
            proto_to_json(value, ty)
        }
        Dialect::PostgreSql => {
            let text = value
                .as_str()
                .ok_or_else(|| Error::Protocol("PostgreSQL change record is not text".into()))?;
            serde_json::from_str(text)
                .map_err(|e| Error::Protocol(format!("invalid change record JSON: {e}")))?
        }
    };
    let mut out = Vec::new();
    for change_record in items(Some(&json)) {
        for d in items(change_record.get("data_change_record")) {
            out.push(Record::Data(parse_data_record(ctx, d)?));
        }
        for h in items(change_record.get("heartbeat_record")) {
            out.push(Record::Heartbeat(timestamp_field(h, "timestamp")?));
        }
        for c in items(change_record.get("child_partitions_record")) {
            let start = timestamp_field(c, "start_timestamp")?;
            let mut tokens = Vec::new();
            for child in items(c.get("child_partitions")) {
                tokens.push(Arc::from(str_field(child, "token")?));
            }
            out.push(Record::ChildPartitions { start, tokens });
        }
    }
    Ok(out)
}

fn parse_data_record(ctx: &Context, d: &JsonValue) -> Result<DataRecord, Error> {
    let commit_ts = timestamp_field(d, "commit_timestamp")?;
    let transaction_id = str_field(d, "server_transaction_id")?.to_string();
    let record_sequence = u64_field(d, "record_sequence")?;
    let records_in_transaction = u64_field(d, "number_of_records_in_transaction")?;
    let table_name = str_field(d, "table_name")?;
    let mut record = DataRecord {
        commit_ts,
        transaction_id,
        record_sequence,
        records_in_transaction,
        table: None,
        columns: None,
        changes: Vec::new(),
    };
    let Some(&table_idx) = ctx.by_name.get(table_name) else {
        return Ok(record);
    };
    let table = &ctx.tables[table_idx];
    record.table = Some(table_idx);

    let value_capture_type = str_field(d, "value_capture_type")?;
    if !matches!(value_capture_type, "NEW_ROW" | "NEW_ROW_AND_OLD_VALUES") {
        return Err(Error::InvalidChangeStream {
            stream: ctx.stream.clone(),
            problems: vec![format!(
                "change stream {} now uses {value_capture_type}; Materialize requires NEW_ROW",
                ctx.stream
            )],
            fixes: vec![
                ctx.dialect
                    .alter_change_stream(&ctx.stream, "value_capture_type = 'NEW_ROW'"),
            ],
        });
    }
    let is_delete = match str_field(d, "mod_type")? {
        "DELETE" => true,
        "INSERT" | "UPDATE" => false,
        other => return Err(Error::Protocol(format!("unknown mod_type {other}"))),
    };
    // Primary keys cannot change, so keys always decode as discovered.
    let key_columns: Vec<&Column> = table.key.iter().map(|&i| &table.columns[i]).collect();
    let row_columns = if is_delete {
        Vec::new()
    } else {
        record_columns(d)?
    };
    let field = |source: &JsonValue, column: &Column| -> Result<Value, Error> {
        let wire = source.get(&column.name).ok_or_else(|| {
            Error::Protocol(format!(
                "change record of {} has no value for column {}",
                table.qualified_name(),
                column.name
            ))
        })?;
        decode(&column.ty, wire).map_err(|detail| Error::Decode {
            table: table.qualified_name(),
            column: column.name.clone(),
            detail,
        })
    };

    for m in items(d.get("mods")) {
        let keys = embedded_json(m.get("keys"))?;
        let key = key_columns
            .iter()
            .map(|c| field(&keys, c))
            .collect::<Result<Vec<_>, _>>()?;
        let kind = if is_delete {
            ChangeKind::Delete(Key(key.clone()))
        } else {
            let new_values = embedded_json(m.get("new_values"))?;
            let row = row_columns
                .iter()
                .map(|(column, is_key)| field(if *is_key { &keys } else { &new_values }, column))
                .collect::<Result<_, _>>()?;
            ChangeKind::Upsert(Row(row))
        };
        record.changes.push((key, kind));
    }
    if !is_delete {
        record.columns = Some(row_columns.into_iter().map(|(c, _)| c).collect());
    }
    Ok(record)
}

/// The columns a record lists, in table order, and whether each is part of
/// the key. Columns of unsupported types are left out, as discovery does.
fn record_columns(d: &JsonValue) -> Result<Vec<(Column, bool)>, Error> {
    let mut columns = Vec::new();
    for c in items(d.get("column_types")) {
        let name = str_field(c, "name")?;
        let Some(ty) = column_type_from_record_type(&*embedded_json(c.get("type"))?) else {
            continue;
        };
        let position = u64_field(c, "ordinal_position")?;
        let is_key = c.get("is_primary_key").and_then(|k| k.as_bool()) == Some(true);
        let column = Column {
            name: name.to_string(),
            ty,
            nullable: true,
        };
        columns.push((position, column, is_key));
    }
    columns.sort_by_key(|(position, _, _)| *position);
    Ok(columns
        .into_iter()
        .map(|(_, column, is_key)| (column, is_key))
        .collect())
}

/// Converts a GoogleSQL protobuf value to JSON, turning structs into objects
/// keyed by field name.
fn proto_to_json(v: &SpannerValue, ty: &model::Type) -> JsonValue {
    if v.is_null() {
        return JsonValue::Null;
    }
    match ty.code {
        model::TypeCode::Array => {
            let elements = v.as_list().map(|l| {
                l.iter()
                    .map(|e| match ty.array_element_type.as_deref() {
                        Some(t) => proto_to_json(e, t),
                        None => scalar_to_json(e),
                    })
                    .collect()
            });
            JsonValue::Array(elements.unwrap_or_default())
        }
        model::TypeCode::Struct => {
            let mut object = serde_json::Map::new();
            if let (Some(st), Some(list)) = (ty.struct_type.as_deref(), v.as_list()) {
                for (i, field) in st.fields.iter().enumerate() {
                    if let (Some(value), Some(field_ty)) = (list.get(i), field.r#type.as_deref()) {
                        object.insert(field.name.clone(), proto_to_json(value, field_ty));
                    }
                }
            }
            JsonValue::Object(object)
        }
        _ => scalar_to_json(v),
    }
}

fn scalar_to_json(v: &SpannerValue) -> JsonValue {
    if let Some(s) = v.as_str() {
        JsonValue::String(s.to_string())
    } else if let Some(b) = v.as_bool() {
        JsonValue::Bool(b)
    } else if let Some(n) = v.as_f64() {
        serde_json::Number::from_f64(n).map_or(JsonValue::Null, JsonValue::Number)
    } else if let Some(l) = v.as_list() {
        JsonValue::Array(l.iter().map(scalar_to_json).collect())
    } else {
        JsonValue::Null
    }
}

/// The elements of a JSON array, a single object, or nothing for null.
fn items(v: Option<&JsonValue>) -> impl Iterator<Item = &JsonValue> {
    let slice: &[JsonValue] = match v {
        Some(JsonValue::Array(a)) => a,
        Some(v @ JsonValue::Object(_)) => std::slice::from_ref(v),
        _ => &[],
    };
    slice.iter()
}

/// GoogleSQL nests JSON-typed fields (`keys`, `new_values`, `type`) as JSON
/// text. PostgreSQL inlines them.
fn embedded_json(v: Option<&JsonValue>) -> Result<Cow<'_, JsonValue>, Error> {
    match v {
        Some(JsonValue::String(text)) => serde_json::from_str(text)
            .map(Cow::Owned)
            .map_err(|e| Error::Protocol(format!("invalid JSON in change record: {e}"))),
        Some(v) => Ok(Cow::Borrowed(v)),
        None => Err(Error::Protocol(
            "change record is missing a JSON field".into(),
        )),
    }
}

fn str_field<'a>(v: &'a JsonValue, name: &str) -> Result<&'a str, Error> {
    v.get(name)
        .and_then(|f| f.as_str())
        .ok_or_else(|| Error::Protocol(format!("change record has no string field {name}")))
}

/// GoogleSQL encodes INT64 fields as strings, PostgreSQL as numbers.
fn u64_field(v: &JsonValue, name: &str) -> Result<u64, Error> {
    let field = v.get(name);
    field
        .and_then(|f| f.as_u64())
        .or_else(|| field.and_then(|f| f.as_str()).and_then(|s| s.parse().ok()))
        .ok_or_else(|| Error::Protocol(format!("change record has no integer field {name}")))
}

fn timestamp_field(v: &JsonValue, name: &str) -> Result<Offset, Error> {
    parse_offset(str_field(v, name)?).map_err(Error::Protocol)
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
    use mz_source_sdk::types::DataType;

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

    #[test] // allow(test-attribute)
    fn parses_googlesql_and_postgres_records_alike() {
        let ctx = |dialect| Context {
            stream: "cs".into(),
            dialect,
            tables: vec![table()],
            by_name: [("t".to_string(), 0)].into_iter().collect(),
            heartbeat_millis: 1000,
        };
        // GoogleSQL nests JSON as text and encodes INT64 as strings.
        let google = serde_json::json!({
            "commit_timestamp": "2026-12-03T05:41:14.841538Z",
            "record_sequence": "00000001",
            "server_transaction_id": "17",
            "table_name": "t",
            "column_types": [
                {"name": "a", "type": "{\"code\":\"STRING\"}", "is_primary_key": false, "ordinal_position": "2"},
                {"name": "id", "type": "{\"code\":\"INT64\"}", "is_primary_key": true, "ordinal_position": "1"}
            ],
            "mods": [{"keys": "{\"id\":\"1\"}", "new_values": "{\"a\":\"x\"}", "old_values": "{}"}],
            "mod_type": "UPDATE",
            "value_capture_type": "NEW_ROW",
            "number_of_records_in_transaction": "2"
        });
        // PostgreSQL inlines JSON and encodes counts as numbers.
        let postgres = serde_json::json!({
            "commit_timestamp": "2026-12-03T05:41:14.841538+00:00",
            "record_sequence": "00000001",
            "server_transaction_id": "17",
            "table_name": "t",
            "column_types": [
                {"name": "id", "type": {"code": "INT64"}, "is_primary_key": true, "ordinal_position": 1},
                {"name": "a", "type": {"code": "STRING"}, "is_primary_key": false, "ordinal_position": 2}
            ],
            "mods": [{"keys": {"id": "1"}, "new_values": {"a": "x"}, "old_values": {}}],
            "mod_type": "UPDATE",
            "value_capture_type": "NEW_ROW",
            "number_of_records_in_transaction": 2
        });
        let g = parse_data_record(&ctx(Dialect::GoogleSql), &google).unwrap();
        let p = parse_data_record(&ctx(Dialect::PostgreSql), &postgres).unwrap();
        for r in [&g, &p] {
            assert_eq!(
                r.commit_ts,
                parse_offset("2026-12-03T05:41:14.841538Z").unwrap()
            );
            assert_eq!(r.record_sequence, 1);
            assert_eq!(r.records_in_transaction, 2);
            assert_eq!(r.changes, vec![(vec![Value::Int64(1)], upsert(1, "x"))]);
            assert_eq!(
                redeclare(&table().columns, r.columns.as_deref().unwrap()),
                None
            );
        }

        // A dropped column shows up as a record with fewer columns.
        let mut dropped = google.clone();
        dropped["column_types"] = serde_json::json!([
            {"name": "id", "type": "{\"code\":\"INT64\"}", "is_primary_key": true, "ordinal_position": "1"}
        ]);
        let r = parse_data_record(&ctx(Dialect::GoogleSql), &dropped).unwrap();
        assert_eq!(
            redeclare(&table().columns, r.columns.as_deref().unwrap()),
            Some(vec![Column {
                nullable: false,
                ..column("id", DataType::Int64)
            }])
        );
        assert_eq!(
            r.changes[0].1,
            ChangeKind::Upsert(Row(vec![Value::Int64(1)]))
        );

        let mut deleted = google.clone();
        deleted["mod_type"] = "DELETE".into();
        let r = parse_data_record(&ctx(Dialect::GoogleSql), &deleted).unwrap();
        assert_eq!(r.columns, None);
        assert_eq!(r.changes, vec![(vec![Value::Int64(1)], delete(1))]);

        let mut old_values = google;
        old_values["value_capture_type"] = "OLD_AND_NEW_VALUES".into();
        assert!(matches!(
            parse_data_record(&ctx(Dialect::GoogleSql), &old_values),
            Err(Error::InvalidChangeStream { .. })
        ));
    }
}
