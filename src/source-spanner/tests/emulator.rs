// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Tests against the Spanner emulator.
//!
//! Set `SPANNER_EMULATOR_HOST` to the emulator's gRPC `host:port`. Its REST
//! gateway, used to create instances and databases, is
//! `SPANNER_EMULATOR_REST_HOST`, by default the gRPC port plus 10 (9010 and
//! 9020 in the emulator image). Without `SPANNER_EMULATOR_HOST` every test
//! passes without running.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use async_trait::async_trait;
use google_cloud_auth::credentials::anonymous;
use google_cloud_spanner::client::{DatabaseClient, Spanner};
use google_cloud_spanner::statement::Statement;
use mz_source_sdk::catalog::{ChangeShape, Column, Discovery, TableDesc, TableRef};
use mz_source_sdk::config::{Config, ConfigValue};
use mz_source_sdk::reader::{
    Change, ChangeKind, ChangeWriter, SnapshotTable, SnapshotWriter, TableId,
};
use mz_source_sdk::testkit::{Mutation, Upstream, UpstreamError, conformance};
use mz_source_sdk::types::{DataType, Date, Key, Row, Timestamp, Value};
use mz_source_sdk::validate::{self, ChangeChecker, Projection, SnapshotChecker};
use mz_source_sdk::{
    ConnectorError, ErrorKind, ErrorScope, Offset, OpenRequest, OptionScope, ReaderTable,
    SnapshotMode, SourceConnector, SourceReader,
};
use mz_source_spanner::{
    Auth, CONNECTOR, ChangeStreamOptions, ChangeStreamReader, ConnectionConfig, Dialect, Error,
    Event, SpannerClient, SpannerConnector, TableSchema,
};
use serde_json::json;
use tokio::sync::mpsc;

const PROJECT: &str = "test-project";
const INSTANCE: &str = "source-spanner-tests";

/// The frontier just past `offset`.
fn next(offset: Offset) -> Offset {
    Offset(offset.0 + 1)
}

/// The last offset below frontier `frontier`.
fn prev(frontier: Offset) -> Offset {
    Offset(frontier.0 - 1)
}

struct Emulator {
    grpc: String,
    rest: String,
    http: reqwest::Client,
}

fn emulator() -> Option<Emulator> {
    let Ok(grpc) = std::env::var("SPANNER_EMULATOR_HOST") else {
        eprintln!("SPANNER_EMULATOR_HOST is not set; skipping the emulator test");
        return None;
    };
    let rest = std::env::var("SPANNER_EMULATOR_REST_HOST").unwrap_or_else(|_| {
        let (host, port) = grpc.rsplit_once(':').expect("host:port");
        let port: u16 = port.parse().expect("numeric port");
        format!("{host}:{}", port + 10)
    });
    Some(Emulator {
        grpc,
        rest,
        http: reqwest::Client::new(),
    })
}

/// A fresh database on the emulator.
struct TestDb {
    emulator: Emulator,
    name: String,
    client: SpannerClient,
    writer: DatabaseClient,
}

impl Emulator {
    fn url(&self, path: &str) -> String {
        format!("http://{}/v1/{path}", self.rest)
    }

    async fn wait(&self, op: serde_json::Value) -> anyhow::Result<()> {
        let mut op = op;
        loop {
            if let Some(err) = op.get("error") {
                bail!("operation failed: {err}");
            }
            if op.get("name").is_none() {
                bail!("request failed: {op}");
            }
            if op.get("done").and_then(|d| d.as_bool()) == Some(true) {
                return Ok(());
            }
            let name = op["name"]
                .as_str()
                .context("operation has no name")?
                .to_string();
            tokio::time::sleep(Duration::from_millis(50)).await;
            op = self.http.get(self.url(&name)).send().await?.json().await?;
        }
    }

    async fn database(self, dialect: Dialect, ddl: &[&str]) -> anyhow::Result<TestDb> {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let instance = format!("projects/{PROJECT}/instances/{INSTANCE}");
        // Creating an existing instance fails harmlessly.
        self.http
            .post(self.url(&format!("projects/{PROJECT}/instances")))
            .json(&json!({
                "instanceId": INSTANCE,
                "instance": {
                    "config": format!("projects/{PROJECT}/instanceConfigs/emulator-config"),
                    "displayName": INSTANCE,
                    "nodeCount": 1,
                },
            }))
            .send()
            .await?;
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let name = format!(
            "db{}x{}",
            nanos % 1_000_000_000_000,
            COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        let body = match dialect {
            Dialect::GoogleSql => json!({"createStatement": format!("CREATE DATABASE `{name}`")}),
            Dialect::PostgreSql => json!({
                "createStatement": format!("CREATE DATABASE \"{name}\""),
                "databaseDialect": "POSTGRESQL",
            }),
        };
        let op: serde_json::Value = self
            .http
            .post(self.url(&format!("{instance}/databases")))
            .json(&body)
            .send()
            .await?
            .json()
            .await?;
        self.wait(op).await.context("creating the database")?;

        let client = SpannerClient::connect(&ConnectionConfig {
            project: PROJECT.into(),
            instance: INSTANCE.into(),
            database: name.clone(),
            auth: Auth::Emulator {
                host: self.grpc.clone(),
            },
        })
        .await?;
        let spanner = Spanner::builder()
            .with_endpoint(format!("http://{}", self.grpc))
            .with_credentials(anonymous::Builder::new().build())
            .build()
            .await?;
        let writer = spanner
            .database_client(format!("{instance}/databases/{name}"))
            .build()
            .await?;
        let db = TestDb {
            emulator: self,
            name,
            client,
            writer,
        };
        db.ddl(ddl).await?;
        Ok(db)
    }
}

impl TestDb {
    async fn ddl(&self, statements: &[&str]) -> anyhow::Result<()> {
        if statements.is_empty() {
            return Ok(());
        }
        let e = &self.emulator;
        let path = format!(
            "projects/{PROJECT}/instances/{INSTANCE}/databases/{}/ddl",
            self.name
        );
        let op: serde_json::Value = e
            .http
            .patch(e.url(&path))
            .json(&json!({ "statements": statements }))
            .send()
            .await?
            .json()
            .await?;
        e.wait(op).await.with_context(|| format!("{statements:?}"))
    }

    /// Runs DML statements in one read-write transaction and returns its
    /// commit timestamp.
    async fn exec(&self, statements: &[String]) -> anyhow::Result<Offset> {
        let result = self
            .writer
            .read_write_transaction()
            .build()
            .run(async |tx| {
                for s in statements {
                    tx.execute_update(Statement::builder(s.clone()).build())
                        .await?;
                }
                Ok(())
            })
            .await?;
        let ts = result.commit_timestamp().context("no commit timestamp")?;
        let micros = ts.seconds() * 1_000_000 + i64::from(ts.nanos() / 1_000);
        Ok(Offset(u64::try_from(micros)?))
    }

    async fn tables(&self, names: &[&str]) -> anyhow::Result<Vec<TableSchema>> {
        let all = self.client.list_tables().await?;
        names
            .iter()
            .map(|n| {
                all.iter()
                    .find(|t| t.schema.reference[1] == *n)
                    .map(|t| t.schema.clone())
                    .with_context(|| format!("table {n} not found"))
            })
            .collect()
    }
}

fn s(statements: &[&str]) -> Vec<String> {
    statements.iter().map(|s| s.to_string()).collect()
}

/// Ingested state: (table index, formatted key) -> row.
type State = BTreeMap<(usize, String), Vec<Value>>;

fn key_of(table: &TableSchema, change: &ChangeKind) -> String {
    match change {
        ChangeKind::Upsert(Row(row)) => format!(
            "{:?}",
            table.key.iter().map(|&i| &row[i]).collect::<Vec<_>>()
        ),
        ChangeKind::Delete(Key(key)) => format!("{:?}", key.iter().collect::<Vec<_>>()),
        other => panic!("unexpected change {other:?}"),
    }
}

fn apply(state: &mut State, tables: &[TableSchema], changes: &[(usize, ChangeKind)]) {
    for (t, change) in changes {
        let key = (*t, key_of(&tables[*t], change));
        match change {
            ChangeKind::Upsert(row) => {
                state.insert(key, row.0.clone());
            }
            _ => {
                state.remove(&key);
            }
        }
    }
}

async fn snapshot(
    client: &SpannerClient,
    tables: &[TableSchema],
    at: Offset,
) -> anyhow::Result<State> {
    let mut state = State::new();
    for partition in client.plan_snapshot(tables, at).await? {
        let table = &tables[partition.table_idx];
        let mut rows = client.read_snapshot_partition(&partition, table).await?;
        while let Some(row) = rows.next().await {
            let change = ChangeKind::Upsert(row?);
            apply(&mut state, tables, &[(partition.table_idx, change)]);
        }
    }
    Ok(state)
}

/// What a reader emitted before it stopped.
#[derive(Default)]
struct Collected {
    transactions: Vec<(Offset, Vec<(usize, ChangeKind)>)>,
    schemas: Vec<(usize, Vec<Column>)>,
    progress: Vec<Offset>,
}

impl Collected {
    fn last_progress(&self) -> Option<Offset> {
        self.progress.last().copied()
    }

    /// Transactions below the last progress offset: what a restart from
    /// that offset would not read again.
    fn durable(&self) -> Vec<(Offset, Vec<(usize, ChangeKind)>)> {
        let Some(f) = self.last_progress() else {
            return Vec::new();
        };
        self.transactions
            .iter()
            .filter(|(o, _)| *o < f)
            .cloned()
            .collect()
    }
}

/// Runs `reader` and collects events until it returns, or until `stop_after`
/// elapses.
async fn collect(
    reader: &ChangeStreamReader,
    start: Offset,
    end: Option<Offset>,
    stop_after: Option<Duration>,
) -> (Result<(), Error>, Collected) {
    let (tx, mut rx) = mpsc::channel(1024);
    let deadline = stop_after.map(|d| Instant::now() + d);
    let run = reader.run(start, end, tx);
    let consume = async move {
        let mut out = Collected::default();
        while let Some(event) = rx.recv().await {
            match event {
                Event::Transaction { offset, changes } => {
                    if let Some(last) = out.transactions.last() {
                        assert!(offset > last.0, "transaction offsets must increase");
                    }
                    if let Some(p) = out.last_progress() {
                        assert!(offset >= p, "transaction {offset} below progress {p}");
                    }
                    out.transactions.push((offset, changes));
                }
                Event::Schema { table, columns } => out.schemas.push((table, columns)),
                Event::Progress(p) => {
                    if let Some(last) = out.last_progress() {
                        assert!(p > last, "progress must increase");
                    }
                    out.progress.push(p);
                }
            }
            if deadline.is_some_and(|d| Instant::now() >= d) {
                break;
            }
        }
        out
    };
    tokio::join!(run, consume)
}

fn options() -> ChangeStreamOptions {
    ChangeStreamOptions {
        heartbeat: Duration::from_millis(500),
        revalidate_interval: Some(Duration::from_secs(5)),
    }
}

#[tokio::test(flavor = "multi_thread")] // allow(test-attribute)
async fn snapshot_then_stream_reproduces_final_state() -> anyhow::Result<()> {
    let Some(emulator) = emulator() else {
        return Ok(());
    };
    let db = emulator
        .database(
            Dialect::GoogleSql,
            &[
                "CREATE TABLE t1 (id INT64 NOT NULL, a STRING(MAX), b INT64) PRIMARY KEY (id)",
                "CREATE TABLE t2 (k STRING(MAX) NOT NULL, v FLOAT64) PRIMARY KEY (k)",
                "CREATE CHANGE STREAM cs FOR t1, t2 OPTIONS (value_capture_type = 'NEW_ROW')",
            ],
        )
        .await?;
    let tables = db.tables(&["t1", "t2"]).await?;
    db.client.discover_tables("cs").await?;

    db.exec(&s(&[
        "INSERT INTO t1 (id, a, b) VALUES (1, 'one', 10), (2, 'two', 20), (3, 'three', 30)",
        "INSERT INTO t2 (k, v) VALUES ('x', 1.5), ('y', 2.5)",
    ]))
    .await?;
    let t = db.client.current_timestamp().await?;
    let mut state = snapshot(&db.client, &tables, t).await?;
    assert_eq!(state.len(), 5);

    db.exec(&s(&["UPDATE t1 SET a = 'ONE' WHERE id = 1"]))
        .await?;
    let delete_ts = db.exec(&s(&["DELETE FROM t1 WHERE id = 2"])).await?;
    db.exec(&s(&[
        "INSERT INTO t1 (id, a, b) VALUES (4, 'four', NULL)",
        "UPDATE t2 SET v = -0.25 WHERE k = 'x'",
        "DELETE FROM t2 WHERE k = 'y'",
    ]))
    .await?;
    let last = db.exec(&s(&["UPDATE t1 SET b = 31 WHERE id = 3"])).await?;

    let reader = ChangeStreamReader::new(db.client.clone(), "cs", tables.clone(), options())?;
    let (result, collected) = collect(&reader, next(t), Some(next(last)), None).await;
    result?;
    assert_eq!(collected.last_progress(), Some(next(last)));
    assert_eq!(collected.transactions.len(), 4);
    let deletes: Vec<_> = collected
        .transactions
        .iter()
        .filter(|(o, _)| *o == delete_ts)
        .flat_map(|(_, c)| c.clone())
        .collect();
    assert_eq!(
        deletes,
        vec![(0, ChangeKind::Delete(Key(vec![Value::Int64(2)])))]
    );
    for (_, changes) in &collected.transactions {
        apply(&mut state, &tables, changes);
    }

    let expected = snapshot(&db.client, &tables, last).await?;
    assert_eq!(state, expected);
    assert_eq!(
        expected.get(&(0, format!("{:?}", vec![&Value::Int64(4)]))),
        Some(&vec![
            Value::Int64(4),
            Value::Text("four".into()),
            Value::Null
        ])
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")] // allow(test-attribute)
async fn multi_table_transactions_are_atomic_and_coalesced() -> anyhow::Result<()> {
    let Some(emulator) = emulator() else {
        return Ok(());
    };
    let db = emulator
        .database(
            Dialect::GoogleSql,
            &[
                "CREATE TABLE t1 (id INT64 NOT NULL, a STRING(MAX)) PRIMARY KEY (id)",
                "CREATE TABLE t2 (id INT64 NOT NULL, a STRING(MAX)) PRIMARY KEY (id)",
                "CREATE TABLE untracked (id INT64 NOT NULL) PRIMARY KEY (id)",
                "CREATE CHANGE STREAM cs FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')",
            ],
        )
        .await?;
    // `untracked` is in the stream but not ingested. Its records still count
    // towards number_of_records_in_transaction.
    let tables = db.tables(&["t1", "t2"]).await?;
    let start = db.client.current_timestamp().await?;
    let commit = db
        .exec(&s(&[
            "INSERT INTO t1 (id, a) VALUES (1, 'first'), (2, 'x')",
            "INSERT INTO t2 (id, a) VALUES (1, 'other table')",
            "INSERT INTO untracked (id) VALUES (1)",
            "UPDATE t1 SET a = 'second' WHERE id = 1",
            "UPDATE t1 SET a = 'third' WHERE id = 1",
        ]))
        .await?;
    let insert_then_delete = db
        .exec(&s(&[
            "INSERT INTO t2 (id, a) VALUES (2, 'gone')",
            "DELETE FROM t1 WHERE id = 2",
            "DELETE FROM t2 WHERE id = 2",
        ]))
        .await?;

    let reader = ChangeStreamReader::new(db.client.clone(), "cs", tables, options())?;
    let end = next(insert_then_delete);
    let (result, collected) = collect(&reader, start, Some(end), None).await;
    result?;
    let row = |id, a: &str| ChangeKind::Upsert(Row(vec![Value::Int64(id), Value::Text(a.into())]));
    assert_eq!(
        collected.transactions,
        vec![
            (
                commit,
                vec![
                    (0, row(1, "third")),
                    (0, row(2, "x")),
                    (1, row(1, "other table"))
                ]
            ),
            // The insert and delete of t2 row 2 in one transaction leave no
            // record at all.
            (
                insert_then_delete,
                vec![(0, ChangeKind::Delete(Key(vec![Value::Int64(2)])))]
            ),
        ]
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")] // allow(test-attribute)
async fn all_types_round_trip_through_snapshot_and_stream() -> anyhow::Result<()> {
    let Some(emulator) = emulator() else {
        return Ok(());
    };
    let db = emulator
        .database(
            Dialect::GoogleSql,
            &[
                "CREATE TABLE types (
                    id INT64 NOT NULL, b BOOL, i INT64, f32 FLOAT32, f64 FLOAT64, n NUMERIC,
                    s STRING(MAX), s10 STRING(10), byt BYTES(MAX), d DATE, ts TIMESTAMP,
                    j JSON, u UUID, arr_i ARRAY<INT64>, arr_s ARRAY<STRING(MAX)>,
                    arr_f ARRAY<FLOAT64>, arr_n ARRAY<NUMERIC>, arr_d ARRAY<DATE>,
                    arr_ts ARRAY<TIMESTAMP>, arr_b ARRAY<BYTES(MAX)>, arr_j ARRAY<JSON>,
                    gen INT64 AS (id * 2) STORED
                ) PRIMARY KEY (id)",
                "CREATE CHANGE STREAM cs FOR types OPTIONS (value_capture_type = 'NEW_ROW')",
            ],
        )
        .await?;
    let discovered = db.client.list_tables().await?;
    let types = discovered
        .iter()
        .find(|t| t.schema.reference[1] == "types")
        .context("types table")?;
    assert_eq!(
        types
            .excluded_columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["gen"]
    );
    let tables = vec![types.schema.clone()];

    let start = db.client.current_timestamp().await?;
    let insert = db
        .exec(&s(&[
            "INSERT INTO types (id, b, i, f32, f64, n, s, s10, byt, d, ts, j, u, arr_i, arr_s,
                arr_f, arr_n, arr_d, arr_ts, arr_b, arr_j) VALUES (
                1, true, 9007199254740993, CAST(1.5 AS FLOAT32), -2.75e-300,
                NUMERIC '12345678901234567890123456789.123456789', 'héllo \"q\" 🦀', 'short',
                b'\\x00\\xffabc', DATE '2024-02-29', TIMESTAMP '2024-01-01T00:00:00.123456789Z',
                JSON '{\"b\": 1, \"a\": [1, 2.5, null, \"x\"]}',
                CAST('123e4567-e89b-12d3-a456-426614174000' AS UUID), [1, -2, 3], ['a', ''],
                [0.5, -0.0], [NUMERIC '-1.5'], [DATE '0001-01-01', DATE '9999-12-31'],
                [TIMESTAMP '1970-01-01T00:00:00Z'], [b'', b'z'], [JSON '{\"k\": true}'])",
            "INSERT INTO types (id) VALUES (2)",
            "INSERT INTO types (id, i, f64, s, arr_i) VALUES
                (3, -9223372036854775808, 1.7976931348623157e308, '', [])",
        ]))
        .await?;
    let update = db
        .exec(&s(&[
            "UPDATE types SET s = 'updated', d = NULL WHERE id = 1",
        ]))
        .await?;

    let reader = ChangeStreamReader::new(db.client.clone(), "cs", tables.clone(), options())?;
    let (result, collected) = collect(&reader, start, Some(next(update)), None).await;
    result?;
    assert_eq!(collected.transactions.len(), 2);

    // Each transaction's rows must equal a snapshot read at its commit timestamp.
    for (offset, changes) in &collected.transactions {
        let mut streamed = State::new();
        apply(&mut streamed, &tables, changes);
        let snap = snapshot(&db.client, &tables, *offset).await?;
        for (key, row) in &streamed {
            assert_eq!(Some(row), snap.get(key), "row {key:?} at {offset}");
        }
        if *offset == insert {
            assert_eq!(streamed.len(), 3);
        }
    }
    let snap = snapshot(&db.client, &tables, update).await?;
    let row1 = snap
        .get(&(0, format!("{:?}", vec![&Value::Int64(1)])))
        .context("row 1")?;
    let col = |name: &str| {
        tables[0]
            .columns
            .iter()
            .position(|c| c.name == name)
            .unwrap()
    };
    assert_eq!(row1[col("i")], Value::Int64(9007199254740993));
    assert_eq!(
        row1[col("ts")],
        Value::TimestampTz(Timestamp {
            seconds: 1704067200,
            nanos: 123456789
        })
    );
    assert_eq!(
        row1[col("byt")],
        Value::Bytes(vec![0, 0xff, b'a', b'b', b'c'])
    );
    assert_eq!(
        row1[col("u")],
        Value::Uuid([
            0x12, 0x3e, 0x45, 0x67, 0xe8, 0x9b, 0x12, 0xd3, 0xa4, 0x56, 0x42, 0x66, 0x14, 0x17,
            0x40, 0x00
        ])
    );
    assert_eq!(
        row1[col("arr_d")],
        Value::Array(vec![
            Value::Date(Date { days: -719162 }),
            Value::Date(Date { days: 2932896 })
        ])
    );
    assert_eq!(row1[col("d")], Value::Null);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")] // allow(test-attribute)
async fn resume_from_progress_under_partition_churn() -> anyhow::Result<()> {
    let Some(emulator) = emulator() else {
        return Ok(());
    };
    let db = emulator
        .database(
            Dialect::GoogleSql,
            &[
                "CREATE TABLE ta (id INT64 NOT NULL, a STRING(MAX), n INT64) PRIMARY KEY (id)",
                "CREATE TABLE tb (id INT64 NOT NULL, a STRING(MAX), n INT64) PRIMARY KEY (id)",
                "CREATE CHANGE STREAM cs FOR ta, tb OPTIONS (value_capture_type = 'NEW_ROW')",
            ],
        )
        .await?;
    let tables = db.tables(&["ta", "tb"]).await?;
    let start = db.client.current_timestamp().await?;

    // A random workload of multi-table upserts and deletes. Each transaction
    // touches distinct keys and deletes only rows that exist, so every
    // transaction produces at least one record.
    let workload = async {
        let mut rng = 0x2545_f491_4f6c_dd1d_u64;
        let mut next = move |n: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % n
        };
        let mut present: BTreeSet<(usize, u64)> = BTreeSet::new();
        let mut commits = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(50);
        let mut i = 0;
        while Instant::now() < deadline {
            let mut touched = BTreeSet::new();
            let mut statements = Vec::new();
            for _ in 0..=next(3) {
                let table = usize::try_from(next(2)).unwrap();
                let id = next(20);
                if !touched.insert((table, id)) {
                    continue;
                }
                let name = ["ta", "tb"][table];
                if present.contains(&(table, id)) && next(4) == 0 {
                    statements.push(format!("DELETE FROM {name} WHERE id = {id}"));
                    present.remove(&(table, id));
                } else {
                    statements.push(format!(
                        "INSERT OR UPDATE INTO {name} (id, a, n) VALUES ({id}, 'v{i}', {i})"
                    ));
                    present.insert((table, id));
                }
            }
            commits.push(db.exec(&statements).await?);
            i += 1;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        anyhow::Ok(commits)
    };

    // The first reader stops after 25 seconds, mid-workload.
    let reader = ChangeStreamReader::new(db.client.clone(), "cs", tables.clone(), options())?;
    let first = collect(&reader, start, None, Some(Duration::from_secs(25)));
    let (commits, (result, first)) = tokio::join!(workload, first);
    let commits = commits?;
    result?;
    let resume = first
        .last_progress()
        .context("first reader made no progress")?;

    // The second reader resumes from the first one's last progress.
    let end = next(*commits.last().context("no commits")?);
    let (result, second) = collect(&reader, resume, Some(end), None).await;
    result?;

    let mut released: Vec<_> = first.durable();
    released.extend(second.transactions.iter().cloned());
    let offsets: Vec<Offset> = released.iter().map(|(o, _)| *o).collect();
    let unique: BTreeSet<Offset> = offsets.iter().copied().collect();
    assert_eq!(unique.len(), offsets.len(), "duplicate transactions");
    let expected: BTreeSet<Offset> = commits.iter().copied().collect();
    assert_eq!(unique, expected, "missing or extra transactions");
    assert!(offsets.windows(2).all(|w| w[0] < w[1]), "out of order");

    let mut state = State::new();
    for (_, changes) in &released {
        apply(&mut state, &tables, changes);
    }
    assert_eq!(state, snapshot(&db.client, &tables, prev(end)).await?);
    eprintln!(
        "released {} transactions over {} commits, resumed at {resume}",
        released.len(),
        commits.len()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")] // allow(test-attribute)
async fn discovery_follows_the_stream_and_rejects_bad_options() -> anyhow::Result<()> {
    let Some(emulator) = emulator() else {
        return Ok(());
    };
    let db = emulator
        .database(
            Dialect::GoogleSql,
            &[
                "CREATE TABLE t (id INT64 NOT NULL, a STRING(MAX), b INT64) PRIMARY KEY (id)",
                "CREATE TABLE other (id INT64 NOT NULL) PRIMARY KEY (id)",
                "CREATE TABLE t2 (id INT64 NOT NULL, a STRING(MAX), b INT64) PRIMARY KEY (id)",
                "CREATE CHANGE STREAM cs_default FOR t",
                "CREATE CHANGE STREAM cs_ok FOR t OPTIONS (value_capture_type = 'NEW_ROW', \
                 retention_period = '36h')",
                "CREATE CHANGE STREAM cs_cols FOR t(a) OPTIONS (value_capture_type = 'NEW_ROW')",
                // The emulator allows three streams per table.
                "CREATE CHANGE STREAM cs_mutable FOR t2 OPTIONS (value_capture_type = 'NEW_ROW', \
                 partition_mode = 'MUTABLE_KEY_RANGE', exclude_delete = true)",
            ],
        )
        .await?;
    let names = |tables: &[mz_source_spanner::DiscoveredTable]| {
        tables
            .iter()
            .map(|t| {
                let columns: Vec<_> = t.schema.columns.iter().map(|c| c.name.clone()).collect();
                (t.schema.table_name().to_string(), columns)
            })
            .collect::<Vec<_>>()
    };

    let info = db.client.change_stream("cs_ok").await?;
    assert_eq!(info.value_capture_type, "NEW_ROW");
    assert_eq!(info.retention, Some(Duration::from_secs(36 * 3600)));
    // Only tracked tables are discovered.
    let tables = db.client.discover_tables("cs_ok").await?;
    assert_eq!(
        names(&tables),
        vec![("t".to_string(), vec!["id".into(), "a".into(), "b".into()])]
    );

    // Only tracked columns, plus the key, are discovered.
    let tables = db.client.discover_tables("cs_cols").await?;
    assert_eq!(
        names(&tables),
        vec![("t".to_string(), vec!["id".into(), "a".into()])]
    );
    assert_eq!(tables[0].excluded_columns[0].name, "b");

    let err = db.client.discover_tables("cs_default").await.unwrap_err();
    assert!(!err.is_transient());
    assert_eq!(
        err.to_string(),
        "change stream cs_default uses OLD_AND_NEW_VALUES; Materialize requires NEW_ROW"
    );
    let Error::InvalidChangeStream { fixes, .. } = &err else {
        panic!("unexpected error {err}");
    };
    assert_eq!(
        fixes,
        &["ALTER CHANGE STREAM cs_default SET OPTIONS (value_capture_type = 'NEW_ROW')"]
    );

    // NOTE: the emulator lists only string options in
    // information_schema.change_stream_options, so exclude_delete goes
    // unnoticed here.
    let err = db.client.discover_tables("cs_mutable").await.unwrap_err();
    let Error::InvalidChangeStream { problems, .. } = &err else {
        panic!("unexpected error {err}");
    };
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(problems[0].contains("MUTABLE_KEY_RANGE"), "{err}");
    // A reader also rejects the stream's record format on its own. The
    // emulator rejects unbounded reads of these streams, hence the end.
    let t2 = db.tables(&["t2"]).await?;
    let reader = ChangeStreamReader::new(db.client.clone(), "cs_mutable", t2, options())?;
    let start = db.client.current_timestamp().await?;
    let (result, _) = collect(&reader, start, Some(next(start)), None).await;
    assert!(
        matches!(&result, Err(Error::InvalidChangeStream { problems, .. }) if problems[0].contains("MUTABLE_KEY_RANGE")),
        "{result:?}"
    );

    let err = db.client.discover_tables("nope").await.unwrap_err();
    assert!(matches!(err, Error::ChangeStreamNotFound(_)), "{err}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")] // allow(test-attribute)
async fn schema_changes_and_definite_stream_errors() -> anyhow::Result<()> {
    let Some(emulator) = emulator() else {
        return Ok(());
    };
    let db = emulator
        .database(
            Dialect::GoogleSql,
            &[
                "CREATE TABLE t (id INT64 NOT NULL, a STRING(MAX), b INT64) PRIMARY KEY (id)",
                "CREATE TABLE u (id INT64 NOT NULL) PRIMARY KEY (id)",
                "CREATE CHANGE STREAM cs FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')",
            ],
        )
        .await?;
    let tables = db.tables(&["t", "u"]).await?;
    let no_revalidation = ChangeStreamOptions {
        revalidate_interval: None,
        ..options()
    };
    let reader = ChangeStreamReader::new(db.client.clone(), "cs", tables.clone(), no_revalidation)?;

    // Before the stream existed.
    let (result, _) = collect(&reader, Offset(1_000_000), None, None).await;
    assert!(
        matches!(result, Err(Error::StartOutsideRetention { .. })),
        "{result:?}"
    );

    // Added and dropped columns change the rows' columns, which the reader
    // declares before the first row in the new shape.
    let start = db.client.current_timestamp().await?;
    db.ddl(&["ALTER TABLE t ADD COLUMN c BYTES(MAX)"]).await?;
    let added = db
        .exec(&s(&[
            "INSERT INTO t (id, a, b, c) VALUES (1, 'x', 2, b'z')",
        ]))
        .await?;
    db.ddl(&["ALTER TABLE t DROP COLUMN b"]).await?;
    let dropped = db.exec(&s(&["UPDATE t SET a = 'y' WHERE id = 1"])).await?;
    let (result, collected) = collect(&reader, start, Some(next(dropped)), None).await;
    result?;
    let names = |columns: &[Column]| columns.iter().map(|c| c.name.clone()).collect::<Vec<_>>();
    assert_eq!(
        collected
            .schemas
            .iter()
            .map(|(t, columns)| (*t, names(columns)))
            .collect::<Vec<_>>(),
        vec![
            (0, vec!["id".into(), "a".into(), "b".into(), "c".into()]),
            (0, vec!["id".into(), "a".into(), "c".into()]),
        ]
    );
    // NOT NULL carries over for known columns.
    assert!(!collected.schemas[0].1[0].nullable);
    assert_eq!(
        collected.transactions,
        vec![
            (
                added,
                vec![(
                    0,
                    ChangeKind::Upsert(Row(vec![
                        Value::Int64(1),
                        Value::Text("x".into()),
                        Value::Int64(2),
                        Value::Bytes(b"z".to_vec()),
                    ]))
                )]
            ),
            (
                dropped,
                vec![(
                    0,
                    ChangeKind::Upsert(Row(vec![
                        Value::Int64(1),
                        Value::Text("y".into()),
                        Value::Bytes(b"z".to_vec()),
                    ]))
                )]
            ),
        ]
    );

    // A dropped table leaves no record. Revalidation notices.
    db.ddl(&["DROP TABLE u"]).await?;
    let revalidating = ChangeStreamReader::new(db.client.clone(), "cs", tables, options())?;
    let (result, _) = collect(&revalidating, next(dropped), None, None).await;
    assert!(
        matches!(&result, Err(Error::TableUnavailable { table: 1, detail, .. }) if detail == "was dropped"),
        "{result:?}"
    );

    // A stream dropped while being read.
    let tables = db.tables(&["t"]).await?;
    let reader = ChangeStreamReader::new(
        db.client.clone(),
        "cs",
        tables,
        ChangeStreamOptions {
            revalidate_interval: None,
            ..options()
        },
    )?;
    let start = db.client.current_timestamp().await?;
    let drop_stream = async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        db.ddl(&["DROP CHANGE STREAM cs"]).await
    };
    let ((result, _), dropped) = tokio::join!(collect(&reader, start, None, None), drop_stream);
    dropped?;
    assert!(
        matches!(result, Err(Error::ChangeStreamNotFound(_))),
        "{result:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")] // allow(test-attribute)
async fn postgres_dialect_round_trip() -> anyhow::Result<()> {
    let Some(emulator) = emulator() else {
        return Ok(());
    };
    let db = emulator
        .database(
            Dialect::PostgreSql,
            &[
                "CREATE TABLE pt (id bigint NOT NULL PRIMARY KEY, b boolean, f8 double precision, \
                 n numeric, s varchar, byt bytea, d date, ts timestamptz, j jsonb, arr bigint[])",
                "CREATE CHANGE STREAM pcs FOR pt WITH (value_capture_type = 'NEW_ROW')",
            ],
        )
        .await?;
    assert_eq!(db.client.dialect(), Dialect::PostgreSql);
    let tables = db.tables(&["pt"]).await?;
    assert_eq!(tables[0].reference, vec!["public".to_string(), "pt".into()]);
    db.client.discover_tables("pcs").await?;

    db.exec(&s(&["INSERT INTO pt (id, s) VALUES (1, 'before')"]))
        .await?;
    let t = db.client.current_timestamp().await?;
    let mut state = snapshot(&db.client, &tables, t).await?;
    db.exec(&s(&[
        "INSERT INTO pt (id, b, f8, n, s, byt, d, ts, j, arr) VALUES (2, true, 1.25, \
         123456789012345678901234567890123456789012.0000000001, 'héllo', '\\x00ff'::bytea, \
         '2024-02-29', '2024-01-01T00:00:00.123456Z', '{\"b\": 1, \"a\": [1, 2.5]}', \
         ARRAY[1, 2, 3])",
        "UPDATE pt SET s = 'after' WHERE id = 1",
    ]))
    .await?;
    let last = db.exec(&s(&["DELETE FROM pt WHERE id = 1"])).await?;

    let reader = ChangeStreamReader::new(db.client.clone(), "pcs", tables.clone(), options())?;
    let (result, collected) = collect(&reader, next(t), Some(next(last)), None).await;
    result?;
    assert_eq!(collected.transactions.len(), 2);
    for (_, changes) in &collected.transactions {
        apply(&mut state, &tables, changes);
    }
    assert_eq!(state, snapshot(&db.client, &tables, last).await?);
    assert_eq!(state.len(), 1);
    Ok(())
}

// The connector, driven through the SDK traits as Materialize drives it.

impl TestDb {
    fn connection(&self) -> Config {
        let mut config = Config::new();
        config.insert("PROJECT", ConfigValue::Text(PROJECT.into()));
        config.insert("INSTANCE", ConfigValue::Text(INSTANCE.into()));
        config.insert("DATABASE", ConfigValue::Text(self.name.clone()));
        config.insert(
            "EMULATOR HOST",
            ConfigValue::Text(self.emulator.grpc.clone()),
        );
        config
    }
}

fn source(stream: &str) -> Config {
    let mut config = Config::new();
    config.insert("CHANGE STREAM", ConfigValue::Text(stream.into()));
    config
}

/// Discovers the source's tables, checks the result against the contract,
/// and assigns them the given ids in discovery order.
async fn reader_tables(
    connector: &dyn SourceConnector,
    db: &TestDb,
    stream: &str,
    ids: &[u32],
) -> anyhow::Result<Vec<ReaderTable>> {
    connector.validate_config(OptionScope::Connection, &db.connection())?;
    connector.validate_config(OptionScope::Source, &source(stream))?;
    connector.check_connection(&db.connection()).await?;
    let Discovery { tables } = connector
        .discover(&db.connection(), &source(stream))
        .await?;
    validate::discovery(
        SnapshotMode::ExactAt,
        &Discovery {
            tables: tables.clone(),
        },
    )
    .map_err(ConnectorError::from)?;
    assert_eq!(tables.len(), ids.len(), "{tables:?}");
    let mut out = Vec::new();
    for (i, desc) in tables.into_iter().enumerate() {
        out.push(ReaderTable {
            id: TableId(ids[i]),
            reference: desc.reference,
            columns: desc.columns,
            shape: desc.shape,
            details: desc.details,
            options: Config::new(),
        });
    }
    validate::reader_tables(SnapshotMode::ExactAt, &out).map_err(ConnectorError::from)?;
    Ok(out)
}

/// Plays Materialize's part: checks every writer call with
/// `mz_source_sdk::validate`, projects rows onto the discovered columns, and
/// applies changes once the stream's frontier passes them, so that dropping
/// a stream loses exactly what Materialize would not have committed.
struct Driver {
    tables: Vec<ReaderTable>,
    /// Rows by formatted key, in the order of each table's discovered columns.
    contents: BTreeMap<TableId, BTreeMap<String, Row>>,
    /// Every applied change, by offset.
    log: BTreeMap<Offset, Vec<Change>>,
    frontier: Offset,
}

impl Driver {
    fn new(tables: Vec<ReaderTable>, frontier: Offset) -> Driver {
        Driver {
            contents: tables.iter().map(|t| (t.id, BTreeMap::new())).collect(),
            tables,
            log: BTreeMap::new(),
            frontier,
        }
    }

    fn table(&self, id: TableId) -> &ReaderTable {
        self.tables
            .iter()
            .find(|t| t.id == id)
            .expect("known table")
    }

    fn apply(&mut self, change: &Change) {
        let ChangeShape::Upsert { key } = &self.table(change.table).shape else {
            panic!("Spanner tables are upserts");
        };
        let key: Vec<&Value> = match &change.kind {
            ChangeKind::Upsert(row) => key.iter().map(|&i| &row.0[i]).collect(),
            ChangeKind::Delete(Key(key)) => key.iter().collect(),
            other => panic!("Spanner tables are upserts, got {other:?}"),
        };
        let key = format!("{key:?}");
        let contents = self.contents.get_mut(&change.table).expect("known table");
        match &change.kind {
            ChangeKind::Upsert(row) => contents.insert(key, row.clone()),
            _ => contents.remove(&key),
        };
    }

    /// Snapshots every table at the driver's frontier.
    async fn snapshot(&mut self, reader: &dyn SourceReader) -> Result<(), ConnectorError> {
        let requested: Vec<_> = self
            .tables
            .iter()
            .map(|t| SnapshotTable {
                table: t.id,
                frontier: self.frontier,
            })
            .collect();
        let checker = SnapshotChecker::new(SnapshotMode::ExactAt, &self.tables, &requested);
        let mut out = SnapshotOut {
            driver: self,
            checker,
        };
        reader.snapshot(&requested, &mut out).await?;
        out.checker.returned()?;
        Ok(())
    }

    /// Streams from the driver's frontier until `stop_at`, if given, or until
    /// the reader fails. Reaching `stop_at` returns `Ok`.
    async fn stream(
        &mut self,
        reader: &dyn SourceReader,
        stop_at: Option<Offset>,
    ) -> Result<(), ConnectorError> {
        let from = self.frontier;
        let projections = self
            .tables
            .iter()
            .map(|t| {
                let projection = Projection::new(t.id, &t.columns, &t.columns).expect("identity");
                (t.id, projection)
            })
            .collect();
        let mut out = StreamOut {
            checker: ChangeChecker::new(&self.tables, from),
            driver: self,
            projections,
            pending: Vec::new(),
            stop_at,
        };
        match reader.stream(from, &mut out).await {
            Err(e) if e.message() == STOP => Ok(()),
            Ok(()) => panic!("a Spanner stream never ends"),
            Err(e) => Err(e),
        }
    }
}

const STOP: &str = "the test driver reached its stop frontier";

struct SnapshotOut<'a> {
    driver: &'a mut Driver,
    checker: SnapshotChecker,
}

#[async_trait]
impl SnapshotWriter for SnapshotOut<'_> {
    async fn start(&mut self, table: TableId, frontier: Offset) -> Result<(), ConnectorError> {
        Ok(self.checker.start(table, frontier)?)
    }

    async fn schema(&mut self, table: TableId, columns: Vec<Column>) -> Result<(), ConnectorError> {
        Ok(self.checker.schema(table, &columns)?)
    }

    async fn rows(&mut self, table: TableId, rows: Vec<Row>) -> Result<(), ConnectorError> {
        self.checker.rows(table, &rows)?;
        for row in rows {
            self.driver.apply(&Change {
                table,
                kind: ChangeKind::Upsert(row),
            });
        }
        Ok(())
    }

    async fn finish(&mut self, table: TableId) -> Result<(), ConnectorError> {
        Ok(self.checker.finish(table)?)
    }
}

struct StreamOut<'a> {
    driver: &'a mut Driver,
    checker: ChangeChecker,
    projections: BTreeMap<TableId, Projection>,
    /// Projected changes not yet below the frontier.
    pending: Vec<(Offset, Vec<Change>)>,
    stop_at: Option<Offset>,
}

impl StreamOut<'_> {
    fn commit(&mut self) -> Result<(), ConnectorError> {
        let frontier = self.checker.frontier();
        let (done, pending) = std::mem::take(&mut self.pending)
            .into_iter()
            .partition(|(offset, _)| *offset < frontier);
        self.pending = pending;
        for (offset, changes) in done {
            for change in &changes {
                self.driver.apply(change);
            }
            self.driver.log.entry(offset).or_default().extend(changes);
        }
        self.driver.frontier = self.driver.frontier.max(frontier);
        match self.stop_at {
            Some(stop) if self.driver.frontier >= stop => Err(ConnectorError::transient(STOP)),
            _ => Ok(()),
        }
    }
}

#[async_trait]
impl ChangeWriter for StreamOut<'_> {
    async fn schema(&mut self, table: TableId, columns: Vec<Column>) -> Result<(), ConnectorError> {
        self.checker.schema(table, &columns)?;
        let ingested = &self.driver.table(table).columns;
        let projection = Projection::new(table, ingested, &columns)?;
        self.projections.insert(table, projection);
        Ok(())
    }

    async fn changes(
        &mut self,
        offset: Offset,
        changes: Vec<Change>,
    ) -> Result<(), ConnectorError> {
        self.checker.changes(offset, &changes)?;
        let changes = changes
            .into_iter()
            .map(|change| {
                let kind = match change.kind {
                    ChangeKind::Upsert(row) => {
                        ChangeKind::Upsert(self.projections[&change.table].apply(&row))
                    }
                    other => other,
                };
                Change {
                    table: change.table,
                    kind,
                }
            })
            .collect();
        self.pending.push((offset, changes));
        self.commit()
    }

    async fn progress(&mut self, frontier: Offset) -> Result<(), ConnectorError> {
        self.checker.progress(frontier)?;
        self.commit()
    }
}

/// The driver's contents in the shape of [`snapshot`]'s state, with tables
/// numbered in `ids` order.
fn driver_state(driver: &Driver, ids: &[u32]) -> State {
    let mut state = State::new();
    for (i, id) in ids.iter().enumerate() {
        for (key, row) in &driver.contents[&TableId(*id)] {
            state.insert((i, key.clone()), row.0.clone());
        }
    }
    state
}

async fn open(
    connector: &dyn SourceConnector,
    db: &TestDb,
    stream: &str,
    tables: &[ReaderTable],
) -> anyhow::Result<Box<dyn SourceReader>> {
    let request = OpenRequest {
        connection: db.connection(),
        source: source(stream),
        // Reversed, so the reader cannot rely on Materialize's order.
        tables: tables.iter().rev().cloned().collect(),
    };
    Ok(connector.open(request).await?)
}

#[tokio::test(flavor = "multi_thread")] // allow(test-attribute)
async fn connector_is_exactly_once_and_deterministic_across_restarts() -> anyhow::Result<()> {
    let Some(emulator) = emulator() else {
        return Ok(());
    };
    let db = emulator
        .database(
            Dialect::GoogleSql,
            &[
                "CREATE TABLE Singers (id INT64 NOT NULL, name STRING(MAX), u UUID, \
                 ts TIMESTAMP, tags ARRAY<INT64>) PRIMARY KEY (id)",
                "CREATE TABLE Albums (singer INT64 NOT NULL, album INT64 NOT NULL, \
                 title STRING(MAX)) PRIMARY KEY (singer, album)",
                "CREATE CHANGE STREAM mz_stream FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')",
            ],
        )
        .await?;
    let connector = SpannerConnector::with_options(options());
    let ids = [20, 10];
    let tables = reader_tables(&connector, &db, "mz_stream", &ids).await?;
    let references: Vec<_> = tables.iter().map(|t| t.reference.clone()).collect();
    assert_eq!(
        references,
        vec![
            TableRef(vec!["Albums".into()]),
            TableRef(vec!["Singers".into()])
        ]
    );
    let oracle_tables = db.tables(&["Albums", "Singers"]).await?;

    db.exec(&s(&[
        "INSERT INTO Singers (id, name, u, ts, tags) VALUES (1, 'seed', \
         CAST('123e4567-e89b-12d3-a456-426614174000' AS UUID), \
         TIMESTAMP '2024-01-01T00:00:00.123456789Z', [1, 2])",
        "INSERT INTO Albums (singer, album, title) VALUES (1, 1, 'first')",
    ]))
    .await?;
    let snapshot_frontier = connector
        .upstream_frontier(&db.connection(), &source("mz_stream"))
        .await?;

    // A random workload over both tables. Each transaction touches distinct
    // keys and deletes only rows that exist, so it produces a record.
    let workload = async {
        let mut rng = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next_rand = move |n: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % n
        };
        let mut present: BTreeSet<(u64, u64)> = [(0, 1), (1, 1)].into_iter().collect();
        let mut commits = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(35);
        let mut i = 0;
        while Instant::now() < deadline {
            let mut touched = BTreeSet::new();
            let mut statements = Vec::new();
            for _ in 0..=next_rand(3) {
                let table = next_rand(2);
                let id = next_rand(12) + 1;
                if !touched.insert((table, id)) {
                    continue;
                }
                if present.contains(&(table, id)) && next_rand(4) == 0 {
                    statements.push(match table {
                        0 => format!("DELETE FROM Singers WHERE id = {id}"),
                        _ => format!("DELETE FROM Albums WHERE singer = {id} AND album = {id}"),
                    });
                    present.remove(&(table, id));
                } else {
                    statements.push(match table {
                        0 => format!(
                            "INSERT OR UPDATE INTO Singers (id, name, u, ts, tags) VALUES \
                             ({id}, 'v{i}', CAST('00000000-0000-0000-0000-{i:012x}' AS UUID), \
                             TIMESTAMP_ADD(TIMESTAMP '2024-01-01T00:00:00.000000001Z', \
                             INTERVAL {i} SECOND), [{i}, NULL])"
                        ),
                        _ => format!(
                            "INSERT OR UPDATE INTO Albums (singer, album, title) VALUES \
                             ({id}, {id}, 'title {i}')"
                        ),
                    });
                    present.insert((table, id));
                }
            }
            commits.push(db.exec(&statements).await?);
            i += 1;
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        anyhow::Ok(commits)
    };

    // Snapshot and stream, dropping the reader twice while the workload runs.
    let restarts = async {
        let mut driver = Driver::new(tables.clone(), snapshot_frontier);
        let reader = open(&connector, &db, "mz_stream", &tables).await?;
        driver.snapshot(reader.as_ref()).await?;
        assert_eq!(
            driver_state(&driver, &ids),
            snapshot(&db.client, &oracle_tables, prev(snapshot_frontier)).await?,
            "snapshot at {snapshot_frontier:?}"
        );
        let mut resumed_at = Vec::new();
        for _ in 0..2 {
            let reader = open(&connector, &db, "mz_stream", &tables).await?;
            let stream = driver.stream(reader.as_ref(), None);
            if let Ok(result) = tokio::time::timeout(Duration::from_secs(12), stream).await {
                bail!("the stream stopped on its own: {result:?}");
            }
            resumed_at.push(driver.frontier);
        }
        anyhow::Ok((driver, resumed_at))
    };
    let (commits, restarted) = tokio::join!(workload, restarts);
    let commits = commits?;
    let (mut driver, resumed_at) = restarted?;
    let end = next(*commits.last().context("no commits")?);
    let reader = open(&connector, &db, "mz_stream", &tables).await?;
    driver.stream(reader.as_ref(), Some(end)).await?;
    assert!(driver.frontier >= end);

    // Exactly once: every commit applied once, and the result equals the
    // upstream at the end.
    let expected: BTreeSet<Offset> = commits.iter().copied().collect();
    let applied: BTreeSet<Offset> = driver.log.keys().copied().collect();
    assert_eq!(applied, expected, "missing or extra transactions");
    let at_end = prev(driver.frontier);
    assert_eq!(
        driver_state(&driver, &ids),
        snapshot(&db.client, &oracle_tables, at_end).await?
    );

    // Deterministic: one uninterrupted read of the same history yields the
    // same changes at the same offsets.
    let mut replay = Driver::new(tables.clone(), snapshot_frontier);
    let reader = open(&CONNECTOR, &db, "mz_stream", &tables).await?;
    replay.stream(reader.as_ref(), Some(end)).await?;
    let truncate = |log: &BTreeMap<Offset, Vec<Change>>| {
        log.range(..end)
            .map(|(o, c)| (*o, c.clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(truncate(&driver.log), truncate(&replay.log));
    eprintln!(
        "applied {} transactions, resumed at {resumed_at:?}, ended at {end:?}",
        applied.len()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")] // allow(test-attribute)
async fn connector_reports_schema_changes_and_definite_errors() -> anyhow::Result<()> {
    let Some(emulator) = emulator() else {
        return Ok(());
    };
    let db = emulator
        .database(
            Dialect::GoogleSql,
            &[
                "CREATE TABLE t (id INT64 NOT NULL, a STRING(MAX), b INT64) PRIMARY KEY (id)",
                "CREATE TABLE u (id INT64 NOT NULL) PRIMARY KEY (id)",
                "CREATE TABLE gone (id INT64 NOT NULL) PRIMARY KEY (id)",
                "CREATE CHANGE STREAM mz_stream FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')",
                "CREATE CHANGE STREAM old_values FOR t",
            ],
        )
        .await?;
    // A misconfigured stream fails discovery with the fix in the hint.
    let err = CONNECTOR
        .discover(&db.connection(), &source("old_values"))
        .await
        .unwrap_err();
    assert!(err.message().contains("uses OLD_AND_NEW_VALUES"), "{err}");
    assert!(
        err.hint().is_some_and(|h| h.contains(
            "ALTER CHANGE STREAM old_values SET OPTIONS (value_capture_type = 'NEW_ROW')"
        )),
        "{err}"
    );
    let err = CONNECTOR
        .discover(&db.connection(), &source("missing"))
        .await
        .unwrap_err();
    assert!(
        err.hint()
            .is_some_and(|h| h.contains("information_schema.change_streams")),
        "{err}"
    );

    let connector = SpannerConnector::with_options(ChangeStreamOptions {
        heartbeat: Duration::from_millis(200),
        revalidate_interval: Some(Duration::from_secs(1)),
    });
    let ids = [1, 2, 3];
    let tables = reader_tables(&connector, &db, "mz_stream", &ids).await?;
    let names: Vec<_> = tables.iter().map(|t| t.reference.to_string()).collect();
    assert_eq!(names, vec!["gone", "t", "u"]);
    let (gone, t) = (TableId(1), TableId(2));
    let frontier = connector
        .upstream_frontier(&db.connection(), &source("mz_stream"))
        .await?;
    let mut driver = Driver::new(tables.clone(), frontier);
    let reader = open(&connector, &db, "mz_stream", &tables).await?;
    driver.snapshot(reader.as_ref()).await?;

    // An added column is declared and ignored.
    db.ddl(&["ALTER TABLE t ADD COLUMN c STRING(MAX)"]).await?;
    let added = db
        .exec(&s(&[
            "INSERT INTO t (id, a, b, c) VALUES (1, 'x', 2, 'new')",
        ]))
        .await?;
    driver.stream(reader.as_ref(), Some(next(added))).await?;
    assert_eq!(
        driver.contents[&t].values().cloned().collect::<Vec<_>>(),
        vec![Row(vec![
            Value::Int64(1),
            Value::Text("x".into()),
            Value::Int64(2)
        ])]
    );

    // Dropping an ingested column is the table's definite error, which the
    // adapter derives from the declared columns.
    db.ddl(&["ALTER TABLE t DROP COLUMN b"]).await?;
    db.exec(&s(&["UPDATE t SET a = 'y' WHERE id = 1"])).await?;
    let err = driver.stream(reader.as_ref(), None).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Definite, "{err}");
    assert_eq!(err.scope(), ErrorScope::Table(t), "{err}");

    // A dropped table leaves no record. The reader's revalidation reports it
    // as the table's definite error.
    let rest: Vec<_> = tables.iter().filter(|r| r.id != t).cloned().collect();
    let mut driver = Driver::new(rest.clone(), driver.frontier);
    let reader = open(&connector, &db, "mz_stream", &rest).await?;
    db.ddl(&["DROP TABLE gone"]).await?;
    let err = tokio::time::timeout(
        Duration::from_secs(30),
        driver.stream(reader.as_ref(), None),
    )
    .await?
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Definite, "{err}");
    assert_eq!(err.scope(), ErrorScope::Table(gone), "{err}");
    assert!(
        err.hint().is_some_and(|h| h.contains("Drop the table")),
        "{err}"
    );

    // A dropped change stream is the source's definite error.
    let rest: Vec<_> = rest.into_iter().filter(|r| r.id != gone).collect();
    let mut driver = Driver::new(rest.clone(), driver.frontier);
    let reader = open(&connector, &db, "mz_stream", &rest).await?;
    let drop_stream = async {
        tokio::time::sleep(Duration::from_secs(2)).await;
        db.ddl(&["DROP CHANGE STREAM mz_stream"]).await
    };
    let (result, dropped) = tokio::join!(driver.stream(reader.as_ref(), None), drop_stream);
    dropped?;
    let err = result.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Definite, "{err}");
    assert_eq!(err.scope(), ErrorScope::Source, "{err}");
    assert!(err.hint().is_some(), "{err}");
    Ok(())
}

// The conformance kit, against an emulator database.

/// An emulator database as the kit's upstream. `written` mirrors every applied
/// mutation, because the kit takes [`Upstream::read_table`] as ground truth:
/// a value the write or read path changes would otherwise pass unnoticed.
struct SpannerUpstream<'a> {
    db: &'a TestDb,
    written: BTreeMap<TableRef, Written>,
}

/// What the workload wrote to one table: its current columns, and its rows
/// in them.
struct Written {
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
}

/// One mutation as DML: run `first`, then `if_absent` if `first` touched no row.
struct Write {
    first: String,
    if_absent: Option<String>,
}

#[async_trait]
impl Upstream for SpannerUpstream<'_> {
    async fn apply(&mut self, txn: &[Mutation]) -> Result<(), String> {
        let writes = txn.iter().map(write).collect::<Result<Vec<_>, _>>()?;
        // NOTE: The transaction runner's future is not `Send`, which
        // `async_trait` requires of `apply`, so it runs on its own thread.
        let writer = self.db.writer.clone();
        let runtime = tokio::runtime::Handle::current();
        let (done, result) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            let _ = done.send(runtime.block_on(commit(&writer, &writes)));
        });
        result.await.map_err(|e| e.to_string())??;
        for m in txn {
            self.mirror(m)?;
        }
        Ok(())
    }

    async fn read_table(&mut self, table: &TableDesc) -> Result<Vec<Row>, String> {
        let rows = self.read(table).await.map_err(|e| format!("{e:#}"))?;
        let written = match self.written.get(&table.reference) {
            None => vec![],
            Some(written) => {
                let columns = table
                    .columns
                    .iter()
                    .map(|c| position(&written.columns, &c.name))
                    .collect::<Result<Vec<_>, _>>()?;
                written
                    .rows
                    .iter()
                    .map(|r| Row(columns.iter().map(|&i| r[i].clone()).collect()))
                    .collect()
            }
        };
        if rows.len() != written.len() || written.iter().any(|w| !rows.contains(w)) {
            return Err(format!("read back {rows:?}, but wrote {written:?}"));
        }
        Ok(rows)
    }

    async fn add_column(&mut self, table: &TableRef, column: &Column) -> Result<(), UpstreamError> {
        let ty = match &column.ty {
            DataType::Text => "STRING(MAX)",
            DataType::Bytes => "BYTES(MAX)",
            ty => element_type(ty)?,
        };
        let name = table_name(table)?;
        self.ddl(format!(
            "ALTER TABLE {name} ADD COLUMN `{}` {ty}",
            column.name
        ))
        .await?;
        if let Some(written) = self.written.get_mut(table) {
            written.columns.push(column.name.clone());
            for row in &mut written.rows {
                row.push(Value::Null);
            }
        }
        Ok(())
    }

    async fn drop_column(&mut self, table: &TableRef, column: &str) -> Result<(), UpstreamError> {
        let name = table_name(table)?;
        self.ddl(format!("ALTER TABLE {name} DROP COLUMN `{column}`"))
            .await?;
        if let Some(written) = self.written.get_mut(table) {
            let i = position(&written.columns, column)?;
            written.columns.remove(i);
            for row in &mut written.rows {
                row.remove(i);
            }
        }
        Ok(())
    }

    async fn drop_table(&mut self, table: &TableRef) -> Result<(), UpstreamError> {
        let name = table_name(table)?;
        self.ddl(format!("DROP TABLE {name}")).await?;
        self.written.remove(table);
        Ok(())
    }
}

fn position(columns: &[String], name: &str) -> Result<usize, String> {
    columns
        .iter()
        .position(|c| c == name)
        .ok_or_else(|| format!("the upstream has no column {name}"))
}

impl SpannerUpstream<'_> {
    async fn ddl(&self, statement: String) -> Result<(), String> {
        self.db
            .ddl(&[&statement])
            .await
            .map_err(|e| format!("{e:#}"))
    }

    /// Applies `m` to `written`. An upsert keeps the values of columns
    /// `m.table` does not name, as the `UPDATE` in [`write`] does.
    fn mirror(&mut self, m: &Mutation) -> Result<(), String> {
        let ChangeShape::Upsert { key } = &m.table.shape else {
            unreachable!("write accepted only upsert tables");
        };
        let written = self
            .written
            .entry(m.table.reference.clone())
            .or_insert_with(|| Written {
                columns: m.table.columns.iter().map(|c| c.name.clone()).collect(),
                rows: vec![],
            });
        let columns = m
            .table
            .columns
            .iter()
            .map(|c| position(&written.columns, &c.name))
            .collect::<Result<Vec<_>, _>>()?;
        let key_values = |row: &[Value]| -> Vec<Value> {
            key.iter().map(|&k| row[columns[k]].clone()).collect()
        };
        let target = match &m.kind {
            ChangeKind::Upsert(Row(row)) => key.iter().map(|&k| row[k].clone()).collect(),
            ChangeKind::Delete(Key(values)) => values.clone(),
            other => unreachable!("write rejected {other:?}"),
        };
        let old = written
            .rows
            .iter()
            .position(|r| key_values(r) == target)
            .map(|i| written.rows.remove(i));
        if let ChangeKind::Upsert(Row(row)) = &m.kind {
            let mut new = old.unwrap_or_else(|| vec![Value::Null; written.columns.len()]);
            for (j, value) in row.iter().enumerate() {
                new[columns[j]] = value.clone();
            }
            written.rows.push(new);
        }
        Ok(())
    }

    async fn read(&self, table: &TableDesc) -> anyhow::Result<Vec<Row>> {
        let ChangeShape::Upsert { key } = &table.shape else {
            bail!("{} is not an upsert table", table.reference);
        };
        let mut reference = table.reference.0.clone();
        if reference.len() == 1 {
            reference.insert(0, String::new());
        }
        let schema = TableSchema {
            reference,
            columns: table.columns.clone(),
            key: key.clone(),
        };
        let client = &self.db.client;
        let at = client.current_timestamp().await?;
        let mut rows = vec![];
        for partition in client
            .plan_snapshot(std::slice::from_ref(&schema), at)
            .await?
        {
            let mut part = client.read_snapshot_partition(&partition, &schema).await?;
            while let Some(row) = part.next().await {
                rows.push(row?);
            }
        }
        Ok(rows)
    }
}

async fn commit(writer: &DatabaseClient, writes: &[Write]) -> Result<(), String> {
    writer
        .read_write_transaction()
        .build()
        .run(async |tx| {
            for w in writes {
                let touched = tx
                    .execute_update(Statement::builder(w.first.clone()).build())
                    .await?;
                if touched == 0
                    && let Some(insert) = &w.if_absent
                {
                    tx.execute_update(Statement::builder(insert.clone()).build())
                        .await?;
                }
            }
            Ok(())
        })
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

fn write(m: &Mutation) -> Result<Write, String> {
    let table = &m.table;
    let ChangeShape::Upsert { key } = &table.shape else {
        return Err(format!("{} is not an upsert table", table.reference));
    };
    let name = table_name(&table.reference)?;
    let eq = |i: usize, value: &Value| -> Result<String, String> {
        let column = &table.columns[i];
        Ok(format!(
            "`{}` = {}",
            column.name,
            literal(&column.ty, value)?
        ))
    };
    match &m.kind {
        ChangeKind::Upsert(Row(row)) => {
            let filter = key
                .iter()
                .map(|&i| eq(i, &row[i]))
                .collect::<Result<Vec<_>, _>>()?;
            let set = (0..row.len())
                .filter(|i| !key.contains(i))
                .map(|i| eq(i, &row[i]))
                .collect::<Result<Vec<_>, _>>()?;
            let columns: Vec<_> = table
                .columns
                .iter()
                .map(|c| format!("`{}`", c.name))
                .collect();
            let values = (0..row.len())
                .map(|i| literal(&table.columns[i].ty, &row[i]))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Write {
                first: format!(
                    "UPDATE {name} SET {} WHERE {}",
                    set.join(", "),
                    filter.join(" AND ")
                ),
                if_absent: Some(format!(
                    "INSERT INTO {name} ({}) VALUES ({})",
                    columns.join(", "),
                    values.join(", ")
                )),
            })
        }
        ChangeKind::Delete(Key(values)) => {
            let filter = key
                .iter()
                .enumerate()
                .map(|(j, &i)| eq(i, &values[j]))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Write {
                first: format!("DELETE FROM {name} WHERE {}", filter.join(" AND ")),
                if_absent: None,
            })
        }
        other => Err(format!("unexpected change {other:?} for an upsert table")),
    }
}

fn table_name(reference: &TableRef) -> Result<String, String> {
    match reference.0.as_slice() {
        [table] => Ok(format!("`{table}`")),
        [schema, table] => Ok(format!("`{schema}`.`{table}`")),
        other => Err(format!("unexpected table reference {other:?}")),
    }
}

/// The GoogleSQL name of `ty` in an `ARRAY<...>` literal.
fn element_type(ty: &DataType) -> Result<&'static str, String> {
    Ok(match ty {
        DataType::Bool => "BOOL",
        DataType::Int64 => "INT64",
        DataType::Float32 => "FLOAT32",
        DataType::Float64 => "FLOAT64",
        DataType::Numeric { .. } => "NUMERIC",
        DataType::Text => "STRING",
        DataType::Bytes => "BYTES",
        DataType::Date => "DATE",
        DataType::TimestampTz => "TIMESTAMP",
        DataType::Jsonb => "JSON",
        DataType::Uuid => "UUID",
        other => return Err(format!("no Spanner type for {other:?}")),
    })
}

/// A GoogleSQL literal for `value`, a value of type `ty`.
fn literal(ty: &DataType, value: &Value) -> Result<String, String> {
    let quoted = |s: &str| format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"));
    let timestamp = |seconds: i64, nanos: u32| {
        chrono::DateTime::from_timestamp(seconds, nanos)
            .ok_or_else(|| format!("timestamp {seconds}.{nanos:09} is out of range"))
    };
    Ok(match value {
        Value::Null => "NULL".into(),
        Value::Bool(b) => b.to_string(),
        Value::Int64(i) => i.to_string(),
        Value::Float32(f) => format!("CAST('{f}' AS FLOAT32)"),
        Value::Float64(f) => format!("CAST('{f}' AS FLOAT64)"),
        Value::Numeric(n) => format!("NUMERIC {}", quoted(n)),
        Value::Text(s) => quoted(s),
        Value::Bytes(b) => format!(
            "b'{}'",
            b.iter().map(|x| format!("\\x{x:02x}")).collect::<String>()
        ),
        Value::Date(Date { days }) => {
            let date = timestamp(i64::from(*days) * 86_400, 0)?.date_naive();
            format!("DATE '{}'", date.format("%Y-%m-%d"))
        }
        Value::TimestampTz(Timestamp { seconds, nanos }) => {
            let ts = timestamp(*seconds, *nanos)?;
            format!(
                "TIMESTAMP '{}'",
                ts.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
            )
        }
        Value::Uuid(u) => {
            let hex: String = u.iter().map(|b| format!("{b:02x}")).collect();
            let text = format!(
                "{}-{}-{}-{}-{}",
                &hex[..8],
                &hex[8..12],
                &hex[12..16],
                &hex[16..20],
                &hex[20..]
            );
            format!("CAST('{text}' AS UUID)")
        }
        Value::Jsonb(j) => format!("JSON {}", quoted(j)),
        Value::Array(items) => {
            let DataType::Array(element) = ty else {
                return Err(format!("array value for a column of type {ty:?}"));
            };
            let element_type = element_type(element)?;
            let items = items
                .iter()
                .map(|v| literal(element, v))
                .collect::<Result<Vec<_>, _>>()?;
            format!("ARRAY<{element_type}>[{}]", items.join(", "))
        }
        other => return Err(format!("no Spanner literal for {other:?}")),
    })
}

#[tokio::test(flavor = "multi_thread")] // allow(test-attribute)
async fn conformance_suite() -> anyhow::Result<()> {
    let Some(emulator) = emulator() else {
        return Ok(());
    };
    let db = emulator
        .database(
            Dialect::GoogleSql,
            &[
                "CREATE TABLE all_types (
                    id INT64 NOT NULL, b BOOL, f32 FLOAT32, f64 FLOAT64, n NUMERIC,
                    s STRING(MAX), byt BYTES(MAX), d DATE, ts TIMESTAMP, j JSON, u UUID,
                    arr_i ARRAY<INT64>, arr_s ARRAY<STRING(MAX)>, arr_ts ARRAY<TIMESTAMP>
                ) PRIMARY KEY (id)",
                "CREATE TABLE composite_key (
                    s STRING(MAX) NOT NULL, byt BYTES(MAX) NOT NULL, u UUID NOT NULL,
                    ts TIMESTAMP NOT NULL, n NUMERIC NOT NULL, d DATE NOT NULL
                ) PRIMARY KEY (s, byt, u, ts)",
                "CREATE CHANGE STREAM mz_stream FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')",
            ],
        )
        .await?;
    let mut upstream = SpannerUpstream {
        db: &db,
        written: BTreeMap::new(),
    };
    let report = conformance::run_all(
        &CONNECTOR,
        &db.connection(),
        &source("mz_stream"),
        &mut upstream,
    )
    .await;
    println!("{report}");
    report.assert_passed();
    Ok(())
}
