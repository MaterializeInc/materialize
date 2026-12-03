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
use google_cloud_auth::credentials::anonymous;
use google_cloud_spanner::client::{DatabaseClient, Spanner};
use google_cloud_spanner::statement::Statement;
use mz_source_spanner::{
    Auth, Change, ChangeStreamOptions, ChangeStreamReader, ConnectionConfig, Dialect, Error, Event,
    Offset, SpannerClient, TableSchema, Value,
};
use serde_json::json;
use tokio::sync::mpsc;

const PROJECT: &str = "test-project";
const INSTANCE: &str = "source-spanner-tests";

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

fn key_of(table: &TableSchema, change: &Change) -> String {
    match change {
        Change::Upsert(row) => format!(
            "{:?}",
            table.key.iter().map(|&i| &row[i]).collect::<Vec<_>>()
        ),
        Change::Delete(key) => format!("{:?}", key.iter().collect::<Vec<_>>()),
    }
}

fn apply(state: &mut State, tables: &[TableSchema], changes: &[(usize, Change)]) {
    for (t, change) in changes {
        let key = (*t, key_of(&tables[*t], change));
        match change {
            Change::Upsert(row) => {
                state.insert(key, row.clone());
            }
            Change::Delete(_) => {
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
            let row = row?;
            let change = Change::Upsert(row);
            apply(&mut state, tables, &[(partition.table_idx, change)]);
        }
    }
    Ok(state)
}

/// What a reader emitted before it stopped.
#[derive(Default)]
struct Collected {
    transactions: Vec<(Offset, Vec<(usize, Change)>)>,
    progress: Vec<Offset>,
}

impl Collected {
    fn last_progress(&self) -> Option<Offset> {
        self.progress.last().copied()
    }

    /// Transactions below the last progress offset: what a restart from
    /// that offset would not read again.
    fn durable(&self) -> Vec<(Offset, Vec<(usize, Change)>)> {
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

#[tokio::test(flavor = "multi_thread")]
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
    db.client.validate_change_stream("cs", &tables).await?;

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
    let (result, collected) =
        collect(&reader, t.step_forward(), Some(last.step_forward()), None).await;
    result?;
    assert_eq!(collected.last_progress(), Some(last.step_forward()));
    assert_eq!(collected.transactions.len(), 4);
    let deletes: Vec<_> = collected
        .transactions
        .iter()
        .filter(|(o, _)| *o == delete_ts)
        .flat_map(|(_, c)| c.clone())
        .collect();
    assert_eq!(deletes, vec![(0, Change::Delete(vec![Value::Int64(2)]))]);
    for (_, changes) in &collected.transactions {
        apply(&mut state, &tables, changes);
    }

    let expected = snapshot(&db.client, &tables, last).await?;
    assert_eq!(state, expected);
    assert_eq!(
        expected.get(&(0, format!("{:?}", vec![&Value::Int64(4)]))),
        Some(&vec![
            Value::Int64(4),
            Value::String("four".into()),
            Value::Null
        ])
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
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
    let end = insert_then_delete.step_forward();
    let (result, collected) = collect(&reader, start, Some(end), None).await;
    result?;
    let row = |id, a: &str| Change::Upsert(vec![Value::Int64(id), Value::String(a.into())]);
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
                vec![(0, Change::Delete(vec![Value::Int64(2)]))]
            ),
        ]
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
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
    let (result, collected) = collect(&reader, start, Some(update.step_forward()), None).await;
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
    assert_eq!(row1[col("ts")], Value::Timestamp(1704067200123456));
    assert_eq!(
        row1[col("byt")],
        Value::Bytes(vec![0, 0xff, b'a', b'b', b'c'])
    );
    assert_eq!(
        row1[col("u")],
        Value::String("123e4567-e89b-12d3-a456-426614174000".into())
    );
    assert_eq!(
        row1[col("arr_d")],
        Value::List(vec![Value::Date(-719162), Value::Date(2932896)])
    );
    assert_eq!(row1[col("d")], Value::Null);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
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
    let end = commits.last().context("no commits")?.step_forward();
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
    assert_eq!(state, snapshot(&db.client, &tables, end.step_back()).await?);
    eprintln!(
        "released {} transactions over {} commits, resumed at {resume}",
        released.len(),
        commits.len()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn validation_errors_are_actionable() -> anyhow::Result<()> {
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
    let tables = db.tables(&["t"]).await?;

    let info = db.client.validate_change_stream("cs_ok", &tables).await?;
    assert_eq!(info.value_capture_type, "NEW_ROW");
    assert_eq!(info.retention, Some(Duration::from_secs(36 * 3600)));
    assert!(!info.all_tables);

    let err = db
        .client
        .validate_change_stream("cs_default", &tables)
        .await
        .unwrap_err();
    assert!(!err.is_transient());
    assert_eq!(
        err.to_string(),
        "change stream cs_default uses OLD_AND_NEW_VALUES; Materialize requires NEW_ROW: \
         ALTER CHANGE STREAM cs_default SET OPTIONS (value_capture_type = 'NEW_ROW')"
    );

    let err = db
        .client
        .validate_change_stream("cs_cols", &tables)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("does not track column t.b"),
        "{err}"
    );

    // NOTE: the emulator lists only string options in
    // information_schema.change_stream_options, so exclude_delete goes
    // unnoticed here.
    let t2 = db.tables(&["t2"]).await?;
    let err = db
        .client
        .validate_change_stream("cs_mutable", &t2)
        .await
        .unwrap_err();
    let Error::InvalidChangeStream { problems, .. } = &err else {
        panic!("unexpected error {err}");
    };
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(problems[0].contains("MUTABLE_KEY_RANGE"), "{err}");
    // A reader also rejects the stream's record format on its own. The
    // emulator rejects unbounded reads of these streams, hence the end.
    let reader = ChangeStreamReader::new(db.client.clone(), "cs_mutable", t2, options())?;
    let start = db.client.current_timestamp().await?;
    let (result, _) = collect(&reader, start, Some(start.step_forward()), None).await;
    assert!(
        matches!(&result, Err(Error::InvalidChangeStream { problems, .. }) if problems[0].contains("MUTABLE_KEY_RANGE")),
        "{result:?}"
    );

    let both = db.tables(&["t", "other"]).await?;
    let err = db
        .client
        .validate_change_stream("cs_ok", &both)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("does not track table other"),
        "{err}"
    );

    let err = db
        .client
        .validate_change_stream("nope", &tables)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::ChangeStreamNotFound(_)), "{err}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn definite_stream_errors() -> anyhow::Result<()> {
    let Some(emulator) = emulator() else {
        return Ok(());
    };
    let db = emulator
        .database(
            Dialect::GoogleSql,
            &[
                "CREATE TABLE t (id INT64 NOT NULL, a STRING(MAX), b INT64) PRIMARY KEY (id)",
                "CREATE CHANGE STREAM cs FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')",
            ],
        )
        .await?;
    let tables = db.tables(&["t"]).await?;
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

    // A dropped column the source ingests.
    let start = db.client.current_timestamp().await?;
    db.ddl(&["ALTER TABLE t DROP COLUMN b"]).await?;
    let after = db
        .exec(&s(&["INSERT INTO t (id, a) VALUES (1, 'x')"]))
        .await?;
    let (result, _) = collect(&reader, start, Some(after.step_forward()), None).await;
    assert!(
        matches!(&result, Err(Error::SchemaChanged { detail, .. }) if detail.contains("column b")),
        "{result:?}"
    );

    // Revalidation notices the same change without any record.
    let revalidating = ChangeStreamReader::new(db.client.clone(), "cs", tables, options())?;
    let (result, _) = collect(&revalidating, after.step_forward(), None, None).await;
    assert!(
        matches!(result, Err(Error::SchemaChanged { .. })),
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

#[tokio::test(flavor = "multi_thread")]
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
    db.client.validate_change_stream("pcs", &tables).await?;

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
    let (result, collected) =
        collect(&reader, t.step_forward(), Some(last.step_forward()), None).await;
    result?;
    assert_eq!(collected.transactions.len(), 2);
    for (_, changes) in &collected.transactions {
        apply(&mut state, &tables, changes);
    }
    assert_eq!(state, snapshot(&db.client, &tables, last).await?);
    assert_eq!(state.len(), 1);
    Ok(())
}
