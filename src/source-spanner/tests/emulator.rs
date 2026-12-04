// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Tests against the Spanner emulator, through the SDK traits as Materialize
//! drives the connector.
//!
//! Set `SPANNER_EMULATOR_HOST` to the emulator's gRPC `host:port`. Its REST
//! gateway, used to create instances and databases, is
//! `SPANNER_EMULATOR_REST_HOST`, by default the gRPC port plus 10 (9010 and
//! 9020 in the emulator image). Without `SPANNER_EMULATOR_HOST` every test
//! passes without running, except in CI, where it fails: the `cargo-test`
//! composition (`ci/test/cargo-test/mzcompose.py`) starts the emulator.

// Miri does not support the network calls these tests make.
#![cfg(not(miri))]

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use async_trait::async_trait;
use google_cloud_auth::credentials::anonymous;
use google_cloud_spanner::client::{DatabaseClient, Spanner};
use google_cloud_spanner::statement::Statement;
use mz_source_sdk::catalog::{ChangeShape, Column, TableDesc, TableRef};
use mz_source_sdk::config::{Config, ConfigValue};
use mz_source_sdk::reader::{Change, ChangeKind, ChangeWriter, TableId};
use mz_source_sdk::testkit::conformance::{self, Check};
use mz_source_sdk::testkit::driver::{Driver, DriverOptions, Event, RunError, RunReport, Until};
use mz_source_sdk::testkit::{Mutation, PermissiveContext, Upstream, UpstreamError};
use mz_source_sdk::types::{DataType, Date, Key, Row, Timestamp, Value};
use mz_source_sdk::validate;
use mz_source_sdk::{
    ConnectorError, ErrorKind, ErrorScope, Offset, OpenRequest, OptionScope, ReaderTable,
    SourceConnector,
};
use mz_source_spanner::{CONNECTOR, ChangeStreamOptions, SpannerConnector};
use serde_json::json;

const PROJECT: &str = "test-project";
// NOTE: The emulator caps an instance at 100 databases and the tests never drop theirs, so a
// shared instance fails every test with "Too many databases" after about ten runs. Each test
// process gets its own instance instead.
static INSTANCE: LazyLock<String> = LazyLock::new(|| {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    format!("tests-{}-{}", std::process::id(), nanos % 1_000_000_000)
});

fn instance_id() -> &'static str {
    &INSTANCE
}

/// The frontier just past `offset`.
fn next(offset: Offset) -> Offset {
    Offset(offset.0 + 1)
}

/// The SQL dialect of a test database.
#[derive(Clone, Copy)]
enum Dialect {
    GoogleSql,
    PostgreSql,
}

struct Emulator {
    grpc: String,
    rest: String,
    http: reqwest::Client,
}

fn emulator() -> Option<Emulator> {
    let Ok(grpc) = std::env::var("SPANNER_EMULATOR_HOST") else {
        let ci = std::env::var("CI").is_ok_and(|v| !["", "0", "false"].contains(&v.as_str()));
        assert!(
            !ci,
            "SPANNER_EMULATOR_HOST is not set, but CI must run the emulator tests"
        );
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
        let instance = format!("projects/{PROJECT}/instances/{}", instance_id());
        // Creating an existing instance fails harmlessly.
        self.http
            .post(self.url(&format!("projects/{PROJECT}/instances")))
            .json(&json!({
                "instanceId": instance_id(),
                "instance": {
                    "config": format!("projects/{PROJECT}/instanceConfigs/emulator-config"),
                    "displayName": instance_id(),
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
            "projects/{PROJECT}/instances/{}/databases/{}/ddl",
            instance_id(),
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

    fn connection(&self) -> Config {
        let mut config = Config::new();
        config.insert("PROJECT", ConfigValue::Text(PROJECT.into()));
        config.insert("INSTANCE", ConfigValue::Text(instance_id().into()));
        config.insert("DATABASE", ConfigValue::Text(self.name.clone()));
        config.insert(
            "EMULATOR HOST",
            ConfigValue::Text(self.emulator.grpc.clone()),
        );
        config
    }
}

fn s(statements: &[&str]) -> Vec<String> {
    statements.iter().map(|s| s.to_string()).collect()
}

fn source(stream: &str) -> Config {
    let mut config = Config::new();
    config.insert("CHANGE STREAM", ConfigValue::Text(stream.into()));
    config
}

fn options() -> ChangeStreamOptions {
    ChangeStreamOptions {
        heartbeat: Duration::from_millis(500),
        ..ChangeStreamOptions::DEFAULT
    }
}

async fn upstream_frontier(db: &TestDb, stream: &str) -> anyhow::Result<Offset> {
    let frontier = CONNECTOR
        .upstream_frontier(&PermissiveContext, &db.connection(), &source(stream))
        .await?;
    Ok(frontier)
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
    connector
        .check_connection(&PermissiveContext, &db.connection())
        .await?;
    let discovery = connector
        .discover(&PermissiveContext, &db.connection(), &source(stream))
        .await?;
    validate::discovery(&discovery).map_err(ConnectorError::from)?;
    let tables = discovery.tables;
    assert_eq!(tables.len(), ids.len(), "{tables:?}");
    let mut out = Vec::new();
    for (i, desc) in tables.into_iter().enumerate() {
        out.push(ReaderTable {
            id: TableId(ids[i]),
            ingested: desc.columns.iter().map(|c| c.name.clone()).collect(),
            desc,
            options: Config::new(),
        });
    }
    Ok(out)
}

/// The reference driver over `tables`, which it snapshots at
/// `snapshot_frontier`.
fn new_driver<'a>(
    connector: &'a dyn SourceConnector,
    db: &TestDb,
    stream: &str,
    tables: &[ReaderTable],
    snapshot_frontier: Offset,
) -> anyhow::Result<Driver<'a>> {
    let mut driver = Driver::new(
        connector,
        db.connection(),
        source(stream),
        DriverOptions::default(),
    );
    for table in tables {
        driver
            .add_table(table.clone(), snapshot_frontier)
            .map_err(ConnectorError::from)?;
    }
    Ok(driver)
}

/// Runs `driver` until `until`, which a Spanner stream reaches before it
/// could end.
async fn run(driver: &mut Driver<'_>, until: Until) -> anyhow::Result<RunReport> {
    let run = driver.run(until).await?;
    if run.closed {
        bail!(
            "a Spanner stream never ends, but it ended at {}",
            run.frontier
        );
    }
    Ok(run)
}

/// The run's definite error.
fn definite(result: Result<RunReport, RunError>) -> anyhow::Result<ConnectorError> {
    match result {
        Err(RunError::Definite(error)) => Ok(error),
        other => bail!("expected a definite error, got {other:?}"),
    }
}

/// Each of `tables`' contents in `driver` at `frontier`.
fn contents_at(driver: &Driver<'_>, tables: &[ReaderTable], frontier: Offset) -> Vec<Vec<Row>> {
    tables
        .iter()
        .map(|t| {
            driver
                .contents_at(t.id, frontier)
                .expect("the driver committed the frontier")
        })
        .collect()
}

/// Each of `tables`' contents at `frontier`, as a snapshot reads them.
async fn snapshot(
    db: &TestDb,
    stream: &str,
    tables: &[ReaderTable],
    frontier: Offset,
) -> anyhow::Result<Vec<Vec<Row>>> {
    let mut driver = new_driver(&CONNECTOR, db, stream, tables, frontier)?;
    run(&mut driver, Until::Frontier(frontier)).await?;
    Ok(contents_at(&driver, tables, frontier))
}

/// The offset and number of changes of every `changes` call `driver` accepted.
fn changes(driver: &Driver<'_>) -> Vec<(Offset, usize)> {
    driver
        .trace()
        .into_iter()
        .filter_map(|event| match event {
            Event::Changes(offset, n) => Some((offset, n)),
            _ => None,
        })
        .collect()
}

/// A [`ChangeWriter`] that drops everything.
struct Discard;

#[async_trait]
impl ChangeWriter for Discard {
    async fn schema(&mut self, _: TableId, _: Vec<Column>) -> Result<(), ConnectorError> {
        Ok(())
    }

    async fn changes(&mut self, _: Offset, _: Vec<Change>) -> Result<(), ConnectorError> {
        Ok(())
    }

    async fn progress(&mut self, _: Offset) -> Result<(), ConnectorError> {
        Ok(())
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
    let tables = reader_tables(&CONNECTOR, &db, "cs", &[1, 2]).await?;

    db.exec(&s(&[
        "INSERT INTO t1 (id, a, b) VALUES (1, 'one', 10), (2, 'two', 20), (3, 'three', 30)",
        "INSERT INTO t2 (k, v) VALUES ('x', 1.5), ('y', 2.5)",
    ]))
    .await?;
    let snapshot_frontier = upstream_frontier(&db, "cs").await?;

    let update = db
        .exec(&s(&["UPDATE t1 SET a = 'ONE' WHERE id = 1"]))
        .await?;
    let delete = db.exec(&s(&["DELETE FROM t1 WHERE id = 2"])).await?;
    let mixed = db
        .exec(&s(&[
            "INSERT INTO t1 (id, a, b) VALUES (4, 'four', NULL)",
            "UPDATE t2 SET v = -0.25 WHERE k = 'x'",
            "DELETE FROM t2 WHERE k = 'y'",
        ]))
        .await?;
    let last = db.exec(&s(&["UPDATE t1 SET b = 31 WHERE id = 3"])).await?;
    let end = next(last);
    let expected = snapshot(&db, "cs", &tables, end).await?;
    assert!(
        expected[0].contains(&Row(vec![
            Value::Int64(4),
            Value::Text("four".into()),
            Value::Null
        ])),
        "{expected:?}"
    );

    // A read-ahead of 1µs parks the partition at every record past the
    // frontier, so every record is read by a reopened query.
    let mut logs = vec![];
    for read_ahead in [options().read_ahead, Duration::from_micros(1)] {
        let connector = SpannerConnector::with_options(ChangeStreamOptions {
            read_ahead,
            ..options()
        });
        let mut driver = new_driver(&connector, &db, "cs", &tables, snapshot_frontier)?;
        run(&mut driver, Until::Frontier(end)).await?;
        let snapshot_sizes: Vec<_> = contents_at(&driver, &tables, snapshot_frontier)
            .iter()
            .map(Vec::len)
            .collect();
        assert_eq!(snapshot_sizes, [3, 2]);
        assert_eq!(
            changes(&driver),
            [(update, 1), (delete, 1), (mixed, 3), (last, 1)]
        );
        assert_eq!(contents_at(&driver, &tables, end), expected);
        logs.push(tables.iter().map(|t| driver.log(t.id)).collect::<Vec<_>>());
    }
    assert_eq!(logs[0], logs[1]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")] // allow(test-attribute)
async fn a_snapshot_of_many_tables_reads_every_row_of_each() -> anyhow::Result<()> {
    let Some(emulator) = emulator() else {
        return Ok(());
    };
    // More tables than a snapshot reads at once, and one with more rows than
    // a batch holds.
    const TABLES: usize = 20;
    const BIG: usize = 2500;
    let mut ddl: Vec<_> = (0..TABLES)
        .map(|i| format!("CREATE TABLE t{i:02} (id INT64 NOT NULL, a INT64) PRIMARY KEY (id)"))
        .collect();
    ddl.push("CREATE CHANGE STREAM cs FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')".into());
    let ddl: Vec<_> = ddl.iter().map(String::as_str).collect();
    let db = emulator.database(Dialect::GoogleSql, &ddl).await?;
    let ids: Vec<_> = (1..=TABLES).map(|i| u32::try_from(i).unwrap()).collect();
    let tables = reader_tables(&CONNECTOR, &db, "cs", &ids).await?;

    let rows = |i: usize| if i == 0 { BIG } else { i };
    let inserts: Vec<_> = (0..TABLES)
        .map(|i| {
            format!(
                "INSERT INTO t{i:02} (id, a) SELECT n, {i} FROM UNNEST(GENERATE_ARRAY(1, {})) AS n",
                rows(i)
            )
        })
        .collect();
    let end = next(db.exec(&inserts).await?);

    let contents = snapshot(&db, "cs", &tables, end).await?;
    for (i, contents) in contents.iter().enumerate() {
        let expected: Vec<_> = (1..=rows(i))
            .map(|n| {
                Row(vec![
                    Value::Int64(i64::try_from(n).unwrap()),
                    Value::Int64(i64::try_from(i).unwrap()),
                ])
            })
            .collect();
        assert_eq!(contents, &expected, "table t{i:02}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")] // allow(test-attribute)
async fn multi_table_transactions_are_atomic() -> anyhow::Result<()> {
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
    let mut tables = reader_tables(&CONNECTOR, &db, "cs", &[1, 2, 3]).await?;
    tables.retain(|t| t.desc.reference != TableRef(vec!["untracked".into()]));
    let start = upstream_frontier(&db, "cs").await?;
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

    let connector = SpannerConnector::with_options(options());
    let mut driver = new_driver(&connector, &db, "cs", &tables, start)?;
    let end = next(insert_then_delete);
    run(&mut driver, Until::Frontier(end)).await?;
    // Each transaction is one `changes` call. The insert and delete of t2
    // row 2 in one transaction leave no change at all.
    assert_eq!(changes(&driver), [(commit, 3), (insert_then_delete, 1)]);
    let row = |id, a: &str| Row(vec![Value::Int64(id), Value::Text(a.into())]);
    assert_eq!(
        contents_at(&driver, &tables, next(commit)),
        [
            vec![row(1, "third"), row(2, "x")],
            vec![row(1, "other table")]
        ]
    );
    assert_eq!(
        contents_at(&driver, &tables, end),
        [vec![row(1, "third")], vec![row(1, "other table")]]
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
    let discovery = CONNECTOR
        .discover(&PermissiveContext, &db.connection(), &source("cs"))
        .await?;
    let excluded: Vec<_> = discovery
        .excluded_columns
        .iter()
        .map(|c| c.column.as_str())
        .collect();
    assert_eq!(excluded, ["gen"]);
    let tables = reader_tables(&CONNECTOR, &db, "cs", &[1]).await?;

    let start = upstream_frontier(&db, "cs").await?;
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

    let connector = SpannerConnector::with_options(options());
    let mut driver = new_driver(&connector, &db, "cs", &tables, start)?;
    run(&mut driver, Until::Frontier(next(update))).await?;
    assert_eq!(changes(&driver), [(insert, 3), (update, 1)]);
    // Change records and snapshots encode values differently, and must
    // decode to the same rows.
    for offset in [insert, update] {
        assert_eq!(
            contents_at(&driver, &tables, next(offset)),
            snapshot(&db, "cs", &tables, next(offset)).await?,
            "at {offset}"
        );
    }
    let rows = contents_at(&driver, &tables, next(update)).remove(0);
    let row1 = &rows
        .iter()
        .find(|r| r.0[0] == Value::Int64(1))
        .context("row 1")?
        .0;
    let col = |name: &str| {
        tables[0]
            .desc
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
    let discover = async |stream: &str| {
        CONNECTOR
            .discover(&PermissiveContext, &db.connection(), &source(stream))
            .await
    };
    let names = |tables: &[TableDesc]| {
        tables
            .iter()
            .map(|t| {
                let columns: Vec<_> = t.columns.iter().map(|c| c.name.clone()).collect();
                (t.reference.to_string(), columns)
            })
            .collect::<Vec<_>>()
    };

    // Only tracked tables are discovered, and the others say why not.
    let discovery = discover("cs_ok").await?;
    assert_eq!(
        names(&discovery.tables),
        vec![("t".to_string(), vec!["id".into(), "a".into(), "b".into()])]
    );
    let untracked = &discovery.unavailable[0];
    assert_eq!(untracked.reason, "change stream cs_ok does not track it");
    assert!(
        untracked
            .hint
            .as_ref()
            .is_some_and(|h| h.contains("ALTER CHANGE STREAM cs_ok SET FOR")),
        "{untracked:?}"
    );

    // Only tracked columns, plus the key, are discovered.
    let discovery = discover("cs_cols").await?;
    assert_eq!(
        names(&discovery.tables),
        vec![("t".to_string(), vec!["id".into(), "a".into()])]
    );
    let excluded = &discovery.excluded_columns[0];
    assert_eq!(excluded.column, "b");
    assert_eq!(excluded.reason, "change stream cs_cols does not track it");

    let err = discover("cs_default").await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Definite);
    assert_eq!(
        err.message(),
        "change stream cs_default uses OLD_AND_NEW_VALUES; Materialize requires NEW_ROW"
    );
    assert_eq!(
        err.hint(),
        Some(
            "Fix the stream with: \
             ALTER CHANGE STREAM cs_default SET OPTIONS (value_capture_type = 'NEW_ROW')"
        )
    );

    // NOTE: the emulator lists only string options in
    // information_schema.change_stream_options, so exclude_delete goes
    // unnoticed here.
    let err = discover("cs_mutable").await.unwrap_err();
    assert_eq!(
        err.message(),
        "change stream cs_mutable uses partition_mode MUTABLE_KEY_RANGE, which is not supported"
    );

    let err = discover("nope").await.unwrap_err();
    assert_eq!(err.message(), "change stream nope does not exist");
    assert!(
        err.hint()
            .is_some_and(|h| h.contains("information_schema.change_streams")),
        "{err}"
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
    let tables = reader_tables(&CONNECTOR, &db, "pcs", &[1]).await?;
    assert_eq!(
        tables[0].desc.reference,
        TableRef(vec!["public".into(), "pt".into()])
    );

    db.exec(&s(&["INSERT INTO pt (id, s) VALUES (1, 'before')"]))
        .await?;
    let snapshot_frontier = upstream_frontier(&db, "pcs").await?;
    let insert = db
        .exec(&s(&[
            "INSERT INTO pt (id, b, f8, n, s, byt, d, ts, j, arr) VALUES (2, true, 1.25, \
             123456789012345678901234567890123456789012.0000000001, 'héllo', '\\x00ff'::bytea, \
             '2024-02-29', '2024-01-01T00:00:00.123456Z', '{\"b\": 1, \"a\": [1, 2.5]}', \
             ARRAY[1, 2, 3])",
            "UPDATE pt SET s = 'after' WHERE id = 1",
        ]))
        .await?;
    let last = db.exec(&s(&["DELETE FROM pt WHERE id = 1"])).await?;

    let connector = SpannerConnector::with_options(options());
    let mut driver = new_driver(&connector, &db, "pcs", &tables, snapshot_frontier)?;
    let end = next(last);
    run(&mut driver, Until::Frontier(end)).await?;
    assert_eq!(changes(&driver), [(insert, 2), (last, 1)]);
    let contents = contents_at(&driver, &tables, end);
    assert_eq!(contents, snapshot(&db, "pcs", &tables, end).await?);
    assert_eq!(contents[0].len(), 1);
    Ok(())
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
    let references: Vec<_> = tables.iter().map(|t| t.desc.reference.clone()).collect();
    assert_eq!(
        references,
        vec![
            TableRef(vec!["Albums".into()]),
            TableRef(vec!["Singers".into()])
        ]
    );

    db.exec(&s(&[
        "INSERT INTO Singers (id, name, u, ts, tags) VALUES (1, 'seed', \
         CAST('123e4567-e89b-12d3-a456-426614174000' AS UUID), \
         TIMESTAMP '2024-01-01T00:00:00.123456789Z', [1, 2])",
        "INSERT INTO Albums (singer, album, title) VALUES (1, 1, 'first')",
    ]))
    .await?;
    let snapshot_frontier = upstream_frontier(&db, "mz_stream").await?;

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

    // Snapshot, then stream, dropping the reader twice while the workload
    // runs, each time 12 seconds of upstream time after it opened.
    let restarts = async {
        let mut driver = new_driver(&connector, &db, "mz_stream", &tables, snapshot_frontier)?;
        run(&mut driver, Until::Frontier(snapshot_frontier)).await?;
        assert_eq!(
            contents_at(&driver, &tables, snapshot_frontier),
            snapshot(&db, "mz_stream", &tables, snapshot_frontier).await?,
            "snapshot at {snapshot_frontier:?}"
        );
        let mut resumed_at = Vec::new();
        for _ in 0..2 {
            let stop = Offset(upstream_frontier(&db, "mz_stream").await?.0 + 12_000_000);
            resumed_at.push(run(&mut driver, Until::Frontier(stop)).await?.frontier);
        }
        anyhow::Ok((driver, resumed_at))
    };
    let (commits, restarted) = tokio::join!(workload, restarts);
    let commits = commits?;
    let (mut driver, resumed_at) = restarted?;
    let end = next(*commits.last().context("no commits")?);
    run(&mut driver, Until::Frontier(end)).await?;

    // Exactly once: every commit applied once, and the result equals the
    // upstream at the end.
    let expected: BTreeSet<Offset> = commits.iter().copied().collect();
    let applied: BTreeSet<Offset> = tables
        .iter()
        .flat_map(|t| driver.log(t.id).into_keys())
        .filter(|offset| *offset != Offset(0))
        .collect();
    assert_eq!(applied, expected, "missing or extra transactions");
    let frontier = driver.frontier();
    assert_eq!(
        contents_at(&driver, &tables, frontier),
        snapshot(&db, "mz_stream", &tables, frontier).await?
    );

    // Deterministic: one uninterrupted read of the same history yields the
    // same changes at the same offsets.
    let mut replay = new_driver(&CONNECTOR, &db, "mz_stream", &tables, snapshot_frontier)?;
    run(&mut replay, Until::Frontier(end)).await?;
    for table in &tables {
        let truncate = |driver: &Driver<'_>| {
            let log = driver.log(table.id);
            log.range(..end)
                .map(|(o, e)| (*o, e.clone()))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            truncate(&driver),
            truncate(&replay),
            "{}",
            table.desc.reference
        );
    }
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
            ],
        )
        .await?;
    let connector = SpannerConnector::with_options(ChangeStreamOptions {
        heartbeat: Duration::from_millis(200),
        ..ChangeStreamOptions::DEFAULT
    });
    let ids = [1, 2, 3];
    let tables = reader_tables(&connector, &db, "mz_stream", &ids).await?;
    let names: Vec<_> = tables
        .iter()
        .map(|t| t.desc.reference.to_string())
        .collect();
    assert_eq!(names, vec!["gone", "t", "u"]);
    let (gone, t) = (TableId(1), TableId(2));

    // Reading from before the change stream existed is the source's definite
    // error.
    let reader = connector
        .open(OpenRequest {
            context: Arc::new(PermissiveContext),
            connection: db.connection(),
            source: source("mz_stream"),
            tables: tables.clone(),
        })
        .await?;
    let err = reader
        .stream(Offset(1_000_000), &mut Discard)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Definite, "{err}");
    assert_eq!(err.scope(), ErrorScope::Source, "{err}");
    assert!(err.message().contains("retention period"), "{err}");
    drop(reader);

    let frontier = upstream_frontier(&db, "mz_stream").await?;
    let mut driver = new_driver(&connector, &db, "mz_stream", &tables, frontier)?;
    run(&mut driver, Until::Frontier(frontier)).await?;

    // An added column is not ingested, so it changes nothing.
    db.ddl(&["ALTER TABLE t ADD COLUMN c STRING(MAX)"]).await?;
    let added = db
        .exec(&s(&[
            "INSERT INTO t (id, a, b, c) VALUES (1, 'x', 2, 'new')",
        ]))
        .await?;
    run(&mut driver, Until::Frontier(next(added))).await?;
    assert_eq!(
        driver.contents(t),
        vec![Row(vec![
            Value::Int64(1),
            Value::Text("x".into()),
            Value::Int64(2)
        ])]
    );

    // Dropping an ingested column is the table's definite error. Revalidation
    // finds the statement in the schema change history.
    db.ddl(&["ALTER TABLE t DROP COLUMN b"]).await?;
    let err = definite(driver.run(Until::Frontier(Offset(u64::MAX))).await)?;
    assert_eq!(err.scope(), ErrorScope::Table(t), "{err}");
    assert!(
        err.message().contains("upstream column b was dropped"),
        "{err}"
    );
    // Every session declared the ingested columns, all nullable, and nothing
    // else.
    for event in driver.trace() {
        if let Event::Schema(table, columns) = event
            && table == t
        {
            let names: Vec<_> = columns.iter().map(|c| c.name.as_str()).collect();
            assert_eq!(names, ["id", "a", "b"]);
            assert!(columns.iter().all(|c| c.nullable), "{columns:?}");
        }
    }

    // A dropped table leaves no record. Revalidation reports it as the
    // table's definite error.
    db.ddl(&["DROP TABLE gone"]).await?;
    let err = definite(driver.run(Until::Frontier(Offset(u64::MAX))).await)?;
    assert_eq!(err.scope(), ErrorScope::Table(gone), "{err}");
    assert!(err.message().contains("was dropped"), "{err}");
    assert!(
        err.hint().is_some_and(|h| h.contains("Drop the table")),
        "{err}"
    );

    // A dropped change stream is the source's definite error.
    let drop_stream = async {
        tokio::time::sleep(Duration::from_secs(2)).await;
        db.ddl(&["DROP CHANGE STREAM mz_stream"]).await
    };
    let (result, dropped) =
        tokio::join!(driver.run(Until::Frontier(Offset(u64::MAX))), drop_stream);
    dropped?;
    let err = definite(result)?;
    assert_eq!(err.scope(), ErrorScope::Source, "{err}");
    assert!(
        err.hint()
            .is_some_and(|h| h.contains("Recreate change stream mz_stream")),
        "{err}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")] // allow(test-attribute)
async fn a_null_written_after_not_null_is_dropped_upstream_is_ingested() -> anyhow::Result<()> {
    let Some(emulator) = emulator() else {
        return Ok(());
    };
    let db = emulator
        .database(
            Dialect::GoogleSql,
            &[
                "CREATE TABLE t (id INT64 NOT NULL, v INT64 NOT NULL) PRIMARY KEY (id)",
                "CREATE CHANGE STREAM mz_stream FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')",
            ],
        )
        .await?;
    let connector = SpannerConnector::with_options(options());
    let tables = reader_tables(&connector, &db, "mz_stream", &[1]).await?;
    let t = TableId(1);
    assert!(tables[0].desc.columns.iter().all(|c| !c.nullable));

    db.exec(&s(&["INSERT INTO t (id, v) VALUES (1, 10)"]))
        .await?;
    let frontier = upstream_frontier(&db, "mz_stream").await?;
    let mut driver = new_driver(&connector, &db, "mz_stream", &tables, frontier)?;
    run(&mut driver, Until::Frontier(frontier)).await?;

    db.ddl(&["ALTER TABLE t ALTER COLUMN v INT64"]).await?;
    let inserted = db.exec(&s(&["INSERT INTO t (id) VALUES (2)"])).await?;
    let expected = vec![
        Row(vec![Value::Int64(1), Value::Int64(10)]),
        Row(vec![Value::Int64(2), Value::Null]),
    ];
    run(&mut driver, Until::Frontier(next(inserted))).await?;
    assert_eq!(driver.contents(t), expected, "stream");

    let snapshot = snapshot(&db, "mz_stream", &tables, next(inserted)).await?;
    assert_eq!(snapshot, vec![expected], "snapshot");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")] // allow(test-attribute)
async fn a_column_dropped_and_added_back_fails_its_table() -> anyhow::Result<()> {
    let Some(emulator) = emulator() else {
        return Ok(());
    };
    let db = emulator
        .database(
            Dialect::GoogleSql,
            &[
                "CREATE TABLE t (id INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (id)",
                "CREATE CHANGE STREAM mz_stream FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')",
            ],
        )
        .await?;
    let connector = SpannerConnector::with_options(options());
    let tables = reader_tables(&connector, &db, "mz_stream", &[1]).await?;
    let t = TableId(1);

    db.exec(&s(&["INSERT INTO t (id, v) VALUES (1, 'x')"]))
        .await?;
    let frontier = upstream_frontier(&db, "mz_stream").await?;
    let mut driver = new_driver(&connector, &db, "mz_stream", &tables, frontier)?;
    run(&mut driver, Until::Frontier(frontier)).await?;

    // No record shows the change: the row keeps its key, and the column list
    // of later records is the discovered one.
    db.ddl(&["ALTER TABLE t DROP COLUMN v"]).await?;
    db.ddl(&["ALTER TABLE t ADD COLUMN v STRING(MAX)"]).await?;
    let err = definite(driver.run(Until::Frontier(Offset(u64::MAX))).await)?;
    assert_eq!(err.scope(), ErrorScope::Table(t), "{err}");
    assert!(
        err.message().contains("upstream column v was dropped"),
        "{err}"
    );
    Ok(())
}

// The conformance kit, against an emulator database.

/// An emulator database as the kit's upstream.
struct SpannerUpstream<'a> {
    db: &'a TestDb,
    stream: &'a str,
}

/// One mutation as DML: run `first`, then `if_absent` if `first` touched no row.
struct Write {
    first: String,
    if_absent: Option<String>,
}

#[async_trait(?Send)]
impl Upstream for SpannerUpstream<'_> {
    async fn apply(&mut self, txn: &[Mutation]) -> Result<(), String> {
        let writes = txn.iter().map(write).collect::<Result<Vec<_>, _>>()?;
        commit(&self.db.writer, &writes).await
    }

    async fn read_table(&mut self, table: &TableDesc) -> Result<Vec<Row>, String> {
        let table = ReaderTable {
            id: TableId(1),
            ingested: table.columns.iter().map(|c| c.name.clone()).collect(),
            desc: table.clone(),
            options: Config::new(),
        };
        let read = async {
            let frontier = upstream_frontier(self.db, self.stream).await?;
            snapshot(self.db, self.stream, &[table], frontier).await
        };
        let mut tables = read.await.map_err(|e| format!("{e:#}"))?;
        Ok(tables.remove(0))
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
        Ok(())
    }

    async fn drop_column(&mut self, table: &TableRef, column: &str) -> Result<(), UpstreamError> {
        let name = table_name(table)?;
        self.ddl(format!("ALTER TABLE {name} DROP COLUMN `{column}`"))
            .await?;
        Ok(())
    }

    async fn drop_table(&mut self, table: &TableRef) -> Result<(), UpstreamError> {
        let name = table_name(table)?;
        self.ddl(format!("DROP TABLE {name}")).await?;
        Ok(())
    }
}

impl SpannerUpstream<'_> {
    async fn ddl(&self, statement: String) -> Result<(), String> {
        self.db
            .ddl(&[&statement])
            .await
            .map_err(|e| format!("{e:#}"))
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
        stream: "mz_stream",
    };
    let report = conformance::run_all(
        &CONNECTOR,
        &db.connection(),
        &source("mz_stream"),
        &mut upstream,
    )
    .await;
    println!("{report}");
    // The emulator commits one transaction per timestamp and cannot inject
    // faults, so `ties` and `upstream_faults` are skipped.
    report.assert_passed_except(&[Check::Ties, Check::UpstreamFaults]);
    Ok(())
}
