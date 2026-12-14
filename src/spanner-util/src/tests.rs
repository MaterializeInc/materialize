// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Tests against a real Spanner engine.
//!
//! They need a plaintext endpoint that takes no credentials, named by
//! `MZ_TEST_SPANNER_ENDPOINT`, with project and instance `default`. A
//! single-server Spanner Omni started with `--listen-addresses 0.0.0.0` is
//! one. Without the variable each test prints a line and passes.
//!
//! The emulator is not a substitute. It never spreads a transaction over
//! partitions and it records a `replace` as an insert.

use std::collections::BTreeMap;
use std::time::Duration;

use mz_repr::{RelationDesc, Row};

use crate::admin::AdminClient;
use crate::cdc::{ChangeStreamEvent, ChangeStreamReader, REQUIRED_VALUE_CAPTURE_TYPE};
use crate::config::{Client, Config};
use crate::decode::SpannerRowDecoder;
use crate::desc::SpannerTableDesc;
use crate::inspect::{self, WatchedColumns};
use crate::timestamp::CommitTimestamp;
use crate::{SpannerError, quote_identifier, snapshot};

const HEARTBEAT: Duration = Duration::from_millis(200);
/// The one project and instance of a Spanner Omni single-server deployment.
const PROJECT: &str = "default";
const INSTANCE: &str = "default";

/// A database that exists for one test.
struct TestDb {
    admin: AdminClient,
    client: Client,
    name: String,
}

impl TestDb {
    /// Creates a database with `ddl`, or returns `None` if no test endpoint
    /// is configured.
    async fn new(ddl: &[&str]) -> Option<TestDb> {
        let Ok(endpoint) = std::env::var("MZ_TEST_SPANNER_ENDPOINT") else {
            println!("skipped: MZ_TEST_SPANNER_ENDPOINT is not set");
            return None;
        };
        let name = format!("mz{:08x}", rand::random::<u32>());
        let admin = AdminClient::connect(&endpoint, PROJECT, INSTANCE)
            .await
            .expect("admin connects");
        admin
            .create_database(&name)
            .await
            .expect("database is created");
        let mut config = Config::new(PROJECT, INSTANCE, &name);
        config.endpoint = Some(endpoint);
        let client = Client::connect(config).await.expect("client connects");
        let db = TestDb {
            admin,
            client,
            name,
        };
        db.ddl(ddl).await;
        Some(db)
    }

    async fn ddl(&self, statements: &[&str]) {
        self.admin
            .update_ddl(
                &self.name,
                statements.iter().map(|s| s.to_string()).collect(),
            )
            .await
            .expect("ddl applies");
    }

    /// Runs `statements` in one transaction and returns its commit timestamp.
    async fn dml(&self, statements: &[&str]) -> CommitTimestamp {
        let result = self
            .client
            .database()
            .read_write_transaction()
            .build()
            .run(async |tx| {
                for statement in statements {
                    tx.execute_update(*statement).await?;
                }
                Ok(())
            })
            .await
            .expect("transaction commits");
        let commit = result.commit_response.commit_timestamp.expect("committed");
        CommitTimestamp::from_wkt(&commit).expect("in range")
    }

    async fn table(&self, name: &str) -> SpannerTableDesc {
        let tables = inspect::tables(&self.client).await.expect("tables");
        let raw = tables
            .iter()
            .find(|t| crate::desc::qualified_table_name(&t.schema_name, &t.name) == name)
            .unwrap_or_else(|| panic!("table {name} exists"));
        SpannerTableDesc::new(raw)
    }

    /// Reads the table as of `at`, or as of now.
    async fn snapshot(
        &self,
        table: &SpannerTableDesc,
        decoder: &SpannerRowDecoder,
        at: Option<CommitTimestamp>,
    ) -> BTreeMap<Row, i64> {
        let sql =
            inspect::select_statement(&table.schema_name, &table.name, decoder.column_names());
        let mut transaction = self.client.database().single_use();
        if let Some(at) = at {
            transaction = transaction.set_timestamp_bound(inspect::read_at(at));
        }
        let mut results = transaction
            .build()
            .execute_query(sql.as_str())
            .await
            .expect("snapshot query runs");
        let mut rows = BTreeMap::new();
        let mut row = Row::default();
        while let Some(result) = results.next().await.transpose().expect("row") {
            decoder
                .decode_values(result.raw_values(), &mut row)
                .expect("snapshot row decodes");
            *rows.entry(row.clone()).or_insert(0) += 1;
        }
        rows
    }

    async fn drop(self) {
        self.admin
            .drop_database(&self.name)
            .await
            .expect("database is dropped");
    }
}

fn relation_desc(table: &SpannerTableDesc) -> RelationDesc {
    let mut builder = RelationDesc::builder();
    for column in table.columns.iter() {
        if let Some(ty) = &column.column_type {
            builder = builder.with_column(column.name.as_ref(), ty.clone());
        }
    }
    builder.finish()
}

fn change_stream_ddl(name: &str, watching: &str) -> String {
    format!(
        "CREATE CHANGE STREAM {name} FOR {watching} \
         OPTIONS (value_capture_type = '{REQUIRED_VALUE_CAPTURE_TYPE}')"
    )
}

/// The state of one table, rebuilt from change records on top of a snapshot.
struct Replica {
    table: SpannerTableDesc,
    decoder: SpannerRowDecoder,
    rows: BTreeMap<Row, i64>,
    /// Updates the frontier has not passed. More records with the same
    /// commit timestamp can still arrive from other partitions.
    pending: Vec<(CommitTimestamp, Row, i64)>,
}

impl Replica {
    async fn new(db: &TestDb, table: &str, at: CommitTimestamp) -> Replica {
        let table = db.table(table).await;
        let decoder = table.decoder(&relation_desc(&table)).expect("decoder");
        let rows = db.snapshot(&table, &decoder, Some(at)).await;
        Replica {
            table,
            decoder,
            rows,
            pending: Vec::new(),
        }
    }

    fn apply(&mut self, event: &ChangeStreamEvent) {
        match event {
            ChangeStreamEvent::Data(record) => {
                if record.table_name != self.table.qualified_name() {
                    return;
                }
                assert_eq!(record.value_capture_type, REQUIRED_VALUE_CAPTURE_TYPE);
                record.check_columns(&self.table).expect("columns match");
                let commit = record.commit_timestamp;
                record
                    .decode_mods(&self.decoder, |row, diff| {
                        let row = row.expect("row decodes").clone();
                        self.pending.push((commit, row, diff));
                    })
                    .expect("mods decode");
            }
            ChangeStreamEvent::Progress(frontier) => {
                let (complete, pending) = std::mem::take(&mut self.pending)
                    .into_iter()
                    .partition(|(commit, _, _)| commit < frontier);
                self.pending = pending;
                for (_, row, diff) in complete {
                    *self.rows.entry(row).or_insert(0) += diff;
                }
                assert!(
                    self.rows.values().all(|count| *count >= 0),
                    "a row of {} was retracted that the replica does not hold",
                    self.table.name
                );
                self.rows.retain(|_, count| *count != 0);
            }
        }
    }

    /// Asserts that the replica equals the table as of `at`.
    async fn assert_matches(&self, db: &TestDb, at: Option<CommitTimestamp>, context: &str) {
        let expected = db.snapshot(&self.table, &self.decoder, at).await;
        assert_eq!(
            self.rows, expected,
            "{context}: replica of {} differs from the table as of {at:?}",
            self.table.name
        );
    }
}

/// Reads `reader` into `replicas` until the frontier is past `until`. At each
/// progress statement, checks every replica against the table as of just
/// before the new frontier.
async fn read_until(
    db: &TestDb,
    reader: &mut ChangeStreamReader,
    replicas: &mut [&mut Replica],
    until: CommitTimestamp,
) -> CommitTimestamp {
    loop {
        let event = tokio::time::timeout(Duration::from_secs(60), reader.next())
            .await
            .expect("the stream makes progress")
            .expect("the stream is healthy");
        for replica in replicas.iter_mut() {
            replica.apply(&event);
        }
        if let ChangeStreamEvent::Progress(frontier) = event {
            let complete = CommitTimestamp::from_micros(frontier.micros() - 1);
            for replica in replicas.iter() {
                replica
                    .assert_matches(db, Some(complete), "at a progress statement")
                    .await;
            }
            if frontier > until {
                return frontier;
            }
        }
    }
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function
async fn inspect_tables_and_streams() {
    let Some(db) = TestDb::new(&[
        "CREATE TABLE t (k INT64 NOT NULL, a STRING(MAX), g INT64 AS (k + 1) STORED, \
         iv ARRAY<FLOAT64>) PRIMARY KEY (k)",
        "CREATE SCHEMA sch",
        "CREATE TABLE sch.Mixed (`Select` STRING(10) NOT NULL, b BYTES(MAX) NOT NULL, v NUMERIC) \
         PRIMARY KEY (b, `Select`)",
        &change_stream_ddl("cs_all", "ALL"),
        "CREATE CHANGE STREAM cs_some FOR t(a), sch.Mixed OPTIONS (exclude_ttl_deletes = true)",
    ])
    .await
    else {
        return;
    };

    assert_eq!(
        inspect::database_dialect(&db.client)
            .await
            .expect("dialect"),
        inspect::DIALECT_GOOGLE_SQL
    );

    let t = db.table("t").await;
    let columns: Vec<_> = t
        .columns
        .iter()
        .map(|c| {
            (
                c.name.as_ref(),
                c.raw_type.as_ref(),
                c.primary_key_ordinal,
                c.is_excluded(),
            )
        })
        .collect();
    assert_eq!(
        columns,
        [
            ("k", "INT64", Some(0), false),
            ("a", "STRING(MAX)", None, false),
            ("g", "INT64", None, true),
            ("iv", "ARRAY<FLOAT64>", None, false),
        ],
        "a generated column outside the key is excluded"
    );

    let mixed = db.table("sch.Mixed").await;
    let key: Vec<_> = mixed
        .primary_key()
        .expect("key")
        .iter()
        .map(|c| c.name.to_string())
        .collect();
    assert_eq!(key, ["b", "Select"], "key columns come in key order");

    let all = inspect::change_stream(&db.client, "cs_all")
        .await
        .expect("query")
        .expect("exists");
    assert!(all.all);
    assert_eq!(all.unusable_reason(), None);
    assert_eq!(all.watched("sch", "Mixed"), Some(&WatchedColumns::All));

    let some = inspect::change_stream(&db.client, "cs_some")
        .await
        .expect("query")
        .expect("exists");
    assert!(!some.all);
    assert_eq!(
        some.watched("", "t"),
        Some(&WatchedColumns::Some(["a".to_string()].into()))
    );
    assert_eq!(some.watched("sch", "Mixed"), Some(&WatchedColumns::All));
    assert_eq!(some.watched("", "other"), None);
    assert!(
        some.unusable_reason()
            .expect("unusable")
            .contains("value_capture_type"),
        "the default capture type cannot rebuild old rows"
    );

    assert_eq!(
        inspect::change_stream(&db.client, "nope")
            .await
            .expect("query"),
        None
    );
    db.drop().await;
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function
async fn stream_rebuilds_table() {
    let Some(db) = TestDb::new(&[
        "CREATE TABLE t (k INT64 NOT NULL, a STRING(MAX), b INT64, \
         ts TIMESTAMP OPTIONS (allow_commit_timestamp = true)) PRIMARY KEY (k)",
        "CREATE TABLE child (k INT64 NOT NULL, ck INT64 NOT NULL, v STRING(MAX)) \
         PRIMARY KEY (k, ck), INTERLEAVE IN PARENT t ON DELETE CASCADE",
        &change_stream_ddl("cs", "ALL"),
    ])
    .await
    else {
        return;
    };

    db.dml(&["INSERT INTO t (k, a, b) VALUES (100, 'before', 1), (101, 'before', 2)"])
        .await;
    let snapshot_at = inspect::strong_read_timestamp(&db.client)
        .await
        .expect("timestamp");
    let mut t = Replica::new(&db, "t", snapshot_at).await;
    let mut child = Replica::new(&db, "child", snapshot_at).await;
    assert_eq!(t.rows.len(), 2);

    let mut reader = ChangeStreamReader::new(
        db.client.clone(),
        "cs",
        snapshot_at.step_forward(),
        HEARTBEAT,
    )
    .expect("reader starts");

    let transactions: &[&[&str]] = &[
        &["INSERT INTO t (k, a, b) VALUES (1, 'a1', 10)"],
        &["UPDATE t SET a = 'a2' WHERE k = 1"],
        &["UPDATE t SET b = NULL WHERE k = 1"],
        // Setting a column to the value it has still produces a record.
        &["UPDATE t SET a = 'a2' WHERE k = 1"],
        &[
            "UPDATE t SET a = 'x' WHERE k = 1",
            "UPDATE t SET a = 'y' WHERE k = 1",
        ],
        &[
            "DELETE FROM t WHERE k = 1",
            "INSERT INTO t (k, a) VALUES (1, 'reborn')",
        ],
        &[
            "INSERT INTO t (k, a) VALUES (2, 'i')",
            "UPDATE t SET b = 1 WHERE k = 2",
        ],
        &[
            "INSERT INTO t (k, a) VALUES (3, 'gone')",
            "DELETE FROM t WHERE k = 3",
        ],
        &["UPDATE t SET ts = PENDING_COMMIT_TIMESTAMP() WHERE k = 1"],
        &["UPDATE t SET a = 'after-ts' WHERE k = 1"],
        &["INSERT OR UPDATE INTO t (k, a) VALUES (1, 'upserted'), (4, 'new')"],
        &["INSERT INTO child (k, ck, v) VALUES (1, 1, 'v'), (1, 2, 'w'), (100, 1, 'x')"],
        &[
            "UPDATE t SET b = 7 WHERE k >= 100",
            "UPDATE child SET v = 'z' WHERE k = 100",
        ],
        // The delete cascades to two child rows.
        &["DELETE FROM t WHERE k = 1"],
        &["DELETE FROM t WHERE k = 101"],
    ];
    let mut last = snapshot_at;
    for statements in transactions {
        last = db.dml(statements).await;
    }

    read_until(&db, &mut reader, &mut [&mut t, &mut child], last).await;
    t.assert_matches(&db, None, "after the last transaction")
        .await;
    child
        .assert_matches(&db, None, "after the last transaction")
        .await;
    assert_eq!(t.rows.len(), 3);
    assert_eq!(child.rows.len(), 1);
    db.drop().await;
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function
async fn stream_and_snapshot_encode_alike() {
    let Some(db) = TestDb::new(&[
        "CREATE TABLE ty (k_f64 FLOAT64 NOT NULL, k_ts TIMESTAMP NOT NULL, k_num NUMERIC NOT NULL, \
         c_bool BOOL, c_int64 INT64, c_f32 FLOAT32, c_f64 FLOAT64, c_num NUMERIC, \
         c_str STRING(MAX), c_bytes BYTES(MAX), c_date DATE, c_ts TIMESTAMP, c_json JSON, \
         c_uuid UUID, a_bool ARRAY<BOOL>, a_int64 ARRAY<INT64>, a_f32 ARRAY<FLOAT32>, \
         a_f64 ARRAY<FLOAT64>, a_num ARRAY<NUMERIC>, a_str ARRAY<STRING(MAX)>, \
         a_bytes ARRAY<BYTES(MAX)>, a_date ARRAY<DATE>, a_ts ARRAY<TIMESTAMP>, \
         a_json ARRAY<JSON>, a_uuid ARRAY<UUID>) PRIMARY KEY (k_f64, k_ts, k_num)",
        &change_stream_ddl("cs", "ALL"),
    ])
    .await
    else {
        return;
    };

    let snapshot_at = inspect::strong_read_timestamp(&db.client)
        .await
        .expect("timestamp");
    let mut ty = Replica::new(&db, "ty", snapshot_at).await;
    let mut reader = ChangeStreamReader::new(
        db.client.clone(),
        "cs",
        snapshot_at.step_forward(),
        HEARTBEAT,
    )
    .expect("reader starts");

    db.dml(&[
        // Values at the edges of each type.
        r#"INSERT INTO ty (k_f64, k_ts, k_num, c_bool, c_int64, c_f32, c_f64, c_num, c_str,
               c_bytes, c_date, c_ts, c_json, c_uuid, a_bool, a_int64, a_f32, a_f64, a_num, a_str,
               a_bytes, a_date, a_ts, a_json, a_uuid)
           VALUES (-0.0, TIMESTAMP '2026-01-01T00:00:00.123456789Z', NUMERIC '1.50',
               true, -9223372036854775807 - 1, CAST(3.4028234e38 AS FLOAT32), -0.0,
               NUMERIC '99999999999999999999999999999.999999999', 'héllo "q" \\ \n 🎉',
               b'\x00\xff\x10', DATE '0001-01-01', TIMESTAMP '9999-12-31T23:59:59.999999999Z',
               JSON '{"z":1,"a":1.0,"big":12345678901234567890,"e":1e30,"n":null,"arr":[1, 2.50]}',
               CAST('6BA7B810-9dad-11d1-80b4-00c04fd430c8' AS UUID),
               [true, NULL, false], [1, NULL, 9223372036854775807],
               [CAST(1.5 AS FLOAT32), NULL, CAST('nan' AS FLOAT32), CAST(0.1 AS FLOAT32),
                CAST('-inf' AS FLOAT32)],
               [0.1, NULL, CAST('inf' AS FLOAT64), CAST('-inf' AS FLOAT64), CAST('nan' AS FLOAT64),
                5e-324, 1.7976931348623157e308, -0.0, 4.35, 1e21, 1e-7],
               [NUMERIC '0.000000001', NULL, NUMERIC '-1.10'], ['a', NULL, ''], [b'', NULL, b'ab'],
               [DATE '9999-12-31', NULL], [TIMESTAMP '0001-01-01T00:00:00Z', NULL],
               [JSON '1', NULL, JSON '"s"', JSON 'null'],
               [CAST('00000000-0000-0000-0000-000000000000' AS UUID), NULL])"#,
        // The same key but for a nanosecond, and empty or NULL everything.
        "INSERT INTO ty (k_f64, k_ts, k_num, c_str, c_bytes, c_json, a_int64, a_str) \
         VALUES (-0.0, TIMESTAMP '2026-01-01T00:00:00.123456788Z', NUMERIC '1.50', '', b'', \
                 JSON '[]', [], [])",
        "INSERT INTO ty (k_f64, k_ts, k_num, c_f64, c_json) VALUES \
         (CAST('inf' AS FLOAT64), TIMESTAMP '2026-01-01T00:00:00Z', NUMERIC '0', \
          2.2250738585072014e-308, JSON 'null'), \
         (CAST('-inf' AS FLOAT64), TIMESTAMP '2026-01-01T00:00:00.1Z', NUMERIC '-0.5', \
          123456789012345680.0, JSON '1.0')",
    ])
    .await;
    // NOTE: Spanner rejects NaN as a key value, so no key holds one.
    //
    // Later records of a row report the key as Spanner stores it, which for
    // `-0.0` is not as it was written.
    db.dml(&["UPDATE ty SET c_str = 'updated' WHERE true"])
        .await;
    let last = db
        .dml(&["UPDATE ty SET c_int64 = 1 WHERE c_bool IS NULL"])
        .await;
    read_until(&db, &mut reader, &mut [&mut ty], last).await;
    assert_eq!(ty.rows.len(), 4);
    assert!(
        ty.rows.values().all(|count| *count == 1),
        "every update retracted exactly the row the replica held"
    );

    let last = db.dml(&["DELETE FROM ty WHERE true"]).await;
    read_until(&db, &mut reader, &mut [&mut ty], last).await;
    assert!(ty.rows.is_empty(), "every retraction found its row");
    db.drop().await;
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function
async fn stream_follows_splits_and_resumes() {
    let Some(db) = TestDb::new(&[
        "CREATE TABLE t (k INT64 NOT NULL, v INT64) PRIMARY KEY (k)",
        &change_stream_ddl("cs", "ALL"),
    ])
    .await
    else {
        return;
    };
    db.dml(&["INSERT INTO t (k, v) VALUES (500, 0), (1500, 0), (2500, 0)"])
        .await;

    let snapshot_at = inspect::strong_read_timestamp(&db.client)
        .await
        .expect("timestamp");
    let mut t = Replica::new(&db, "t", snapshot_at).await;
    let mut reader = ChangeStreamReader::new(
        db.client.clone(),
        "cs",
        snapshot_at.step_forward(),
        HEARTBEAT,
    )
    .expect("reader starts");

    let last = db.dml(&["UPDATE t SET v = 1 WHERE true"]).await;
    let mut frontier = read_until(&db, &mut reader, &mut [&mut t], last).await;
    let partitions_before = reader.open_partitions();

    db.admin
        .add_split_points(
            &db.name,
            "t",
            vec![vec!["1000".into()], vec!["2000".into()]],
        )
        .await
        .expect("split points are added");

    // Write across the split points until one transaction's records arrive
    // from more than one partition.
    let mut spanned = false;
    for i in 2..60 {
        let commit = db.dml(&[&format!("UPDATE t SET v = {i} WHERE true")]).await;
        loop {
            let event = tokio::time::timeout(Duration::from_secs(60), reader.next())
                .await
                .expect("the stream makes progress")
                .expect("the stream is healthy");
            t.apply(&event);
            match event {
                ChangeStreamEvent::Data(record) => {
                    spanned |= record.number_of_partitions_in_transaction > 1;
                }
                ChangeStreamEvent::Progress(f) => {
                    frontier = f;
                    let complete = CommitTimestamp::from_micros(f.micros() - 1);
                    t.assert_matches(&db, Some(complete), "while partitions split")
                        .await;
                    if f > commit {
                        break;
                    }
                }
            }
        }
        if spanned {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert!(spanned, "no transaction spanned partitions after the split");
    assert!(
        reader.open_partitions() > partitions_before,
        "the split points did not add partitions"
    );

    // A new reader that starts at the frontier of the old one continues
    // without a gap or a repeat, as a restarted source does.
    drop(reader);
    let mut reader = ChangeStreamReader::new(db.client.clone(), "cs", frontier, HEARTBEAT)
        .expect("reader restarts");
    let last = db
        .dml(&[
            "UPDATE t SET v = -1 WHERE true",
            "INSERT INTO t (k, v) VALUES (3000, 1)",
        ])
        .await;
    read_until(&db, &mut reader, &mut [&mut t], last).await;
    t.assert_matches(&db, None, "after resuming").await;
    assert_eq!(t.rows.len(), 4);
    db.drop().await;
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function
async fn partitioned_snapshot_reads_one_timestamp() {
    let Some(db) = TestDb::new(&[
        "CREATE TABLE t (k INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (k)",
        "CREATE SCHEMA sch",
        "CREATE TABLE sch.`Order` (`Group` INT64 NOT NULL) PRIMARY KEY (`Group`)",
    ])
    .await
    else {
        return;
    };
    db.dml(&["INSERT INTO t (k, v) SELECT x, CAST(x AS STRING) FROM UNNEST(GENERATE_ARRAY(1, 3000)) AS x"])
        .await;
    db.dml(&["INSERT INTO sch.`Order` (`Group`) VALUES (1), (2)"])
        .await;
    db.admin
        .add_split_points(
            &db.name,
            "t",
            vec![vec!["1000".into()], vec!["2000".into()]],
        )
        .await
        .expect("split points are added");
    let at = inspect::strong_read_timestamp(&db.client)
        .await
        .expect("timestamp");
    // The snapshot must not see anything written after `at`.
    db.dml(&[
        "DELETE FROM t WHERE k > 2990",
        "DELETE FROM sch.`Order` WHERE true",
    ])
    .await;

    let table = db.table("t").await;
    let decoder = table.decoder(&relation_desc(&table)).expect("decoder");
    let partitions = snapshot::plan(&db.client, at, "", "t", decoder.column_names())
        .await
        .expect("plan");
    // A partition survives encoding and runs on another connection.
    let partitions: Vec<snapshot::SnapshotPartition> = partitions
        .iter()
        .map(|p| p.encode().expect("encodes"))
        .map(|bytes| snapshot::SnapshotPartition::decode(&bytes).expect("decodes"))
        .collect();
    assert!(
        partitions.len() > 1,
        "the split points make several partitions"
    );
    let mut config = Config::new(PROJECT, INSTANCE, &db.name);
    config.endpoint = std::env::var("MZ_TEST_SPANNER_ENDPOINT").ok();
    let other = Client::connect(config)
        .await
        .expect("second client connects");

    let mut rows = BTreeMap::new();
    let mut row = Row::default();
    for partition in &partitions {
        let mut reader = partition.read(&other).await.expect("partition reads");
        while let Some(values) = reader.next().await.expect("row") {
            decoder.decode_values(&values, &mut row).expect("decodes");
            *rows.entry(row.clone()).or_insert(0) += 1;
        }
    }
    assert_eq!(rows.len(), 3000);
    assert_eq!(rows, db.snapshot(&table, &decoder, Some(at)).await);
    assert_eq!(
        snapshot::count_rows(&db.client, at, "", "t")
            .await
            .expect("count"),
        3000
    );
    assert_eq!(
        snapshot::count_rows(&db.client, at, "sch", "Order")
            .await
            .expect("count"),
        2,
        "names that are keywords are quoted"
    );
    db.drop().await;
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function
async fn stream_errors_are_classified() {
    let Some(db) = TestDb::new(&[
        "CREATE TABLE t (k INT64 NOT NULL) PRIMARY KEY (k)",
        &change_stream_ddl("cs", "ALL"),
    ])
    .await
    else {
        return;
    };
    let now = inspect::strong_read_timestamp(&db.client)
        .await
        .expect("timestamp");

    async fn first_error(mut reader: ChangeStreamReader) -> SpannerError {
        loop {
            let event = tokio::time::timeout(Duration::from_secs(60), reader.next())
                .await
                .expect("the reader fails or progresses");
            if let Err(error) = event {
                return error;
            }
        }
    }

    let too_old = CommitTimestamp::from_micros(now.micros() - 86_400_000_000 * 365);
    let reader = ChangeStreamReader::new(db.client.clone(), "cs", too_old, HEARTBEAT)
        .expect("reader starts");
    let error = first_error(reader).await;
    assert!(
        error.is_definite(),
        "a start outside retention cannot recover: {error}"
    );

    let reader = ChangeStreamReader::new(db.client.clone(), "missing", now, HEARTBEAT)
        .expect("reader starts");
    let error = first_error(reader).await;
    assert!(
        error.is_definite(),
        "a missing stream cannot recover: {error}"
    );

    assert!(
        ChangeStreamReader::new(db.client.clone(), "cs; DROP", now, HEARTBEAT).is_err(),
        "a stream name that is not an identifier never reaches a query"
    );
    assert!(quote_identifier("a`b").contains("\\`"));
    db.drop().await;
}
