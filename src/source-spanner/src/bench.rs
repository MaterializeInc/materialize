// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Benchmarks of the connector's own CPU cost per row, without the network.
//!
//! They feed synthetic Spanner responses through the production decode path:
//! snapshot rows through [`RowDecoder`], change stream rows through
//! [`RowParser`], and whole partitions through [`run_partitions`] into SDK
//! [`Change`]s. Not covered: the client's gRPC and protobuf decoding, and
//! anything in Materialize past the SDK traits. Ignored by default, run with:
//!
//! ```text
//! cargo test --profile optimized -p mz-source-spanner --lib bench -- \
//!     --ignored --nocapture --test-threads 1
//! ```

use std::hint::black_box;
use std::pin::pin;
use std::sync::Arc;
use std::time::Instant;

use base64::Engine;
use futures::future::{self, Either};
use futures::stream::{self, StreamExt};
use google_cloud_spanner::model;
use google_cloud_spanner::value::Value as SpannerValue;
use mz_source_sdk::Offset;
use mz_source_sdk::catalog::Column;
use mz_source_sdk::reader::{Change, TableId};
use mz_source_sdk::types::Row;
use serde_json::{Value as JsonValue, json};
use tokio::sync::mpsc;

use crate::change_stream::{
    ChangeStreamOptions, Context, Event, MAX_BATCH, Msg, PartitionStream, Record, run_partitions,
};
use crate::client::Dialect;
use crate::record::RowParser;
use crate::snapshot::RowDecoder;
use crate::types::{CommitTs, TableSchema, column_type_from_record_type};

/// Timed repetitions per case, after one warm-up.
const REPS: usize = 7;
/// Rows per [`SnapshotWriter::rows`](mz_source_sdk::reader::SnapshotWriter::rows)
/// call, as the connector sends them.
const SNAPSHOT_BATCH: usize = 1024;
/// Commit timestamp of the first synthetic transaction.
const BASE: u64 = 1_790_000_000_000_000;

/// A column type, as change records name it, and a value for row `i` in
/// Spanner's JSON value encoding.
struct Col {
    name: &'static str,
    record_type: &'static str,
    sample: fn(usize) -> JsonValue,
}

fn f(i: usize) -> f64 {
    f64::from(u32::try_from(i % 1_000_000).expect("fits"))
}

const BOOL: Col = Col {
    name: "bool",
    record_type: r#"{"code":"BOOL"}"#,
    sample: |i| json!(i % 2 == 0),
};
const INT64: Col = Col {
    name: "int64",
    record_type: r#"{"code":"INT64"}"#,
    sample: |i| json!((i * 1_000_003).to_string()),
};
const FLOAT64: Col = Col {
    name: "float64",
    record_type: r#"{"code":"FLOAT64"}"#,
    sample: |i| json!(f(i) * 0.25 + 0.1),
};
const NUMERIC: Col = Col {
    name: "numeric",
    record_type: r#"{"code":"NUMERIC"}"#,
    sample: |i| json!(format!("{i}.{:09}", i % 1000)),
};
const STRING: Col = Col {
    name: "string",
    record_type: r#"{"code":"STRING"}"#,
    sample: |i| json!(format!("text value {i:012}")),
};
const BYTES: Col = Col {
    name: "bytes",
    record_type: r#"{"code":"BYTES"}"#,
    sample: |i| {
        let bytes: Vec<u8> = (0..32)
            .map(|b| u8::try_from((i + b) % 256).expect("fits"))
            .collect();
        json!(base64::engine::general_purpose::STANDARD.encode(bytes))
    },
};
const DATE: Col = Col {
    name: "date",
    record_type: r#"{"code":"DATE"}"#,
    sample: |i| {
        json!(format!(
            "20{:02}-{:02}-{:02}",
            i % 30,
            i % 12 + 1,
            i % 28 + 1
        ))
    },
};
const TIMESTAMP: Col = Col {
    name: "timestamp",
    record_type: r#"{"code":"TIMESTAMP"}"#,
    sample: |i| {
        json!(format!(
            "2024-{:02}-{:02}T{:02}:{:02}:{:02}.{:06}Z",
            i % 12 + 1,
            i % 28 + 1,
            i % 24,
            i % 60,
            (i / 60) % 60,
            i % 1_000_000
        ))
    },
};
const JSON: Col = Col {
    name: "json",
    record_type: r#"{"code":"JSON"}"#,
    sample: |i| json!(format!(r#"{{"id":{i},"tags":["a","b"],"ok":true}}"#)),
};
const UUID: Col = Col {
    name: "uuid",
    record_type: r#"{"code":"UUID"}"#,
    sample: |i| json!(format!("123e4567-e89b-12d3-a456-{i:012x}")),
};
const INT64_ARRAY: Col = Col {
    name: "array<int64>",
    record_type: r#"{"array_element_type":{"code":"INT64"},"code":"ARRAY"}"#,
    sample: |i| {
        json!([
            i.to_string(),
            (i + 1).to_string(),
            (i + 2).to_string(),
            "-7"
        ])
    },
};
const STRING_ARRAY: Col = Col {
    name: "array<string>",
    record_type: r#"{"array_element_type":{"code":"STRING"},"code":"ARRAY"}"#,
    sample: |i| json!(["alpha", "beta", format!("v{i}"), "delta"]),
};
const NARROW_STRING: Col = Col {
    name: "string",
    record_type: r#"{"code":"STRING"}"#,
    sample: |i| json!(format!("narrow {i:011}")),
};

/// A table: an INT64 key `id` followed by `columns`.
struct Shape {
    name: String,
    columns: Vec<&'static Col>,
}

impl Shape {
    fn of(name: &str, columns: Vec<&'static Col>) -> Shape {
        Shape {
            name: name.into(),
            columns,
        }
    }

    /// Ten columns of one type, to measure the cost per value of that type.
    fn ten(col: &'static Col) -> Shape {
        Shape::of(&format!("10x {}", col.name), vec![col; 10])
    }

    /// The table's column names and record types, key first.
    fn record_columns(&self) -> Vec<(String, &'static str)> {
        let mut out = vec![("id".to_string(), INT64.record_type)];
        for (i, c) in self.columns.iter().enumerate() {
            out.push((format!("c{i}"), c.record_type));
        }
        out
    }

    fn table(&self) -> TableSchema {
        let columns = self
            .record_columns()
            .into_iter()
            .map(|(name, ty)| Column {
                nullable: name != "id",
                name,
                ty: column_type_from_record_type(&serde_json::from_str(ty).expect("valid"))
                    .expect("supported"),
            })
            .collect();
        TableSchema {
            reference: vec![String::new(), "t".into()],
            columns,
            key: vec![0],
        }
    }

    fn keys(&self, i: usize) -> JsonValue {
        json!({"id": (INT64.sample)(i)})
    }

    fn new_values(&self, i: usize) -> JsonValue {
        let mut out = serde_json::Map::new();
        for (c, col) in self.columns.iter().enumerate() {
            out.insert(format!("c{c}"), (col.sample)(i));
        }
        JsonValue::Object(out)
    }

    fn snapshot_row(&self, i: usize) -> Vec<SpannerValue> {
        let mut out = vec![proto(&(INT64.sample)(i))];
        out.extend(self.columns.iter().map(|c| proto(&(c.sample)(i))));
        out
    }

    /// One GoogleSQL change stream row: a data change record with one mod
    /// per row in `rows`.
    fn google_row(&self, commit: Offset, rows: std::ops::Range<usize>) -> Vec<SpannerValue> {
        let s = |s: &str| SpannerValue::from(s.to_string());
        let list = SpannerValue::from;
        let column_types = self
            .record_columns()
            .iter()
            .enumerate()
            .map(|(i, (name, ty))| {
                list(vec![
                    s(name),
                    s(ty),
                    SpannerValue::from(i == 0),
                    s(&(i + 1).to_string()),
                ])
            })
            .collect();
        let mods = rows
            .map(|i| {
                list(vec![
                    s(&self.keys(i).to_string()),
                    s(&self.new_values(i).to_string()),
                    s("{}"),
                ])
            })
            .collect();
        let record = list(vec![
            s(&CommitTs(commit).to_string()),
            s("00000000"),
            s(&commit.0.to_string()),
            SpannerValue::from(true),
            s("t"),
            list(column_types),
            list(mods),
            s("UPDATE"),
            s("NEW_ROW"),
            s("1"),
            s("1"),
            s(""),
            SpannerValue::from(false),
        ]);
        let change_record = list(vec![list(vec![record]), list(vec![]), list(vec![])]);
        vec![list(vec![change_record])]
    }

    /// The same record as a PostgreSQL dialect database returns it.
    fn postgres_row(&self, commit: Offset, rows: std::ops::Range<usize>) -> Vec<SpannerValue> {
        let column_types: Vec<_> = self
            .record_columns()
            .iter()
            .enumerate()
            .map(|(i, (name, ty))| {
                json!({
                    "name": name,
                    "type": serde_json::from_str::<JsonValue>(ty).expect("valid"),
                    "is_primary_key": i == 0,
                    "ordinal_position": i + 1,
                })
            })
            .collect();
        let mods: Vec<_> = rows
            .map(|i| json!({"keys": self.keys(i), "new_values": self.new_values(i), "old_values": {}}))
            .collect();
        let record = json!({"data_change_record": {
            "commit_timestamp": CommitTs(commit).to_string().replace('Z', "+00:00"),
            "record_sequence": "00000000",
            "server_transaction_id": commit.0.to_string(),
            "is_last_record_in_transaction_in_partition": true,
            "table_name": "t",
            "column_types": column_types,
            "mods": mods,
            "mod_type": "UPDATE",
            "value_capture_type": "NEW_ROW",
            "number_of_records_in_transaction": 1,
            "number_of_partitions_in_transaction": 1,
            "transaction_tag": "",
            "is_system_transaction": false,
        }});
        vec![SpannerValue::from(record.to_string())]
    }
}

fn proto(v: &JsonValue) -> SpannerValue {
    match v {
        JsonValue::Null => SpannerValue::null(),
        JsonValue::Bool(b) => SpannerValue::from(*b),
        JsonValue::Number(n) => SpannerValue::from(n.as_f64().expect("finite")),
        JsonValue::String(s) => SpannerValue::from(s.clone()),
        JsonValue::Array(a) => SpannerValue::from(a.iter().map(proto).collect::<Vec<_>>()),
        JsonValue::Object(_) => unreachable!("Spanner values are never objects"),
    }
}

/// The type of the `ChangeRecord` column of a GoogleSQL change stream query.
pub(crate) fn change_record_type() -> model::Type {
    let scalar = |code: &str| json!({ "code": code });
    let array = |element: JsonValue| json!({"code": "ARRAY", "arrayElementType": element});
    let fields = |fields: &[(&str, JsonValue)]| {
        let fields: Vec<_> = fields
            .iter()
            .map(|(name, ty)| json!({"name": name, "type": ty}))
            .collect();
        json!({"code": "STRUCT", "structType": {"fields": fields}})
    };
    let data = fields(&[
        ("commit_timestamp", scalar("TIMESTAMP")),
        ("record_sequence", scalar("STRING")),
        ("server_transaction_id", scalar("STRING")),
        ("is_last_record_in_transaction_in_partition", scalar("BOOL")),
        ("table_name", scalar("STRING")),
        (
            "column_types",
            array(fields(&[
                ("name", scalar("STRING")),
                ("type", scalar("JSON")),
                ("is_primary_key", scalar("BOOL")),
                ("ordinal_position", scalar("INT64")),
            ])),
        ),
        (
            "mods",
            array(fields(&[
                ("keys", scalar("JSON")),
                ("new_values", scalar("JSON")),
                ("old_values", scalar("JSON")),
            ])),
        ),
        ("mod_type", scalar("STRING")),
        ("value_capture_type", scalar("STRING")),
        ("number_of_records_in_transaction", scalar("INT64")),
        ("number_of_partitions_in_transaction", scalar("INT64")),
        ("transaction_tag", scalar("STRING")),
        ("is_system_transaction", scalar("BOOL")),
    ]);
    let heartbeat = fields(&[("timestamp", scalar("TIMESTAMP"))]);
    let child = fields(&[
        ("start_timestamp", scalar("TIMESTAMP")),
        ("record_sequence", scalar("STRING")),
        (
            "child_partitions",
            array(fields(&[
                ("token", scalar("STRING")),
                ("parent_partition_tokens", array(scalar("STRING"))),
            ])),
        ),
    ]);
    let record = array(fields(&[
        ("data_change_record", array(data)),
        ("heartbeat_record", array(heartbeat)),
        ("child_partitions_record", array(child)),
    ]));
    serde_json::from_value(record).expect("a valid type")
}

/// Runs `run` on a fresh `setup()` input per repetition and prints the
/// minimum and median time per unit. Only `run` is timed. Its output is
/// dropped after the clock stops.
fn measure<I, O>(
    path: &str,
    shape: &str,
    units: usize,
    mut setup: impl FnMut() -> I,
    mut run: impl FnMut(I) -> O,
) {
    let mut times = Vec::with_capacity(REPS);
    for rep in 0..=REPS {
        let input = setup();
        let start = Instant::now();
        let output = black_box(run(input));
        let elapsed = start.elapsed();
        drop(output);
        if rep > 0 {
            times.push(elapsed.as_secs_f64() * 1e9 / f(units));
        }
    }
    times.sort_by(f64::total_cmp);
    println!(
        "bench {path:<24} {shape:<20} min {:>8.1} ns  median {:>8.1} ns",
        times[0],
        times[times.len() / 2]
    );
}

fn type_shapes() -> Vec<Shape> {
    let mut shapes = vec![
        Shape::of("key only", vec![]),
        Shape::of("narrow", vec![&INT64, &NARROW_STRING]),
        Shape::of(
            "wide",
            vec![
                &INT64, &INT64, &INT64, &INT64, &BOOL, &BOOL, &FLOAT64, &FLOAT64, &NUMERIC,
                &NUMERIC, &NUMERIC, &STRING, &STRING, &STRING, &STRING, &DATE, &TIMESTAMP,
                &TIMESTAMP, &UUID,
            ],
        ),
    ];
    for col in [
        &BOOL,
        &INT64,
        &FLOAT64,
        &NUMERIC,
        &STRING,
        &BYTES,
        &DATE,
        &TIMESTAMP,
        &JSON,
        &UUID,
        &INT64_ARRAY,
        &STRING_ARRAY,
    ] {
        shapes.push(Shape::ten(col));
    }
    shapes
}

#[test] // allow(test-attribute)
#[ignore]
fn bench_snapshot_decode() {
    const ROWS: usize = 32 * 1024;
    for shape in type_shapes() {
        let table = shape.table();
        let decoder = RowDecoder::new(&table);
        let input: Vec<_> = (0..ROWS).map(|i| shape.snapshot_row(i)).collect();
        measure(
            "snapshot row",
            &shape.name,
            ROWS,
            || input.clone(),
            |rows| {
                let mut batches = Vec::with_capacity(ROWS / SNAPSHOT_BATCH);
                let mut batch: Vec<Row> = Vec::with_capacity(SNAPSHOT_BATCH);
                for row in rows {
                    batch.push(decoder.decode(row).expect("decodes"));
                    if batch.len() == SNAPSHOT_BATCH {
                        batches.push(std::mem::replace(
                            &mut batch,
                            Vec::with_capacity(SNAPSHOT_BATCH),
                        ));
                    }
                }
                batches.push(batch);
                batches
            },
        );
    }
}

/// `count` change stream rows of `shape`, one transaction each, with `mods`
/// changes per transaction.
fn change_rows(
    shape: &Shape,
    dialect: Dialect,
    count: usize,
    mods: usize,
) -> Vec<Vec<SpannerValue>> {
    (0..count)
        .map(|t| {
            let commit = Offset(BASE + u64::try_from(t).expect("fits"));
            let rows = t * mods..(t + 1) * mods;
            match dialect {
                Dialect::GoogleSql => shape.google_row(commit, rows),
                Dialect::PostgreSql => shape.postgres_row(commit, rows),
            }
        })
        .collect()
}

#[test] // allow(test-attribute)
#[ignore]
fn bench_change_record_parse() {
    const CHANGES: usize = 16 * 1024;
    let ty = change_record_type();
    for dialect in [Dialect::GoogleSql, Dialect::PostgreSql] {
        for mods in [1, 128] {
            let path = format!("parse {dialect:?} {mods}/rec");
            for shape in type_shapes() {
                let ctx = Context::new("cs", dialect, vec![shape.table()], 1000);
                let mut parser = RowParser::new(Arc::new(ctx));
                let input = change_rows(&shape, dialect, CHANGES / mods, mods);
                measure(
                    &path,
                    &shape.name,
                    CHANGES,
                    || (),
                    |()| {
                        input
                            .iter()
                            .map(|row| parser.parse(row, Some(&ty)).expect("parses"))
                            .collect::<Vec<_>>()
                    },
                );
            }
        }
    }
}

/// The whole reader loop: partitions parse their rows, the loop assembles
/// and releases transactions, and the consumer converts events to SDK
/// [`Change`]s as the connector does. Cases with 256 partitions compare
/// releasing after every message (`b1`) with releasing per batch.
#[test] // allow(test-attribute)
#[ignore]
fn bench_change_stream() {
    const CHANGES: usize = 16 * 1024;
    let ty = Arc::new(change_record_type());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let shapes = [
        Shape::of("narrow", vec![&INT64, &NARROW_STRING]),
        Shape::of(
            "wide",
            vec![
                &INT64, &INT64, &INT64, &INT64, &BOOL, &BOOL, &FLOAT64, &FLOAT64, &NUMERIC,
                &NUMERIC, &NUMERIC, &STRING, &STRING, &STRING, &STRING, &DATE, &TIMESTAMP,
                &TIMESTAMP, &UUID,
            ],
        ),
    ];
    for dialect in [Dialect::GoogleSql, Dialect::PostgreSql] {
        for (mods, partitions, max_batch) in [
            (1, 4, MAX_BATCH),
            (128, 4, MAX_BATCH),
            (1, 256, 1),
            (1, 256, MAX_BATCH),
        ] {
            let path = format!("stream {dialect:?} {mods}/txn");
            for shape in &shapes {
                let name = match partitions {
                    4 => shape.name.clone(),
                    _ => format!("{} p{partitions} b{max_batch}", shape.name),
                };
                let ctx = Arc::new(Context::new("cs", dialect, vec![shape.table()], 1000));
                let txns = CHANGES / mods;
                let rows = change_rows(shape, dialect, txns, mods);
                let end = Offset(BASE + u64::try_from(txns).expect("fits"));
                measure(
                    &path,
                    &name,
                    CHANGES,
                    // Partition k reads every `partitions`-th transaction.
                    || {
                        let mut parts = vec![Vec::new(); partitions];
                        for (t, row) in rows.iter().enumerate() {
                            parts[t % partitions].push(row.clone());
                        }
                        parts
                    },
                    |parts| {
                        let mut parts: Vec<_> = parts.into_iter().map(Some).collect();
                        let open = |token: Option<Arc<str>>, start: Offset| -> PartitionStream {
                            let Some(token) = token else {
                                let tokens = (0..partitions).map(|k| Arc::from(k.to_string()));
                                let children = Record::ChildPartitions {
                                    start,
                                    tokens: tokens.collect(),
                                };
                                return Box::pin(stream::iter([
                                    Msg::Records(vec![children]),
                                    Msg::Finished,
                                ]));
                            };
                            let k: usize = token.parse().expect("a partition number");
                            let rows = parts[k].take().expect("each partition starts once");
                            let mut parser = RowParser::new(Arc::clone(&ctx));
                            let ty = Arc::clone(&ty);
                            // A heartbeat moves the partition to `end`, where
                            // it stays open.
                            let heartbeat = Record::Heartbeat(Offset(end.0 - 1));
                            Box::pin(
                                stream::iter(rows)
                                    .map(move |row| match parser.parse(&row, Some(&ty)) {
                                        Ok(records) => Msg::Records(records),
                                        Err(e) => Msg::Failed(e),
                                    })
                                    .chain(stream::iter([Msg::Records(vec![heartbeat])]))
                                    .chain(stream::pending()),
                            )
                        };
                        let (tx, mut rx) = mpsc::channel(64);
                        let read_ahead = ChangeStreamOptions::DEFAULT.read_ahead.as_micros();
                        let read_ahead = u64::try_from(read_ahead).expect("fits");
                        let read =
                            run_partitions(&ctx, Offset(BASE), tx, max_batch, read_ahead, open);
                        let write = async {
                            let mut out = Vec::new();
                            while let Some(event) = rx.recv().await {
                                match event {
                                    Event::Transaction { offset, changes } => {
                                        let changes: Vec<_> = changes
                                            .into_iter()
                                            .map(|(table, kind)| Change {
                                                table: TableId(u32::try_from(table).expect("fits")),
                                                kind,
                                            })
                                            .collect();
                                        out.push((offset, changes));
                                    }
                                    Event::Progress(frontier) if frontier >= end => break,
                                    _ => {}
                                }
                            }
                            out
                        };
                        let out = match runtime.block_on(future::select(pin!(read), pin!(write))) {
                            Either::Right((out, _)) => out,
                            Either::Left((result, _)) => panic!("the reader stopped: {result:?}"),
                        };
                        assert_eq!(out.iter().map(|(_, c)| c.len()).sum::<usize>(), CHANGES);
                        out
                    },
                );
            }
        }
    }
}
