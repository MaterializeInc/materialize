// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Per-row cost of the SDK ingestion path, against building the same rows natively and against
//! the native load generators.
//!
//! The benchmarks are ignored by default. Run them in an optimized build:
//!
//! ```text
//! cargo test --profile optimized -p mz-storage --lib sdk::reader::tests::bench -- \
//!     --ignored --nocapture --test-threads 1
//! ```

use std::time::Instant;

use chrono::DateTime;
use mz_ore::cast::{CastFrom, CastLossy};
use mz_repr::adt::date::Date as MzDate;
use mz_repr::adt::timestamp::CheckedTimestamp;
use mz_repr::{RowPacker, strconv};
use mz_source_sdk::types::{Date, Timestamp};
use mz_source_sdk::validate::Projection;
use mz_storage_types::sources::load_generator::{Event as GeneratorEvent, Generator};

use super::*;
use crate::source::generator::{Counter, Tpch};

/// Rows per `rows` call, and per timed chunk.
const BATCH: usize = 1024;
const ROWS: usize = 256 * BATCH;
/// Timed runs per measurement, after one untimed warm-up run.
const REPS: usize = 9;
/// Distinct prebuilt batches that inputs cycle through.
const POOL: usize = 16;

const TEXTS: [&str; 8] = [
    "a",
    "short",
    "twelve chars",
    "medium length",
    "a somewhat longer text value",
    "0123456789abcdef0123456789abcdef",
    "x",
    "the quick brown fox jumps over the lazy dog, twice over",
];
const NUMERICS: [&str; 8] = [
    "0",
    "1.5",
    "-273.15",
    "12345.6789",
    "99999999.99",
    "0.000001",
    "-42",
    "3.14159265358979",
];
const DAYS: i32 = 19_000;
const SECONDS: i64 = 1_700_000_000;

#[derive(Clone, Copy, Debug)]
enum Shape {
    /// `bigint`, `int` and a short `text`.
    Narrow,
    /// 20 columns: 9 integer, boolean and float, 3 numeric, 4 text, a date, two timestamps and
    /// a uuid.
    Wide,
}

impl Shape {
    fn table(self, upsert: bool) -> TableDesc {
        let numeric = || DataType::Numeric {
            precision: None,
            scale: None,
        };
        let types = match self {
            Shape::Narrow => vec![DataType::Int64, DataType::Int32, DataType::Text],
            Shape::Wide => vec![
                DataType::Int64,
                DataType::Int32,
                DataType::Int64,
                DataType::Int16,
                DataType::Bool,
                DataType::Float64,
                DataType::Float64,
                numeric(),
                numeric(),
                numeric(),
                DataType::Text,
                DataType::Text,
                DataType::Text,
                DataType::Text,
                DataType::Date,
                DataType::Timestamp,
                DataType::TimestampTz,
                DataType::Uuid,
                DataType::Int32,
                DataType::Int64,
            ],
        };
        let last = types.len() - 1;
        TableDesc {
            reference: TableRef(vec![format!("{self:?}")]),
            columns: types
                .into_iter()
                .enumerate()
                .map(|(i, ty)| Column {
                    name: format!("c{i}"),
                    ty,
                    nullable: i == last,
                })
                .collect(),
            shape: if upsert {
                ChangeShape::Upsert { key: vec![0] }
            } else {
                ChangeShape::Differential { key: None }
            },
            details: Details::default(),
        }
    }

    /// Row `i` as a connector writes it.
    fn sdk_row(self, i: usize) -> SdkRow {
        let n = i64::try_from(i).expect("small");
        let small = i32::try_from(i).expect("small");
        let text = |k: usize| Value::Text(TEXTS[(i + k) % 8].to_string());
        SdkRow(match self {
            Shape::Narrow => vec![Value::Int64(n), Value::Int32(small), text(0)],
            Shape::Wide => {
                let numeric = |k: usize| Value::Numeric(NUMERICS[(i + k) % 8].to_string());
                let ts = Timestamp {
                    seconds: SECONDS + n,
                    nanos: u32::try_from(i % 1000).expect("small") * 1000,
                };
                vec![
                    Value::Int64(n),
                    Value::Int32(small),
                    Value::Int64(n * 1_000_003),
                    Value::Int16(i16::try_from(i % 30_000).expect("small")),
                    Value::Bool(i % 2 == 0),
                    Value::Float64(f64::cast_lossy(n) * 0.5),
                    Value::Float64(1.0 / f64::cast_lossy(n + 1)),
                    numeric(0),
                    numeric(3),
                    numeric(5),
                    text(0),
                    text(1),
                    text(2),
                    text(3),
                    Value::Date(Date {
                        days: DAYS + small % 1000,
                    }),
                    Value::Timestamp(ts),
                    Value::TimestampTz(ts),
                    Value::Uuid(u128::cast_from(i).to_be_bytes()),
                    Value::Int32(small % 1000),
                    if i % 2 == 0 {
                        Value::Null
                    } else {
                        Value::Int64(n)
                    },
                ]
            }
        })
    }

    /// Pushes row `i` straight from the source values, as a native source decodes it.
    fn push_native(self, i: usize, packer: &mut RowPacker) {
        let n = i64::try_from(i).expect("small");
        let small = i32::try_from(i).expect("small");
        packer.push(Datum::Int64(n));
        packer.push(Datum::Int32(small));
        if let Shape::Narrow = self {
            packer.push(Datum::String(TEXTS[i % 8]));
            return;
        }
        packer.push(Datum::Int64(n * 1_000_003));
        packer.push(Datum::Int16(i16::try_from(i % 30_000).expect("small")));
        packer.push(Datum::from(i % 2 == 0));
        packer.push(Datum::Float64((f64::cast_lossy(n) * 0.5).into()));
        packer.push(Datum::Float64((1.0 / f64::cast_lossy(n + 1)).into()));
        for k in [0, 3, 5] {
            let numeric = strconv::parse_numeric(NUMERICS[(i + k) % 8]).expect("valid");
            packer.push(Datum::Numeric(numeric));
        }
        for k in 0..4 {
            packer.push(Datum::String(TEXTS[(i + k) % 8]));
        }
        let date = MzDate::from_unix_epoch(DAYS + small % 1000).expect("valid");
        packer.push(Datum::Date(date));
        let ts =
            DateTime::from_timestamp_micros((SECONDS + n) * 1_000_000 + n % 1000).expect("valid");
        let naive = CheckedTimestamp::from_timestamplike(ts.naive_utc()).expect("valid");
        packer.push(Datum::Timestamp(naive));
        packer.push(Datum::TimestampTz(
            CheckedTimestamp::from_timestamplike(ts).expect("valid"),
        ));
        packer.push(Datum::Uuid(uuid::Uuid::from_u128(u128::cast_from(i))));
        packer.push(Datum::Int32(small % 1000));
        packer.push(if i % 2 == 0 {
            Datum::Null
        } else {
            Datum::Int64(n)
        });
    }

    /// The message a native source would emit for row `i`, in the form the SDK converter makes.
    fn native_message(self, i: usize, upsert: bool, scratch: &mut Row) -> SourceMessage {
        let key = if upsert {
            scratch
                .packer()
                .push_list_with(|packer| self.push_native(i, packer));
            Row::pack_slice(&[Datum::Int64(i64::try_from(i).expect("small"))])
        } else {
            self.push_native(i, &mut scratch.packer());
            Row::default()
        };
        SourceMessage {
            key,
            value: scratch.clone(),
            metadata: Row::default(),
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Mode {
    /// Snapshot rows of an `Upsert` table, or of a `Differential` one.
    Snapshot { upsert: bool },
    /// Streamed `Upsert` changes, `per_offset` to an offset.
    Stream { per_offset: usize },
}

const MODES: [Mode; 4] = [
    Mode::Snapshot { upsert: false },
    Mode::Snapshot { upsert: true },
    Mode::Stream { per_offset: BATCH },
    Mode::Stream { per_offset: 1 },
];

impl Mode {
    fn upsert(self) -> bool {
        match self {
            Mode::Snapshot { upsert } => upsert,
            Mode::Stream { .. } => true,
        }
    }

    fn plan(self, shape: Shape) -> TablePlan {
        let snapshot = matches!(self, Mode::Snapshot { .. });
        plan(0, shape.table(self.upsert()), Offset(1), snapshot)
    }
}

fn label(shape: Shape, mode: Mode) -> String {
    let mode = match mode {
        Mode::Snapshot { upsert: false } => "snapshot differential".to_string(),
        Mode::Snapshot { upsert: true } => "snapshot upsert".to_string(),
        Mode::Stream { per_offset } => format!("stream upsert {per_offset}/offset"),
    };
    format!("{shape:?} {mode}").to_lowercase()
}

fn upsert_change(row: SdkRow) -> Change {
    Change {
        table: TableId(0),
        kind: ChangeKind::Upsert(row),
    }
}

fn chunk_rows(chunk: usize) -> std::ops::Range<usize> {
    chunk * BATCH..(chunk + 1) * BATCH
}

/// Time spent inside [`Stopwatch::time`] calls.
#[derive(Default)]
struct Stopwatch(Duration);

impl Stopwatch {
    fn time<T>(&mut self, f: impl FnOnce() -> T) -> T {
        let start = Instant::now();
        let out = f();
        self.0 += start.elapsed();
        out
    }
}

/// The nanoseconds per row of each timed run of `run`, sorted. Other work on the machine only
/// adds time, so the minimum is the closest to the cost of the code.
fn measure(mut run: impl FnMut() -> Duration) -> Vec<f64> {
    run();
    let mut ns: Vec<_> = (0..REPS)
        .map(|_| run().as_secs_f64() * 1e9 / f64::cast_lossy(ROWS))
        .collect();
    ns.sort_by(f64::total_cmp);
    ns
}

fn report(config: &str, part: &str, ns: &[f64]) {
    println!(
        "{config:<34} {part:<14} min {:>7.1}  median {:>7.1}  max {:>7.1} ns/row  {:>6.2} Mrows/s",
        ns[0],
        ns[ns.len() / 2],
        ns[ns.len() - 1],
        1e3 / ns[0],
    );
}

/// Drops every event in `rx`, and returns the number of updates they held.
fn drain(rx: &mut mpsc::UnboundedReceiver<Envelope>) -> usize {
    let mut updates = 0;
    while let Ok((event, _permit)) = rx.try_recv() {
        if let Event::Data { batches, .. } = event {
            updates += batches.iter().map(|(_, u)| u.len()).sum::<usize>();
        }
    }
    updates
}

/// Times each step of the SDK path on one thread, on prebuilt connector rows, next to building
/// the same messages natively. `other` is what the writer call costs beyond validation and
/// conversion: buffering, the channel, and dropping the connector's rows.
///
/// NOTE: Every step reads a fresh copy of its batch, as the writer call does. Reading the shared
/// pool instead made the wide steps cost up to 1.4x more than the writer call that contains them.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[ignore]
fn bench_sdk_steps() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");

    for shape in [Shape::Narrow, Shape::Wide] {
        for mode in MODES {
            let config = label(shape, mode);
            let upsert = mode.upsert();
            let tables = vec![mode.plan(shape)];
            let reader_tables = vec![reader_table(&tables[0])];
            let requests = [SnapshotTable {
                table: TableId(0),
                frontier: Offset(1),
            }];
            let snapshot_checker = || {
                let mut checker = SnapshotChecker::new(&reader_tables, &requests);
                checker.start(TableId(0), Offset(1)).expect("valid");
                checker
            };
            let pool: Vec<Vec<SdkRow>> = (0..POOL)
                .map(|chunk| chunk_rows(chunk).map(|i| shape.sdk_row(i)).collect())
                .collect();
            let change_pool: Vec<Vec<Change>> = pool
                .iter()
                .map(|rows| rows.iter().cloned().map(upsert_change).collect())
                .collect();
            let mut converter = Converter::new(TableId(0), &tables[0].details).expect("valid");
            let mut convert = |row: &SdkRow| {
                if upsert {
                    converter.upsert(row).expect("valid")
                } else {
                    converter
                        .differential(row)
                        .expect("valid")
                        .expect("no row error")
                }
            };

            let mut scratch = Row::default();
            for i in chunk_rows(1) {
                let (sdk, native) = (
                    convert(&shape.sdk_row(i)),
                    shape.native_message(i, upsert, &mut scratch),
                );
                assert_eq!((sdk.key, sdk.value), (native.key, native.value), "row {i}");
            }

            let native = measure(|| {
                let mut watch = Stopwatch::default();
                for chunk in 0..ROWS / BATCH {
                    let messages: Vec<_> = watch.time(|| {
                        chunk_rows(chunk)
                            .map(|i| shape.native_message(i, upsert, &mut scratch))
                            .collect()
                    });
                    drop(messages);
                }
                watch.0
            });
            let build = measure(|| {
                let mut watch = Stopwatch::default();
                for chunk in 0..ROWS / BATCH {
                    let rows: Vec<_> =
                        watch.time(|| chunk_rows(chunk).map(|i| shape.sdk_row(i)).collect());
                    drop(rows);
                }
                watch.0
            });
            let validate = measure(|| {
                let mut watch = Stopwatch::default();
                let mut snapshot = snapshot_checker();
                let mut stream = ChangeChecker::new(&reader_tables, Offset(1));
                let mut offset = 1;
                for chunk in 0..ROWS / BATCH {
                    match mode {
                        Mode::Snapshot { .. } => {
                            let rows = pool[chunk % POOL].clone();
                            watch
                                .time(|| snapshot.rows(TableId(0), &rows))
                                .expect("valid");
                        }
                        Mode::Stream { per_offset } => {
                            let changes = change_pool[chunk % POOL].clone();
                            watch.time(|| {
                                for part in changes.chunks(per_offset) {
                                    stream.changes(Offset(offset), part).expect("valid");
                                    offset += 1;
                                }
                            });
                        }
                    }
                }
                watch.0
            });
            let columns = &tables[0].details.table.columns;
            let projection = Projection::new(TableId(0), columns, columns).expect("valid");
            let apply = measure(|| {
                let mut watch = Stopwatch::default();
                for chunk in 0..ROWS / BATCH {
                    let rows = pool[chunk % POOL].clone();
                    let applied: Vec<_> =
                        watch.time(|| rows.iter().map(|row| projection.apply(row)).collect());
                    drop((rows, applied));
                }
                watch.0
            });
            let converted = measure(|| {
                let mut watch = Stopwatch::default();
                for chunk in 0..ROWS / BATCH {
                    let rows = pool[chunk % POOL].clone();
                    let messages: Vec<_> = watch.time(|| rows.iter().map(&mut convert).collect());
                    drop((rows, messages));
                }
                watch.0
            });
            let writer = measure(|| {
                let mut watch = Stopwatch::default();
                let (events, mut rx) = Events::channel(1);
                let failed = Notify::new();
                let mut snapshot = SnapshotOut::new(snapshot_checker(), &tables, &events, &failed);
                let mut stream = ChangeOut::new(
                    &reader_tables,
                    Offset(1),
                    &tables,
                    &events,
                    usize::MAX,
                    &failed,
                );
                let mut offset = 1;
                let mut updates = 0;
                for chunk in 0..ROWS / BATCH {
                    match mode {
                        Mode::Snapshot { .. } => {
                            let rows = pool[chunk % POOL].clone();
                            watch
                                .time(|| runtime.block_on(snapshot.rows(TableId(0), rows)))
                                .expect("valid");
                        }
                        Mode::Stream { per_offset } => {
                            let parts: Vec<_> = change_pool[chunk % POOL]
                                .chunks(per_offset)
                                .map(<[Change]>::to_vec)
                                .collect();
                            watch.time(|| {
                                runtime.block_on(async {
                                    for part in parts {
                                        stream.changes(Offset(offset), part).await.expect("valid");
                                        offset += 1;
                                    }
                                })
                            });
                        }
                    }
                    updates += drain(&mut rx);
                }
                watch.time(|| runtime.block_on(stream.end()));
                updates += drain(&mut rx);
                assert_eq!(updates, ROWS);
                watch.0
            });
            let drop_input = measure(|| {
                let mut watch = Stopwatch::default();
                for chunk in 0..ROWS / BATCH {
                    let rows = pool[chunk % POOL].clone();
                    watch.time(|| drop(rows));
                }
                watch.0
            });

            report(&config, "native", &native);
            report(&config, "sdk row build", &build);
            report(&config, "validate", &validate);
            report(&config, "apply", &apply);
            report(&config, "convert", &converted);
            report(&config, "writer call", &writer);
            report(&config, "drop input", &drop_input);
            let other = writer[0] - validate[0] - converted[0];
            let sdk = build[0] + writer[0];
            println!(
                "{config:<34} other {other:.1} ns/row, sdk total {sdk:.1} ns/row, {:.2}x native",
                sdk / native[0],
            );
        }
    }
}

/// A connector that makes up [`ROWS`] rows with no I/O, as a snapshot or as a stream.
#[derive(Debug)]
struct Synthetic {
    /// Lends its info.
    mock: MockConnector,
    shape: Shape,
    mode: Mode,
}

#[async_trait]
impl SourceConnector for Synthetic {
    fn info(&self) -> &ConnectorInfo {
        self.mock.info()
    }

    async fn check_connection(
        &self,
        _: &dyn ConnectorContext,
        _: &Config,
    ) -> Result<(), ConnectorError> {
        Ok(())
    }

    async fn discover(
        &self,
        _: &dyn ConnectorContext,
        _: &Config,
        _: &Config,
    ) -> Result<Discovery, ConnectorError> {
        Err(ConnectorError::transient("not used"))
    }

    async fn upstream_frontier(
        &self,
        _: &dyn ConnectorContext,
        _: &Config,
        _: &Config,
    ) -> Result<Offset, ConnectorError> {
        Ok(Offset(1))
    }

    async fn open(&self, _: OpenRequest) -> Result<Box<dyn SourceReader>, ConnectorError> {
        Ok(Box::new(SyntheticReader {
            shape: self.shape,
            mode: self.mode,
        }))
    }
}

struct SyntheticReader {
    shape: Shape,
    mode: Mode,
}

#[async_trait]
impl SourceReader for SyntheticReader {
    async fn upstream_frontier(&self) -> Result<Offset, ConnectorError> {
        Ok(Offset(1))
    }

    async fn snapshot(
        &self,
        tables: &[SnapshotTable],
        out: &mut dyn SnapshotWriter,
    ) -> Result<(), ConnectorError> {
        let SnapshotTable { table, frontier } = tables[0];
        out.start(table, frontier).await?;
        for chunk in 0..ROWS / BATCH {
            let rows = chunk_rows(chunk).map(|i| self.shape.sdk_row(i)).collect();
            out.rows(table, rows).await?;
        }
        out.finish(table).await
    }

    async fn stream(
        &self,
        from: Offset,
        out: &mut dyn ChangeWriter,
    ) -> Result<StreamEnd, ConnectorError> {
        let Mode::Stream { per_offset } = self.mode else {
            return std::future::pending().await;
        };
        let mut offset = from;
        for start in (0..ROWS).step_by(per_offset) {
            let changes = (start..start + per_offset)
                .map(|i| upsert_change(self.shape.sdk_row(i)))
                .collect();
            out.changes(offset, changes).await?;
            offset = Offset(offset.0 + 1);
        }
        out.progress(offset).await?;
        Ok(StreamEnd::UpstreamClosed)
    }
}

/// Runs the reader task with a synthetic connector that builds its rows as it writes them, and
/// times it until the operator side has received every row.
#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
#[ignore]
async fn bench_reader_task() {
    for shape in [Shape::Narrow, Shape::Wide] {
        for mode in MODES {
            let mut ns = vec![];
            for rep in 0..=REPS {
                let connector = Synthetic {
                    mock: MockConnector::new(MockUpstream::new()),
                    shape,
                    mode,
                };
                let start = Instant::now();
                let mut harness = Harness::start_with(
                    Box::new(connector),
                    Events::channel(1),
                    usize::MAX,
                    vec![mode.plan(shape)],
                );
                let mut updates = 0;
                loop {
                    let (event, _permit) = harness.events.recv().await.expect("an event");
                    match event {
                        Event::Data { batches, .. } => {
                            updates += batches.iter().map(|(_, u)| u.len()).sum::<usize>();
                        }
                        Event::SnapshotDone { .. } | Event::Ended => break,
                        Event::Failed(error) => panic!("reader failed: {error:?}"),
                        _ => {}
                    }
                }
                let elapsed = start.elapsed();
                assert_eq!(updates, ROWS);
                if rep > 0 {
                    ns.push(elapsed.as_secs_f64() * 1e9 / f64::cast_lossy(ROWS));
                }
            }
            ns.sort_by(f64::total_cmp);
            report(&label(shape, mode), "reader task", &ns);
        }
    }
}

/// Times the native load generators' iterators, which are what a native source runs per row
/// before handing it to timely.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[ignore]
fn bench_native_generators() {
    let counter = Counter {
        max_cardinality: None,
    };
    // Scale factor 0.1. The first `ROWS` rows are mostly orders and their line items.
    let tpch = Tpch {
        count_supplier: 1_000,
        count_part: 20_000,
        count_customer: 15_000,
        count_orders: 150_000,
        count_clerk: 1_000,
        tick: Duration::ZERO,
    };
    let generators: [(&str, &dyn Generator); 2] = [("counter", &counter), ("tpch", &tpch)];
    for (name, generator) in generators {
        let mut columns = 0;
        let ns = measure(|| {
            let mut watch = Stopwatch::default();
            let mut updates = generator.by_seed(SYSTEM_TIME.clone(), None, MzOffset::from(0));
            columns = 0;
            for _ in 0..ROWS / BATCH {
                let messages: Vec<_> = watch.time(|| {
                    let mut messages = Vec::with_capacity(BATCH);
                    while messages.len() < BATCH {
                        let (_, event) = updates.next().expect("enough rows");
                        if let GeneratorEvent::Message(offset, (value, diff)) = event {
                            let message = SourceMessage {
                                key: Row::default(),
                                value,
                                metadata: Row::default(),
                            };
                            messages.push((message, offset, diff));
                        }
                    }
                    messages
                });
                columns += messages
                    .iter()
                    .map(|(m, _, _)| m.value.iter().count())
                    .sum::<usize>();
            }
            watch.0
        });
        let columns = f64::cast_lossy(columns) / f64::cast_lossy(ROWS);
        report(
            &format!("{name} ({columns:.1} columns/row)"),
            "generator",
            &ns,
        );
    }
}
