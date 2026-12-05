// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The reference driver models the adapter: snapshot frontiers, resumption, rewinds, retries,
//! schema projection, and the rules only it can check.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use mz_source_sdk::catalog::{ChangeShape, Column, Details, Discovery, TableDesc, TableRef};
use mz_source_sdk::config::Config;
use mz_source_sdk::spec::{Capabilities, ConnectorInfo};
use mz_source_sdk::testkit::driver::{Driver, DriverOptions, Event, RunError, Until};
use mz_source_sdk::testkit::faults::FaultPlan;
use mz_source_sdk::testkit::mock::{MockConnector, MockUpstream};
use mz_source_sdk::testkit::{Mutation, Upstream};
use mz_source_sdk::types::{DataType, Row, Value};
use mz_source_sdk::validate::Rule;
use mz_source_sdk::{
    Change, ChangeKind, ChangeWriter, ConnectorContext, ConnectorError, ErrorKind, ErrorScope,
    Offset, OpenRequest, ReaderTable, SnapshotTable, SnapshotWriter, SourceConnector, SourceReader,
    StreamEnd, TableId,
};

fn int(name: &str) -> Column {
    Column {
        name: name.into(),
        ty: DataType::Int64,
        nullable: false,
    }
}

fn text(name: &str) -> Column {
    Column {
        name: name.into(),
        ty: DataType::Text,
        nullable: true,
    }
}

fn desc(name: &str, columns: Vec<Column>, shape: ChangeShape) -> TableDesc {
    TableDesc {
        reference: TableRef(vec![name.into()]),
        columns,
        shape,
        details: Details::default(),
    }
}

fn reader_table(id: u32, desc: &TableDesc) -> ReaderTable {
    ReaderTable {
        id: TableId(id),
        ingested: desc.columns.iter().map(|c| c.name.clone()).collect(),
        desc: desc.clone(),
    }
}

fn upsert_table(name: &str) -> TableDesc {
    desc(
        name,
        vec![int("id"), text("name")],
        ChangeShape::Upsert { key: vec![0] },
    )
}

fn differential_table(name: &str) -> TableDesc {
    desc(
        name,
        vec![int("id"), text("name")],
        ChangeShape::Differential { key: None },
    )
}

fn row(id: i64, name: &str) -> Row {
    Row(vec![Value::Int64(id), Value::Text(name.into())])
}

fn driver<'a>(connector: &'a dyn SourceConnector, tables: &[TableDesc], pin: Offset) -> Driver<'a> {
    let mut driver = Driver::new(
        connector,
        Config::new(),
        Config::new(),
        DriverOptions::default(),
    );
    for (i, table) in tables.iter().enumerate() {
        let id = u32::try_from(i).unwrap();
        driver.add_table(reader_table(id, table), pin).unwrap();
    }
    driver
}

/// One call a [`Scripted`] reader makes.
#[derive(Clone, Debug)]
enum Step {
    Start(u32, u64),
    Rows(u32, Vec<Row>),
    Finish(u32),
    Schema(u32, Vec<Column>),
    Changes(u64, Vec<(u32, ChangeKind)>),
    Progress(u64),
    Fail(ConnectorError),
    /// Ends the stream with [`StreamEnd::UpstreamClosed`].
    Close,
    /// Stops the snapshot here without returning.
    Hang,
}

/// A connector whose readers replay fixed scripts, then wait forever.
struct Scripted {
    info: ConnectorInfo,
    tables: Vec<TableDesc>,
    snapshot: Vec<Step>,
    stream: Vec<Step>,
    committed: Arc<Mutex<Vec<Offset>>>,
    /// Calls to `revalidate` across readers.
    revalidations: Arc<AtomicUsize>,
    /// Fails the `revalidate` call with this index across readers, counting from 0.
    revalidate_fails: Option<(usize, ConnectorError)>,
    /// Ignores the errors writer calls return and runs the next step.
    swallows_errors: bool,
    /// Fails every `committed` call with this error.
    committed_fails: Option<ConnectorError>,
}

impl Scripted {
    fn new(tables: Vec<TableDesc>, snapshot: Vec<Step>, stream: Vec<Step>) -> Self {
        Scripted {
            info: ConnectorInfo {
                name: "scripted".into(),
                version: "1".into(),
                description: "replays a script".into(),
                capabilities: Capabilities::new().read_only_safe(),
                connection_options: vec![],
                source_options: vec![],
            },
            tables,
            snapshot,
            stream,
            committed: Arc::new(Mutex::new(vec![])),
            revalidations: Arc::new(AtomicUsize::new(0)),
            revalidate_fails: None,
            swallows_errors: false,
            committed_fails: None,
        }
    }
}

#[async_trait]
impl SourceConnector for Scripted {
    fn info(&self) -> &ConnectorInfo {
        &self.info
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
        Ok(Discovery {
            tables: self.tables.clone(),
            ..Default::default()
        })
    }

    async fn upstream_frontier(
        &self,
        _: &dyn ConnectorContext,
        _: &Config,
        _: &Config,
    ) -> Result<Offset, ConnectorError> {
        Ok(Offset(10))
    }

    async fn open(&self, _: OpenRequest) -> Result<Box<dyn SourceReader>, ConnectorError> {
        Ok(Box::new(ScriptedReader {
            snapshot: self.snapshot.clone(),
            stream: self.stream.clone(),
            committed: Arc::clone(&self.committed),
            revalidations: Arc::clone(&self.revalidations),
            revalidate_fails: self.revalidate_fails.clone(),
            swallows_errors: self.swallows_errors,
            committed_fails: self.committed_fails.clone(),
        }))
    }
}

struct ScriptedReader {
    snapshot: Vec<Step>,
    stream: Vec<Step>,
    committed: Arc<Mutex<Vec<Offset>>>,
    revalidations: Arc<AtomicUsize>,
    revalidate_fails: Option<(usize, ConnectorError)>,
    swallows_errors: bool,
    committed_fails: Option<ConnectorError>,
}

#[async_trait]
impl SourceReader for ScriptedReader {
    async fn upstream_frontier(&self) -> Result<Offset, ConnectorError> {
        Ok(Offset(10))
    }

    async fn revalidate(&self) -> Result<(), ConnectorError> {
        let call = self.revalidations.fetch_add(1, Ordering::SeqCst);
        match &self.revalidate_fails {
            Some((fails, error)) if *fails == call => Err(error.clone()),
            _ => Ok(()),
        }
    }

    async fn snapshot(
        &self,
        _: &[SnapshotTable],
        out: &mut dyn SnapshotWriter,
    ) -> Result<(), ConnectorError> {
        for step in self.snapshot.clone() {
            let result = match step {
                Step::Start(t, f) => out.start(TableId(t), Offset(f)).await,
                Step::Rows(t, rows) => out.rows(TableId(t), rows).await,
                Step::Finish(t) => out.finish(TableId(t)).await,
                Step::Schema(t, columns) => out.schema(TableId(t), columns).await,
                Step::Fail(error) => return Err(error),
                Step::Hang => std::future::pending().await,
                step => panic!("{step:?} is not a snapshot step"),
            };
            if !self.swallows_errors {
                result?;
            }
        }
        Ok(())
    }

    async fn stream(
        &self,
        _: Offset,
        out: &mut dyn ChangeWriter,
    ) -> Result<StreamEnd, ConnectorError> {
        for step in self.stream.clone() {
            let result = match step {
                Step::Schema(t, columns) => out.schema(TableId(t), columns).await,
                Step::Changes(offset, changes) => {
                    let changes = changes
                        .into_iter()
                        .map(|(t, kind)| Change {
                            table: TableId(t),
                            kind,
                        })
                        .collect();
                    out.changes(Offset(offset), changes).await
                }
                Step::Progress(f) => out.progress(Offset(f)).await,
                Step::Fail(error) => return Err(error),
                Step::Close => return Ok(StreamEnd::UpstreamClosed),
                step => panic!("{step:?} is not a stream step"),
            };
            if !self.swallows_errors {
                result?;
            }
        }
        std::future::pending().await
    }

    async fn committed(&self, frontier: Offset) -> Result<(), ConnectorError> {
        self.committed.lock().unwrap().push(frontier);
        match &self.committed_fails {
            Some(error) => Err(error.clone()),
            None => Ok(()),
        }
    }
}

/// Snapshot steps for empty tables `0..n` at frontier 10.
fn empty_snapshot(n: u32) -> Vec<Step> {
    let mut steps: Vec<Step> = (0..n).map(|t| Step::Start(t, 10)).collect();
    steps.extend((0..n).map(Step::Finish));
    steps
}

fn violation(result: Result<impl std::fmt::Debug, RunError>) -> mz_source_sdk::validate::Violation {
    match result {
        Err(RunError::ContractViolation(violation)) => violation,
        other => panic!("expected a contract violation, got {other:?}"),
    }
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn projects_declared_columns_by_name() {
    let tables = vec![upsert_table("t")];
    let connector = Scripted::new(
        tables.clone(),
        vec![
            Step::Start(0, 10),
            Step::Rows(0, vec![row(5, "s")]),
            Step::Finish(0),
        ],
        vec![
            Step::Schema(
                0,
                vec![
                    text("name"),
                    Column {
                        name: "extra".into(),
                        ty: DataType::Bool,
                        nullable: false,
                    },
                    int("id"),
                ],
            ),
            Step::Changes(
                20,
                vec![(
                    0,
                    ChangeKind::Upsert(Row(vec![
                        Value::Text("a".into()),
                        Value::Bool(true),
                        Value::Int64(1),
                    ])),
                )],
            ),
            Step::Progress(30),
        ],
    );
    let mut driver = driver(&connector, &tables, Offset(10));
    driver.run(Until::Frontier(Offset(30))).await.unwrap();
    assert_eq!(driver.contents(TableId(0)), vec![row(1, "a"), row(5, "s")]);
    assert_eq!(
        driver.contents_at(TableId(0), Offset(20)),
        Some(vec![row(5, "s")])
    );
    assert_eq!(driver.contents_at(TableId(0), Offset(31)), None);
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn dropped_ingested_column_is_a_definite_table_error() {
    let tables = vec![upsert_table("a"), upsert_table("b")];
    let connector = Scripted::new(
        tables.clone(),
        empty_snapshot(2),
        vec![
            Step::Schema(0, vec![int("id")]),
            Step::Changes(
                20,
                vec![
                    (0, ChangeKind::Upsert(Row(vec![Value::Int64(1)]))),
                    (1, ChangeKind::Upsert(row(2, "b"))),
                ],
            ),
            Step::Progress(30),
        ],
    );
    let mut driver = driver(&connector, &tables, Offset(10));
    driver.run(Until::Frontier(Offset(30))).await.unwrap();
    let error = driver.error(TableId(0)).expect("table a errored");
    assert_eq!(error.kind(), ErrorKind::Definite);
    assert_eq!(error.scope(), ErrorScope::Table(TableId(0)));
    assert!(driver.error(TableId(1)).is_none());
    assert_eq!(driver.contents(TableId(1)), vec![row(2, "b")]);
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn negative_counts_are_violations() {
    let tables = vec![differential_table("t")];
    let connector = Scripted::new(
        tables.clone(),
        empty_snapshot(1),
        vec![
            Step::Changes(20, vec![(0, ChangeKind::Retract(row(1, "a")))]),
            Step::Progress(30),
        ],
    );
    let mut driver = driver(&connector, &tables, Offset(10));
    let violation = violation(driver.run(Until::Frontier(Offset(30))).await);
    assert_eq!(violation.rule, Rule::NegativeCount);
    assert_eq!(violation.offset, Some(Offset(20)));
    assert_eq!(violation.table, Some(TableId(0)));
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn upsert_snapshot_keys_are_distinct() {
    let tables = vec![upsert_table("t")];
    let connector = Scripted::new(
        tables.clone(),
        vec![
            Step::Start(0, 10),
            Step::Rows(0, vec![row(1, "a"), row(2, "b")]),
            Step::Rows(0, vec![row(1, "c")]),
            Step::Finish(0),
        ],
        vec![],
    );
    let mut driver = driver(&connector, &tables, Offset(10));
    let violation = violation(driver.run(Until::Frontier(Offset(30))).await);
    assert_eq!(violation.rule, Rule::DuplicateKey);
    assert_eq!(violation.table, Some(TableId(0)));
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn retraction_before_insertion_within_an_offset_consolidates() {
    let tables = vec![differential_table("t")];
    let connector = Scripted::new(
        tables.clone(),
        empty_snapshot(1),
        vec![
            Step::Changes(20, vec![(0, ChangeKind::Retract(row(1, "a")))]),
            Step::Changes(20, vec![(0, ChangeKind::Insert(row(1, "a")))]),
            Step::Changes(20, vec![(0, ChangeKind::Insert(row(2, "b")))]),
            Step::Progress(30),
        ],
    );
    let mut driver = driver(&connector, &tables, Offset(10));
    driver.run(Until::Frontier(Offset(30))).await.unwrap();
    assert_eq!(driver.contents(TableId(0)), vec![row(2, "b")]);
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn swallowed_violations_fail_every_later_call() {
    let tables = vec![upsert_table("t")];
    let mut connector = Scripted::new(
        tables.clone(),
        empty_snapshot(1),
        vec![
            Step::Changes(0, vec![(0, ChangeKind::Upsert(row(1, "a")))]),
            Step::Changes(20, vec![(0, ChangeKind::Upsert(row(2, "b")))]),
            Step::Progress(30),
        ],
    );
    connector.swallows_errors = true;
    let mut driver = driver(&connector, &tables, Offset(10));
    let violation = violation(driver.run(Until::Frontier(Offset(30))).await);
    assert_eq!(violation.rule, Rule::OffsetZero);
    assert!(
        !driver
            .trace()
            .iter()
            .any(|e| matches!(e, Event::Changes(..) | Event::Progress(_))),
        "{:?}",
        driver.trace()
    );
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn snapshot_must_finish_every_table() {
    let tables = vec![upsert_table("t")];
    let connector = Scripted::new(tables.clone(), vec![Step::Start(0, 10)], vec![]);
    let mut driver = driver(&connector, &tables, Offset(10));
    let violation = violation(driver.run(Until::Frontier(Offset(30))).await);
    assert_eq!(violation.rule, Rule::SnapshotUnfinished);
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn definite_errors_stop_the_table() {
    let tables = vec![upsert_table("a"), upsert_table("b")];
    let connector = Scripted::new(
        tables.clone(),
        empty_snapshot(2),
        vec![Step::Fail(
            ConnectorError::definite("table dropped").for_table(TableId(1)),
        )],
    );
    let mut driver = driver(&connector, &tables, Offset(10));
    match driver.run(Until::Frontier(Offset(30))).await {
        Err(RunError::Definite(error)) => assert_eq!(error.message(), "table dropped"),
        other => panic!("expected a definite error, got {other:?}"),
    }
    assert!(driver.error(TableId(0)).is_none());
    assert!(driver.error(TableId(1)).is_some());
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn a_source_error_before_the_stream_spares_tables_that_start_later() {
    let tables = vec![upsert_table("a"), upsert_table("b")];
    let mut connector = Scripted::new(tables.clone(), vec![], vec![]);
    connector.revalidate_fails = Some((
        0,
        ConnectorError::definite("the start is outside the retention"),
    ));
    let mut driver = driver(&connector, &tables[..1], Offset(10));
    driver
        .add_table(reader_table(1, &tables[1]), Offset(50))
        .unwrap();
    assert!(matches!(
        driver.run(Until::Frontier(Offset(100))).await,
        Err(RunError::Definite(_))
    ));
    assert!(driver.error(TableId(0)).is_some());
    assert!(driver.error(TableId(1)).is_none());
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn transient_errors_retry_up_to_the_limit() {
    let tables = vec![upsert_table("t")];
    let connector = Scripted::new(
        tables.clone(),
        empty_snapshot(1),
        vec![Step::Fail(ConnectorError::transient("network"))],
    );
    let mut driver = driver(&connector, &tables, Offset(10));
    match driver.run(Until::Frontier(Offset(30))).await {
        Err(RunError::RetriesExhausted(errors)) => {
            assert_eq!(errors.len(), DriverOptions::default().max_retries + 1)
        }
        other => panic!("expected exhausted retries, got {other:?}"),
    }
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn committed_frontiers_never_decrease() {
    let tables = vec![upsert_table("t")];
    let connector = Scripted::new(
        tables.clone(),
        empty_snapshot(1),
        vec![
            Step::Changes(20, vec![(0, ChangeKind::Upsert(row(1, "a")))]),
            Step::Progress(25),
            Step::Progress(30),
        ],
    );
    let mut driver = driver(&connector, &tables, Offset(10));
    driver.run(Until::Frontier(Offset(30))).await.unwrap();
    let committed = connector.committed.lock().unwrap().clone();
    assert!(!committed.is_empty());
    assert!(committed.is_sorted(), "{committed:?}");
    assert!(*committed.last().unwrap() <= driver.frontier());
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn only_an_internal_committed_error_ends_the_run() {
    let tables = vec![upsert_table("t")];
    let run = async |error: ConnectorError| {
        let mut connector = Scripted::new(
            tables.clone(),
            empty_snapshot(1),
            vec![Step::Progress(25), Step::Progress(30)],
        );
        connector.committed_fails = Some(error);
        let mut driver = driver(&connector, &tables, Offset(10));
        let result = driver.run(Until::Frontier(Offset(30))).await;
        assert!(!connector.committed.lock().unwrap().is_empty());
        result
    };
    for error in [
        ConnectorError::transient("the upstream is away"),
        ConnectorError::definite("the slot is gone"),
    ] {
        run(error).await.unwrap();
    }
    let result = run(ConnectorError::internal("a bug")).await;
    assert!(matches!(result, Err(RunError::Internal(_))), "{result:?}");
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn a_timeout_names_what_the_run_waited_for() {
    let tables = vec![upsert_table("t")];
    let waiting = async |snapshot: Vec<Step>, stream: Vec<Step>| {
        let connector = Scripted::new(tables.clone(), snapshot, stream);
        let mut driver = driver(&connector, &tables, Offset(10));
        match driver.run(Until::Frontier(Offset(30))).await {
            Err(RunError::Timeout { waiting, .. }) => waiting,
            other => panic!("expected a timeout, got {other:?}"),
        }
    };
    assert_eq!(
        waiting(
            vec![Step::Start(0, 10), Step::Hang],
            vec![Step::Progress(25)]
        )
        .await,
        "`snapshot` to finish t"
    );
    assert_eq!(
        waiting(empty_snapshot(1), vec![Step::Progress(25)]).await,
        "`stream` to report progress past 25"
    );
}

async fn seeded_mock(table: TableDesc, rows: i64) -> MockUpstream {
    let mut upstream = MockUpstream::new();
    upstream.add_table(table.clone());
    for id in 0..rows {
        let kind = match table.shape {
            ChangeShape::Upsert { .. } => ChangeKind::Upsert(row(id, "x")),
            ChangeShape::Differential { .. } => ChangeKind::Insert(row(id, "x")),
        };
        let txn = [Mutation {
            table: table.clone(),
            kind,
        }];
        upstream.apply(&txn).await.unwrap();
    }
    upstream
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn restarts_mid_snapshot_by_snapshotting_again() {
    let table = upsert_table("t");
    let upstream = seeded_mock(table.clone(), 7).await;
    let connector = MockConnector::new(upstream.clone());
    let pin = upstream.frontier();
    let mut driver = driver(&connector, std::slice::from_ref(&table), pin);

    driver.run(Until::WriterCalls(2)).await.unwrap();
    assert_eq!(driver.table_frontier(TableId(0)), Offset(0));

    driver.run(Until::UpstreamFrontier).await.unwrap();
    assert_eq!(
        driver.contents(TableId(0)),
        upstream.contents_at(&table.reference, pin)
    );
    let snapshots: Vec<_> = driver
        .trace()
        .into_iter()
        .filter_map(|e| match e {
            Event::Open { snapshot, .. } => Some(snapshot.len()),
            _ => None,
        })
        .collect();
    assert_eq!(snapshots, vec![1, 1]);
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn resumes_from_the_committed_frontier() {
    let table = upsert_table("t");
    let mut upstream = seeded_mock(table.clone(), 2).await;
    let connector = MockConnector::new(upstream.clone());
    let pin = upstream.frontier();
    for id in 10..13 {
        let txn = [Mutation {
            table: table.clone(),
            kind: ChangeKind::Upsert(row(id, "y")),
        }];
        upstream.apply(&txn).await.unwrap();
    }
    let mut driver = driver(&connector, std::slice::from_ref(&table), pin);

    let middle = Offset(pin.0 + 15);
    driver.run(Until::Frontier(middle)).await.unwrap();
    let stopped = driver.frontier();
    assert!(stopped >= middle);

    driver.run(Until::UpstreamFrontier).await.unwrap();
    let froms: Vec<_> = driver
        .trace()
        .into_iter()
        .filter_map(|e| match e {
            Event::Open { from, snapshot } => Some((from, snapshot.is_empty())),
            _ => None,
        })
        .collect();
    assert_eq!(froms, vec![(pin, false), (stopped, true)]);
    assert_eq!(
        driver.contents(TableId(0)),
        upstream.contents_at(&table.reference, upstream.frontier())
    );
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn transient_faults_are_retried_to_the_same_result() {
    let table = upsert_table("t");
    let upstream = seeded_mock(table.clone(), 9).await;
    let pin = upstream.frontier();
    let connector = MockConnector::new(upstream.clone());
    let mut driver = Driver::new(
        &connector,
        Config::new(),
        Config::new(),
        DriverOptions {
            transient_faults: Some(FaultPlan::new(7, 2, 3)),
            ..Default::default()
        },
    );
    driver.add_table(reader_table(0, &table), pin).unwrap();
    let report = driver.run(Until::UpstreamFrontier).await.unwrap();
    assert_eq!(report.transient_errors.len(), 2);
    assert_eq!(report.sessions, 3);
    assert_eq!(
        driver.contents(TableId(0)),
        upstream.contents_at(&table.reference, pin)
    );
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn table_added_later_snapshots_while_others_resume() {
    let (a, b) = (upsert_table("a"), differential_table("b"));
    let mut upstream = MockUpstream::new();
    upstream.add_table(a.clone());
    upstream.add_table(b.clone());
    let write = |id: i64| {
        vec![
            Mutation {
                table: a.clone(),
                kind: ChangeKind::Upsert(row(id % 3, "a")),
            },
            Mutation {
                table: b.clone(),
                kind: ChangeKind::Insert(row(id, "b")),
            },
        ]
    };
    upstream.apply(&write(0)).await.unwrap();
    let connector = MockConnector::new(upstream.clone());
    let mut driver = driver(&connector, std::slice::from_ref(&a), upstream.frontier());
    for id in 1..4 {
        upstream.apply(&write(id)).await.unwrap();
    }
    driver.run(Until::UpstreamFrontier).await.unwrap();
    let resumed = driver.frontier();

    for id in 4..6 {
        upstream.apply(&write(id)).await.unwrap();
    }
    let pin_b = upstream.frontier();
    driver.add_table(reader_table(1, &b), pin_b).unwrap();
    assert_eq!(driver.frontier(), Offset(0), "b has not snapshotted");
    for id in 6..9 {
        upstream.apply(&write(id)).await.unwrap();
    }
    driver.run(Until::UpstreamFrontier).await.unwrap();

    let last_open = driver.trace().into_iter().rev().find_map(|e| match e {
        Event::Open { from, snapshot } => Some((from, snapshot)),
        _ => None,
    });
    let expected_snapshot = vec![SnapshotTable {
        table: TableId(1),
        frontier: pin_b,
    }];
    assert_eq!(last_open, Some((resumed, expected_snapshot)));
    assert_eq!(
        driver.contents_at(TableId(1), pin_b),
        Some(upstream.contents_at(&b.reference, pin_b))
    );
    let now = upstream.frontier();
    assert_eq!(
        driver.contents(TableId(0)),
        upstream.contents_at(&a.reference, now)
    );
    assert_eq!(
        driver.contents(TableId(1)),
        upstream.contents_at(&b.reference, now)
    );
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn closed_streams_end_the_run() {
    let tables = vec![upsert_table("t")];
    let connector = Scripted::new(
        tables.clone(),
        empty_snapshot(1),
        vec![
            Step::Changes(20, vec![(0, ChangeKind::Upsert(row(1, "a")))]),
            Step::Progress(30),
            Step::Close,
        ],
    );
    let mut driver = driver(&connector, &tables, Offset(10));
    let report = driver.run(Until::Frontier(Offset(100))).await.unwrap();
    assert!(report.closed);
    assert_eq!(driver.contents(TableId(0)), vec![row(1, "a")]);
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn a_closed_stream_completes_its_last_offset() {
    let tables = vec![upsert_table("t")];
    let connector = Scripted::new(
        tables.clone(),
        empty_snapshot(1),
        vec![
            Step::Changes(20, vec![(0, ChangeKind::Upsert(row(1, "a")))]),
            Step::Close,
        ],
    );
    let mut driver = driver(&connector, &tables, Offset(10));
    let report = driver.run(Until::Frontier(Offset(100))).await.unwrap();
    assert!(report.closed);
    assert_eq!(report.frontier, Offset(21));
    assert_eq!(driver.contents(TableId(0)), vec![row(1, "a")]);
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn internal_errors_stop_the_run() {
    let tables = vec![upsert_table("t")];
    let connector = Scripted::new(
        tables.clone(),
        empty_snapshot(1),
        vec![Step::Fail(ConnectorError::internal("unexpected record"))],
    );
    let mut driver = driver(&connector, &tables, Offset(10));
    match driver.run(Until::Frontier(Offset(30))).await {
        Err(RunError::Internal(error)) => assert_eq!(error.message(), "unexpected record"),
        other => panic!("expected an internal error, got {other:?}"),
    }
    assert!(driver.error(TableId(0)).is_none());
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn revalidation_runs_before_the_stream() {
    let tables = vec![upsert_table("a"), upsert_table("b")];
    let mut connector = Scripted::new(
        tables.clone(),
        vec![],
        vec![
            Step::Changes(20, vec![(0, ChangeKind::Upsert(row(1, "a")))]),
            Step::Progress(30),
        ],
    );
    connector.revalidate_fails = Some((
        0,
        ConnectorError::definite("table b was dropped").for_table(TableId(1)),
    ));
    let mut driver = driver(&connector, &tables, Offset(10));
    match driver.run(Until::Frontier(Offset(30))).await {
        Err(RunError::Definite(error)) => assert_eq!(error.message(), "table b was dropped"),
        other => panic!("expected a definite error, got {other:?}"),
    }
    assert!(driver.error(TableId(1)).is_some());
    assert!(driver.error(TableId(0)).is_none());
    assert!(
        !driver
            .trace()
            .iter()
            .any(|e| matches!(e, Event::Open { .. })),
        "the session began before revalidation"
    );
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn revalidation_repeats_while_the_reader_runs() {
    let tables = vec![upsert_table("a"), upsert_table("b")];
    let mut connector = Scripted::new(
        tables.clone(),
        empty_snapshot(2),
        vec![
            Step::Changes(20, vec![(1, ChangeKind::Upsert(row(1, "b")))]),
            Step::Progress(30),
        ],
    );
    connector.revalidate_fails = Some((
        3,
        ConnectorError::definite("table b was dropped").for_table(TableId(1)),
    ));
    let mut driver = driver(&connector, &tables, Offset(10));
    assert!(matches!(
        driver.run(Until::Frontier(Offset(100))).await,
        Err(RunError::Definite(_))
    ));
    assert_eq!(connector.revalidations.load(Ordering::SeqCst), 4);
    assert_eq!(driver.contents(TableId(1)), vec![row(1, "b")]);
    assert!(driver.error(TableId(1)).is_some());
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn readers_may_leave_out_excluded_columns() {
    let table = desc(
        "t",
        vec![int("id"), text("name"), text("blob")],
        ChangeShape::Upsert { key: vec![0] },
    );
    let narrow = vec![int("id"), text("name")];
    let connector = Scripted::new(
        vec![table.clone()],
        vec![
            Step::Start(0, 10),
            Step::Schema(0, narrow.clone()),
            Step::Rows(0, vec![row(5, "s")]),
            Step::Finish(0),
        ],
        vec![
            Step::Schema(0, narrow),
            Step::Changes(20, vec![(0, ChangeKind::Upsert(row(1, "a")))]),
            Step::Progress(30),
        ],
    );
    let mut driver = Driver::new(
        &connector,
        Config::new(),
        Config::new(),
        DriverOptions::default(),
    );
    let mut reader_table = reader_table(0, &table);
    reader_table.ingested = vec!["id".into(), "name".into()];
    driver.add_table(reader_table, Offset(10)).unwrap();
    driver.run(Until::Frontier(Offset(30))).await.unwrap();
    assert_eq!(driver.contents(TableId(0)), vec![row(1, "a"), row(5, "s")]);
}
