// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The conformance suite passes the correct mock connector and catches each fault the mock can
//! inject, with the check and rule that fault breaks.

use std::time::Duration;

use async_trait::async_trait;
use mz_source_sdk::catalog::{ChangeShape, Column, Details, Discovery, TableDesc, TableRef};
use mz_source_sdk::config::{Config, ConfigValue, Secret};
use mz_source_sdk::spec::OptionType;
use mz_source_sdk::testkit::conformance::{self, Check, Options, Outcome, Report};
use mz_source_sdk::testkit::mock::{Fault, MockConnector, MockUpstream};
use mz_source_sdk::testkit::{Mutation, Upstream, UpstreamError, resolve_config};
use mz_source_sdk::types::{DataType, Row, Timestamp, Value};
use mz_source_sdk::validate::Rule;
use mz_source_sdk::{
    ChangeKind, ConnectorContext, ConnectorError, ConnectorInfo, Offset, OpenRequest, OptionScope,
    OptionSpec, SnapshotMode, SourceConnector, SourceReader,
};

fn column(name: &str, ty: DataType, nullable: bool) -> Column {
    Column {
        name: name.into(),
        ty,
        nullable,
    }
}

fn table(name: &str, columns: Vec<Column>, shape: ChangeShape) -> TableDesc {
    TableDesc {
        reference: TableRef(vec!["public".into(), name.into()]),
        columns,
        shape,
        details: Details::default(),
    }
}

/// An upsert table whose key is not its first column, with most value types.
fn users() -> TableDesc {
    table(
        "users",
        vec![
            column("name", DataType::Text, true),
            column("id", DataType::Int64, false),
            column("score", DataType::Float64, true),
            column(
                "balance",
                DataType::Numeric {
                    precision: Some(38),
                    scale: Some(9),
                },
                true,
            ),
            column("tags", DataType::Array(Box::new(DataType::Text)), true),
            column("seen", DataType::TimestampTz, true),
            column("avatar", DataType::Bytes, true),
            column("doc", DataType::Jsonb, true),
        ],
        ChangeShape::Upsert { key: vec![1] },
    )
}

/// An upsert table with a composite key.
fn orders() -> TableDesc {
    table(
        "orders",
        vec![
            column("user_id", DataType::Int64, false),
            column("seq", DataType::Int32, false),
            column("paid", DataType::Bool, false),
            column("due", DataType::Date, true),
            column("uuid", DataType::Uuid, true),
        ],
        ChangeShape::Upsert { key: vec![0, 1] },
    )
}

/// A keyless differential table, whose rows may repeat.
fn events() -> TableDesc {
    table(
        "events",
        vec![
            column("kind", DataType::Int16, false),
            column("at", DataType::Time, true),
            column("span", DataType::Interval, true),
        ],
        ChangeShape::Differential { key: None },
    )
}

/// A differential table with a unique key.
fn ledger() -> TableDesc {
    table(
        "ledger",
        vec![
            column("account", DataType::Text, false),
            column("amount", DataType::Float32, true),
            column("ts", DataType::Timestamp, true),
        ],
        ChangeShape::Differential { key: Some(vec![0]) },
    )
}

fn upstream(mode: SnapshotMode, tables: Vec<TableDesc>) -> MockUpstream {
    let upstream = MockUpstream::new(mode);
    for table in tables {
        upstream.add_table(table);
    }
    upstream
}

/// A mock upstream that does not support the optional methods it names.
struct Without(MockUpstream, &'static [&'static str]);

impl Without {
    fn supports(&self, method: &str) -> Result<(), UpstreamError> {
        if self.1.contains(&method) {
            return Err(UpstreamError::Unsupported);
        }
        Ok(())
    }
}

#[async_trait(?Send)]
impl Upstream for Without {
    async fn apply(&mut self, txn: &[Mutation]) -> Result<(), String> {
        self.0.apply(txn).await
    }

    async fn read_table(&mut self, table: &TableDesc) -> Result<Vec<Row>, String> {
        self.0.read_table(table).await
    }

    async fn apply_tied(&mut self, txns: &[Vec<Mutation>]) -> Result<(), UpstreamError> {
        self.supports("apply_tied")?;
        self.0.apply_tied(txns).await
    }

    async fn add_column(&mut self, table: &TableRef, column: &Column) -> Result<(), UpstreamError> {
        self.supports("add_column")?;
        self.0.add_column(table, column).await
    }

    async fn drop_column(&mut self, table: &TableRef, column: &str) -> Result<(), UpstreamError> {
        self.supports("drop_column")?;
        self.0.drop_column(table, column).await
    }

    async fn drop_table(&mut self, table: &TableRef) -> Result<(), UpstreamError> {
        self.supports("drop_table")?;
        self.0.drop_table(table).await
    }

    async fn fail_reads(&mut self, reads: usize) -> Result<(), UpstreamError> {
        self.supports("fail_reads")?;
        self.0.fail_reads(reads).await
    }
}

const OPTIONAL: &[&str] = &[
    "apply_tied",
    "add_column",
    "drop_column",
    "drop_table",
    "fail_reads",
];

async fn check(upstream: MockUpstream, fault: Option<Fault>) -> Report {
    check_without(upstream, fault, &[]).await
}

async fn check_without(
    upstream: MockUpstream,
    fault: Option<Fault>,
    unsupported: &'static [&'static str],
) -> Report {
    let mut connector = MockConnector::new(upstream.clone());
    if let Some(fault) = fault {
        connector = connector.with_fault(fault);
    }
    conformance::run(
        &connector,
        &Config::new(),
        &Config::new(),
        &mut Without(upstream, unsupported),
        &Options::default(),
    )
    .await
}

/// Asserts that every check ran and passed.
fn assert_all_passed(report: &Report) {
    assert!(
        report
            .checks
            .iter()
            .all(|c| matches!(c.outcome, Outcome::Passed)),
        "{report}"
    );
}

fn all_tables(mode: SnapshotMode) -> MockUpstream {
    match mode {
        SnapshotMode::ExactAt => upstream(mode, vec![users(), orders(), events(), ledger()]),
        SnapshotMode::AtCurrent => upstream(mode, vec![events(), ledger()]),
    }
}

fn failed(report: &Report, check: Check) -> &conformance::Failure {
    report
        .failure(check)
        .unwrap_or_else(|| panic!("{} did not fail:\n{report}", check.name()))
}

fn passed(report: &Report, check: Check) -> bool {
    matches!(report.outcome(check), Some(Outcome::Passed))
}

fn note(report: &Report, check: Check) -> String {
    report
        .checks
        .iter()
        .find(|c| c.check == check)
        .and_then(|c| c.note.clone())
        .unwrap_or_default()
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn exact_at_mock_passes() {
    let report = check(all_tables(SnapshotMode::ExactAt), None).await;
    report.assert_passed_requiring(&Check::ALL);
    assert!(!note(&report, Check::Resume).starts_with("0 "), "{report}");
    assert!(
        !note(&report, Check::TransientErrors).starts_with("0 "),
        "{report}"
    );
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn at_current_mock_passes() {
    let report = check(all_tables(SnapshotMode::AtCurrent), None).await;
    assert_all_passed(&report);
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn ties_share_one_offset() {
    let report = check(all_tables(SnapshotMode::ExactAt), None).await;
    assert_eq!(
        note(&report, Check::Ties),
        "2 transactions at 1 offset",
        "{report}"
    );
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn unsupported_upstream_methods_skip_their_checks() {
    let report = check_without(all_tables(SnapshotMode::ExactAt), None, OPTIONAL).await;
    report.assert_passed();
    let skipped = vec![
        Check::UpstreamFaults,
        Check::Ties,
        Check::AddColumn,
        Check::DropColumn,
        Check::DropTable,
    ];
    assert_eq!(report.skipped(), skipped);
    report.assert_passed_requiring(&[Check::Resume]);
    report.assert_passed_except(&skipped);
    for check in skipped {
        let Some(Outcome::Skipped(reason)) = report.outcome(check) else {
            panic!("{} was not skipped:\n{report}", check.name());
        };
        assert!(reason.starts_with("upstream does not support"), "{report}");
    }
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
#[should_panic(expected = "required checks skipped: ties")]
async fn required_checks_must_not_be_skipped() {
    let report = check_without(all_tables(SnapshotMode::ExactAt), None, &["apply_tied"]).await;
    report.assert_passed_requiring(&[Check::Ties]);
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
#[should_panic(expected = "required checks skipped: ties")]
async fn checks_not_listed_as_unsupported_must_not_be_skipped() {
    let report = check_without(all_tables(SnapshotMode::ExactAt), None, &["apply_tied"]).await;
    report.assert_passed_except(&[Check::UpstreamFaults]);
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn suite_is_deterministic_for_a_seed() {
    let first = check(all_tables(SnapshotMode::ExactAt), None).await;
    let second = check(all_tables(SnapshotMode::ExactAt), None).await;
    assert_eq!(first.to_string(), second.to_string());
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn at_current_rejects_upsert_tables() {
    let report = check(upstream(SnapshotMode::AtCurrent, vec![users()]), None).await;
    assert_eq!(
        failed(&report, Check::Discovery).rule,
        Some(Rule::UpsertAtCurrent)
    );
    assert!(matches!(
        report.outcome(Check::Snapshot),
        Some(Outcome::Skipped(_))
    ));
}

/// Asserts that `check` failed because a writer rejected a call under `rule`, naming the table.
async fn assert_violation(fault: Fault, check_: Check, rule: Rule) {
    let report = check(
        upstream(SnapshotMode::ExactAt, vec![users(), events()]),
        Some(fault),
    )
    .await;
    let failure = failed(&report, check_);
    assert_eq!(failure.rule, Some(rule), "{fault:?}:\n{report}");
    assert!(
        failure.table.is_some(),
        "{fault:?} names no table:\n{report}"
    );
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn catches_offset_zero() {
    assert_violation(
        Fault::OffsetZero,
        Check::SnapshotAndStream,
        Rule::OffsetZero,
    )
    .await;
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn catches_regressing_offsets() {
    assert_violation(
        Fault::RegressOffset,
        Check::SnapshotAndStream,
        Rule::OffsetDecreased,
    )
    .await;
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn catches_wrong_arity() {
    assert_violation(Fault::WrongArity, Check::SnapshotAndStream, Rule::RowArity).await;
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn catches_wrong_snapshot_frontier() {
    assert_violation(
        Fault::WrongSnapshotFrontier,
        Check::Snapshot,
        Rule::SnapshotFrontier,
    )
    .await;
}

/// Duplicating or dropping an upsert can be harmless, so these faults run against a differential
/// table, where every change counts.
#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn catches_duplicate_changes() {
    let report = check(
        upstream(SnapshotMode::ExactAt, vec![events()]),
        Some(Fault::DuplicateChange),
    )
    .await;
    let failure = failed(&report, Check::SnapshotAndStream);
    assert_eq!(failure.table, Some(events().reference), "{report}");
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn catches_dropped_changes() {
    let report = check(
        upstream(SnapshotMode::ExactAt, vec![events()]),
        Some(Fault::DropChange),
    )
    .await;
    let failure = failed(&report, Check::SnapshotAndStream);
    assert_eq!(failure.table, Some(events().reference), "{report}");
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn catches_nondeterminism() {
    let report = check(
        all_tables(SnapshotMode::ExactAt),
        Some(Fault::Nondeterministic),
    )
    .await;
    // The first reader is unaffected, so its contents are right.
    assert!(passed(&report, Check::SnapshotAndStream), "{report}");
    let failure = failed(&report, Check::Determinism);
    assert!(
        failure.offset.is_some() && failure.table.is_some(),
        "{report}"
    );
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn catches_split_transactions() {
    let report = check(
        all_tables(SnapshotMode::ExactAt),
        Some(Fault::SplitTransaction),
    )
    .await;
    assert!(passed(&report, Check::SnapshotAndStream), "{report}");
    let failure = failed(&report, Check::Atomicity);
    assert!(
        failure.offset.is_some() && failure.table.is_some(),
        "{report}"
    );
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn catches_stalled_progress() {
    let report = check(
        all_tables(SnapshotMode::ExactAt),
        Some(Fault::StallProgress),
    )
    .await;
    let failure = failed(&report, Check::UpstreamFrontier);
    assert!(failure.message.contains("timed out"), "{report}");
    assert!(failure.offset.is_some(), "{report}");
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn catches_resume_gaps() {
    let report = check(all_tables(SnapshotMode::ExactAt), Some(Fault::ResumeGap)).await;
    assert!(passed(&report, Check::SnapshotAndStream), "{report}");
    assert!(passed(&report, Check::Determinism), "{report}");
    let failure = failed(&report, Check::Resume);
    assert!(failure.message.contains("restarted at"), "{report}");
    assert!(
        failure.offset.is_some() && failure.table.is_some(),
        "{report}"
    );
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn catches_tie_order() {
    let report = check(all_tables(SnapshotMode::ExactAt), Some(Fault::TieOrder)).await;
    assert!(passed(&report, Check::SnapshotAndStream), "{report}");
    let failure = failed(&report, Check::Ties);
    assert!(failure.table.is_some(), "{report}");
    assert!(matches!(
        report.outcome(Check::AddColumn),
        Some(Outcome::Skipped(_))
    ));
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn catches_undeclared_added_columns() {
    let report = check(
        all_tables(SnapshotMode::ExactAt),
        Some(Fault::UndeclaredSchema),
    )
    .await;
    assert!(passed(&report, Check::Ties), "{report}");
    assert_eq!(
        failed(&report, Check::AddColumn).rule,
        Some(Rule::RowArity),
        "{report}"
    );
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn catches_undeclared_dropped_columns() {
    let report = check_without(
        all_tables(SnapshotMode::ExactAt),
        Some(Fault::UndeclaredSchema),
        &["add_column"],
    )
    .await;
    assert_eq!(
        failed(&report, Check::DropColumn).rule,
        Some(Rule::RowArity),
        "{report}"
    );
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn catches_source_scoped_drops() {
    let report = check(
        all_tables(SnapshotMode::ExactAt),
        Some(Fault::SourceScopedDrop),
    )
    .await;
    assert!(passed(&report, Check::DropColumn), "{report}");
    let failure = failed(&report, Check::DropTable);
    assert!(failure.message.contains("whole source"), "{report}");
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn catches_transient_faults_reported_as_definite() {
    let report = check(
        all_tables(SnapshotMode::ExactAt),
        Some(Fault::TransientAsDefinite),
    )
    .await;
    let failure = failed(&report, Check::UpstreamFaults);
    assert!(failure.message.contains("definite"), "{report}");
    assert!(passed(&report, Check::DropTable), "{report}");
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn catches_a_stream_that_closes_a_live_upstream() {
    let report = check(
        all_tables(SnapshotMode::ExactAt),
        Some(Fault::CloseWhenCaughtUp),
    )
    .await;
    let failure = failed(&report, Check::SnapshotAndStream);
    assert!(failure.message.contains("UpstreamClosed"), "{report}");
}

/// A mock upstream that stores timestamps without their fractional seconds, so that its own reads
/// and the connector agree on the wrong value.
struct Truncating(MockUpstream);

#[async_trait(?Send)]
impl Upstream for Truncating {
    async fn apply(&mut self, txn: &[Mutation]) -> Result<(), String> {
        let truncate = |row: &Row| {
            Row(row
                .0
                .iter()
                .map(|value| match value {
                    Value::TimestampTz(ts) => Value::TimestampTz(Timestamp { nanos: 0, ..*ts }),
                    value => value.clone(),
                })
                .collect())
        };
        let txn: Vec<Mutation> = txn
            .iter()
            .map(|mutation| Mutation {
                table: mutation.table.clone(),
                kind: match &mutation.kind {
                    ChangeKind::Upsert(row) => ChangeKind::Upsert(truncate(row)),
                    ChangeKind::Insert(row) => ChangeKind::Insert(truncate(row)),
                    ChangeKind::Retract(row) => ChangeKind::Retract(truncate(row)),
                    ChangeKind::Delete(key) => ChangeKind::Delete(key.clone()),
                },
            })
            .collect();
        self.0.apply(&txn).await
    }

    async fn read_table(&mut self, table: &TableDesc) -> Result<Vec<Row>, String> {
        self.0.read_table(table).await
    }
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn catches_values_the_upstream_reads_back_wrongly() {
    let upstream = upstream(SnapshotMode::ExactAt, vec![users()]);
    let connector = MockConnector::new(upstream.clone());
    let report = conformance::run(
        &connector,
        &Config::new(),
        &Config::new(),
        &mut Truncating(upstream),
        &Options::default(),
    )
    .await;
    let failure = failed(&report, Check::Workload);
    assert!(failure.message.contains("in column seen"), "{report}");
    assert_eq!(failure.table, Some(users().reference), "{report}");
}

/// The mock connector with a required secret connection option and a source option with a
/// default, both of which `open` reads.
#[derive(Debug)]
struct WithOptions {
    mock: MockConnector,
    info: ConnectorInfo,
}

impl WithOptions {
    fn new(upstream: MockUpstream) -> Self {
        let mock = MockConnector::new(upstream);
        let mut info = mock.info().clone();
        info.connection_options =
            vec![OptionSpec::new("PASSWORD", OptionType::Secret, "A password.").required()];
        info.source_options = vec![
            OptionSpec::new("POLL INTERVAL", OptionType::Duration, "How often to poll.")
                .default(ConfigValue::Duration(Duration::from_millis(10))),
        ];
        WithOptions { mock, info }
    }
}

#[async_trait]
impl SourceConnector for WithOptions {
    fn info(&self) -> &ConnectorInfo {
        &self.info
    }

    fn validate_config(&self, scope: OptionScope, config: &Config) -> Result<(), ConnectorError> {
        if scope == OptionScope::Connection {
            let password: &Secret = config.get("PASSWORD")?;
            assert!(password.expose().is_empty(), "planning reads no secrets");
        }
        Ok(())
    }

    async fn check_connection(
        &self,
        cx: &dyn ConnectorContext,
        connection: &Config,
    ) -> Result<(), ConnectorError> {
        self.mock.check_connection(cx, connection).await
    }

    async fn discover(
        &self,
        cx: &dyn ConnectorContext,
        connection: &Config,
        source: &Config,
    ) -> Result<Discovery, ConnectorError> {
        self.mock.discover(cx, connection, source).await
    }

    async fn upstream_frontier(
        &self,
        cx: &dyn ConnectorContext,
        connection: &Config,
        source: &Config,
    ) -> Result<Offset, ConnectorError> {
        self.mock.upstream_frontier(cx, connection, source).await
    }

    async fn open(&self, request: OpenRequest) -> Result<Box<dyn SourceReader>, ConnectorError> {
        let _: &Secret = request.connection.get("PASSWORD")?;
        let _: Duration = request.source.get("POLL INTERVAL")?;
        self.mock.open(request).await
    }
}

fn password() -> Config {
    let mut config = Config::new();
    config.insert(
        "PASSWORD",
        ConfigValue::Secret(Secret::new(b"hunter2".to_vec())),
    );
    config
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn options_are_resolved_as_planning_resolves_them() {
    let upstream = all_tables(SnapshotMode::ExactAt);
    let connector = WithOptions::new(upstream.clone());
    let report = conformance::run_all(
        &connector,
        &password(),
        &Config::new(),
        &mut Without(upstream, &[]),
    )
    .await;
    assert_all_passed(&report);

    let resolve = |scope, config: &Config| resolve_config(&connector, scope, config);
    let source = resolve(OptionScope::Source, &Config::new()).expect("defaults apply");
    assert_eq!(
        source.get::<Duration>("POLL INTERVAL").expect("set"),
        Duration::from_millis(10)
    );
    let error = resolve(OptionScope::Connection, &Config::new()).unwrap_err();
    assert!(error.contains("require option PASSWORD"), "{error}");
    let mut unknown = password();
    unknown.insert("HOST", ConfigValue::Text("localhost".into()));
    let error = resolve(OptionScope::Connection, &unknown).unwrap_err();
    assert!(error.contains("do not support option HOST"), "{error}");
    let mut mistyped = Config::new();
    mistyped.insert("PASSWORD", ConfigValue::Text("hunter2".into()));
    let error = resolve(OptionScope::Connection, &mistyped).unwrap_err();
    assert!(error.contains("option PASSWORD is a text"), "{error}");

    let report = conformance::run_all(
        &connector,
        &Config::new(),
        &Config::new(),
        &mut Without(all_tables(SnapshotMode::ExactAt), &[]),
    )
    .await;
    let failure = failed(&report, Check::Discovery);
    assert!(
        failure.message.contains("require option PASSWORD"),
        "{report}"
    );
}
