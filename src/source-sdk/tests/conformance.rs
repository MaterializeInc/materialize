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

use mz_source_sdk::SnapshotMode;
use mz_source_sdk::catalog::{ChangeShape, Column, Details, TableDesc, TableRef};
use mz_source_sdk::config::Config;
use mz_source_sdk::testkit::conformance::{self, Check, Options, Outcome, Report};
use mz_source_sdk::testkit::mock::{Fault, MockConnector, MockUpstream};
use mz_source_sdk::types::DataType;
use mz_source_sdk::validate::Rule;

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

async fn check(upstream: MockUpstream, fault: Option<Fault>) -> Report {
    let mut connector = MockConnector::new(upstream.clone());
    if let Some(fault) = fault {
        connector = connector.with_fault(fault);
    }
    let mut upstream = upstream;
    conformance::run(
        &connector,
        &Config::new(),
        &Config::new(),
        &mut upstream,
        &Options::default(),
    )
    .await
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
    report.assert_passed();
    assert!(!note(&report, Check::Resume).starts_with("0 "), "{report}");
    assert!(
        !note(&report, Check::TransientErrors).starts_with("0 "),
        "{report}"
    );
}

#[tokio::test(start_paused = true)] // allow(test-attribute)
async fn at_current_mock_passes() {
    let report = check(all_tables(SnapshotMode::AtCurrent), None).await;
    report.assert_passed();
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
