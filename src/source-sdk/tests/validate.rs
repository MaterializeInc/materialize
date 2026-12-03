// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Each contract rule fires on the call that breaks it, and checkers stay failed afterwards.

use mz_source_sdk::catalog::{
    ChangeShape, Column, Details, Discovery, ExcludedColumn, TableDesc, TableRef, UnavailableTable,
};
use mz_source_sdk::config::Config;
use mz_source_sdk::types::{DataType, Key, Row, Time, Value};
use mz_source_sdk::validate::{self, ChangeChecker, Projection, Rule, SnapshotChecker, Violation};
use mz_source_sdk::{
    Change, ChangeKind, ConnectorError, ErrorKind, ErrorScope, Offset, ReaderTable, SnapshotMode,
    SnapshotTable, TableId,
};

fn column(name: &str, ty: DataType, nullable: bool) -> Column {
    Column {
        name: name.into(),
        ty,
        nullable,
    }
}

/// Upsert table 0 keyed on `id`, and keyless differential table 1.
fn tables() -> Vec<ReaderTable> {
    let columns = vec![
        column("id", DataType::Int64, false),
        column("name", DataType::Text, true),
    ];
    vec![
        ReaderTable {
            id: TableId(0),
            reference: TableRef(vec!["users".into()]),
            ingested: vec!["id".into(), "name".into()],
            columns: columns.clone(),
            shape: ChangeShape::Upsert { key: vec![0] },
            details: Details::default(),
            options: Config::new(),
        },
        ReaderTable {
            id: TableId(1),
            reference: TableRef(vec!["events".into()]),
            ingested: vec!["id".into(), "name".into()],
            columns,
            shape: ChangeShape::Differential { key: None },
            details: Details::default(),
            options: Config::new(),
        },
    ]
}

fn row(id: i64, name: &str) -> Row {
    Row(vec![Value::Int64(id), Value::Text(name.into())])
}

fn upsert(id: i64) -> Change {
    Change {
        table: TableId(0),
        kind: ChangeKind::Upsert(row(id, "x")),
    }
}

fn insert(id: i64) -> Change {
    Change {
        table: TableId(1),
        kind: ChangeKind::Insert(row(id, "x")),
    }
}

fn rule(result: Result<(), Violation>) -> Rule {
    result.expect_err("expected a violation").rule
}

fn snapshot(mode: SnapshotMode) -> SnapshotChecker {
    let requested = [
        SnapshotTable {
            table: TableId(0),
            frontier: Offset(10),
        },
        SnapshotTable {
            table: TableId(1),
            frontier: Offset(10),
        },
    ];
    SnapshotChecker::new(mode, &tables(), &requested)
}

fn discovery(tables: Vec<TableDesc>) -> Discovery {
    Discovery {
        tables,
        ..Default::default()
    }
}

fn desc(reference: Vec<&str>, columns: Vec<Column>, shape: ChangeShape) -> TableDesc {
    TableDesc {
        reference: TableRef(reference.into_iter().map(String::from).collect()),
        columns,
        shape,
        details: Details::default(),
    }
}

#[test] // allow(test-attribute)
fn discovery_rules() {
    let id = || column("id", DataType::Int64, false);
    let upsert = || ChangeShape::Upsert { key: vec![0] };
    let ok = desc(vec!["s", "t"], vec![id()], upsert());
    assert_eq!(
        validate::discovery(SnapshotMode::ExactAt, &discovery(vec![ok.clone()])),
        Ok(())
    );

    let cases = [
        (desc(vec![], vec![id()], upsert()), Rule::InvalidTableRef),
        (
            desc(vec!["a", "b", "c", "d"], vec![id()], upsert()),
            Rule::InvalidTableRef,
        ),
        (
            desc(vec!["t"], vec![id(), id()], upsert()),
            Rule::DuplicateColumn,
        ),
        (
            desc(
                vec!["t"],
                vec![column(
                    "a",
                    DataType::Array(Box::new(DataType::Array(Box::new(DataType::Int64)))),
                    true,
                )],
                ChangeShape::Differential { key: None },
            ),
            Rule::InvalidType,
        ),
        (
            desc(vec!["t"], vec![id()], ChangeShape::Upsert { key: vec![1] }),
            Rule::InvalidKey,
        ),
        (
            desc(
                vec!["t"],
                vec![id()],
                ChangeShape::Differential {
                    key: Some(vec![0, 0]),
                },
            ),
            Rule::InvalidKey,
        ),
    ];
    for (table, expected) in cases {
        let result = validate::discovery(SnapshotMode::ExactAt, &discovery(vec![table]));
        assert_eq!(rule(result), expected);
    }

    let twice = discovery(vec![ok.clone(), ok.clone()]);
    assert_eq!(
        rule(validate::discovery(SnapshotMode::ExactAt, &twice)),
        Rule::DuplicateTable
    );
    assert_eq!(
        rule(validate::discovery(
            SnapshotMode::AtCurrent,
            &discovery(vec![ok])
        )),
        Rule::UpsertAtCurrent
    );

    let mut duplicate_ids = tables();
    duplicate_ids[1].id = TableId(0);
    assert_eq!(
        rule(validate::reader_tables(
            SnapshotMode::ExactAt,
            &duplicate_ids
        )),
        Rule::DuplicateTable
    );
}

#[test] // allow(test-attribute)
fn discovery_explains_absences() {
    let ok = desc(
        vec!["s", "t"],
        vec![column("id", DataType::Int64, false)],
        ChangeShape::Differential { key: None },
    );
    let excluded = |table: Vec<&str>, column: &str| ExcludedColumn {
        table: TableRef(table.into_iter().map(String::from).collect()),
        column: column.into(),
        reason: "generated".into(),
    };
    let unavailable = |reference: Vec<&str>| UnavailableTable {
        reference: TableRef(reference.into_iter().map(String::from).collect()),
        reason: "not in the change feed".into(),
        hint: None,
    };
    let check = |excluded_columns, unavailable| {
        validate::discovery(
            SnapshotMode::ExactAt,
            &Discovery {
                tables: vec![ok.clone()],
                excluded_columns,
                unavailable,
            },
        )
        .map_err(|violation| violation.rule)
    };
    assert_eq!(
        check(
            vec![excluded(vec!["s", "t"], "g")],
            vec![unavailable(vec!["s", "u"])]
        ),
        Ok(())
    );
    let cases = [
        (
            vec![excluded(vec!["s", "u"], "g")],
            vec![],
            Rule::UnknownTable,
        ),
        (
            vec![excluded(vec!["s", "t"], "id")],
            vec![],
            Rule::DuplicateColumn,
        ),
        (
            vec![excluded(vec!["s", "t"], "")],
            vec![],
            Rule::InvalidName,
        ),
        (
            vec![],
            vec![unavailable(vec!["s", "t"])],
            Rule::DuplicateTable,
        ),
        (
            vec![],
            vec![unavailable(vec!["s", "u"]), unavailable(vec!["s", "u"])],
            Rule::DuplicateTable,
        ),
        (vec![], vec![unavailable(vec![])], Rule::InvalidTableRef),
    ];
    for (excluded_columns, unavailable, expected) in cases {
        assert_eq!(check(excluded_columns, unavailable), Err(expected));
    }
}

#[test] // allow(test-attribute)
fn ingested_columns_are_an_ordered_subset_with_the_key() {
    let check = |ingested: &[&str]| {
        let mut tables = tables();
        tables[0].ingested = ingested.iter().map(|c| c.to_string()).collect();
        validate::reader_tables(SnapshotMode::ExactAt, &tables).map_err(|v| v.rule)
    };
    assert_eq!(check(&["id", "name"]), Ok(()));
    assert_eq!(check(&["id"]), Ok(()));
    for bad in [
        &["name", "id"][..],
        &["id", "id"],
        &["id", "other"],
        &["name"],
    ] {
        assert_eq!(check(bad), Err(Rule::InvalidIngested), "{bad:?}");
    }
}

#[test] // allow(test-attribute)
fn snapshot_protocol() {
    let mut checker = snapshot(SnapshotMode::ExactAt);
    checker.start(TableId(0), Offset(10)).unwrap();
    checker
        .rows(TableId(0), &[row(1, "a"), row(2, "b")])
        .unwrap();
    checker.start(TableId(1), Offset(10)).unwrap();
    checker
        .rows(TableId(1), &[row(1, "a"), row(1, "a")])
        .unwrap();
    checker.finish(TableId(0)).unwrap();
    checker.finish(TableId(1)).unwrap();
    checker.returned().unwrap();

    let order: [fn(&mut SnapshotChecker) -> Result<(), Violation>; 4] = [
        |c| c.rows(TableId(0), &[]),
        |c| c.finish(TableId(0)),
        |c| {
            c.start(TableId(0), Offset(10))?;
            c.start(TableId(0), Offset(10))
        },
        |c| {
            c.start(TableId(0), Offset(10))?;
            c.finish(TableId(0))?;
            c.rows(TableId(0), &[])
        },
    ];
    for case in order {
        assert_eq!(
            rule(case(&mut snapshot(SnapshotMode::ExactAt))),
            Rule::SnapshotOrder
        );
    }

    let mut unfinished = snapshot(SnapshotMode::ExactAt);
    unfinished.start(TableId(0), Offset(10)).unwrap();
    unfinished.finish(TableId(0)).unwrap();
    assert_eq!(rule(unfinished.returned()), Rule::SnapshotUnfinished);

    let unrequested = SnapshotChecker::new(
        SnapshotMode::ExactAt,
        &tables(),
        &[SnapshotTable {
            table: TableId(1),
            frontier: Offset(10),
        }],
    );
    let mut unrequested = unrequested;
    assert_eq!(
        rule(unrequested.start(TableId(0), Offset(10))),
        Rule::UnknownTable
    );
}

#[test] // allow(test-attribute)
fn snapshot_frontiers() {
    let mut exact = snapshot(SnapshotMode::ExactAt);
    assert_eq!(
        rule(exact.start(TableId(0), Offset(11))),
        Rule::SnapshotFrontier
    );

    let mut current = snapshot(SnapshotMode::AtCurrent);
    current.start(TableId(0), Offset(15)).unwrap();
    assert_eq!(current.started_at(TableId(0)), Some(Offset(15)));
    assert_eq!(
        rule(current.start(TableId(1), Offset(9))),
        Rule::SnapshotFrontier
    );
}

#[test] // allow(test-attribute)
fn snapshot_upsert_keys_are_distinct() {
    let mut checker = snapshot(SnapshotMode::ExactAt);
    checker.start(TableId(0), Offset(10)).unwrap();
    checker.rows(TableId(0), &[row(1, "a")]).unwrap();
    let violation = checker.rows(TableId(0), &[row(1, "b")]).unwrap_err();
    assert_eq!(violation.rule, Rule::DuplicateKey);
    assert_eq!(violation.table, Some(TableId(0)));

    let mut unchecked = snapshot(SnapshotMode::ExactAt).skip_key_check();
    unchecked.start(TableId(0), Offset(10)).unwrap();
    unchecked
        .rows(TableId(0), &[row(1, "a"), row(1, "b")])
        .unwrap();
}

#[test] // allow(test-attribute)
fn values_match_the_declared_schema() {
    let cases = [
        (Row(vec![Value::Int64(1)]), Rule::RowArity),
        (
            Row(vec![Value::Text("1".into()), Value::Null]),
            Rule::ValueType,
        ),
        (Row(vec![Value::Null, Value::Null]), Rule::NullValue),
    ];
    for (bad, expected) in cases {
        let mut checker = ChangeChecker::new(&tables(), Offset(10));
        let change = Change {
            table: TableId(1),
            kind: ChangeKind::Insert(bad),
        };
        let violation = checker.changes(Offset(12), &[change]).unwrap_err();
        assert_eq!(violation.rule, expected);
        assert_eq!(violation.offset, Some(Offset(12)));
        assert_eq!(violation.table, Some(TableId(1)));
    }

    let mut checker = ChangeChecker::new(&tables(), Offset(10));
    checker
        .schema(
            TableId(1),
            &[
                column("id", DataType::Int64, false),
                column("at", DataType::Time, false),
            ],
        )
        .unwrap();
    let late = Row(vec![
        Value::Int64(1),
        Value::Time(Time {
            nanos: 86_400_000_000_000,
        }),
    ]);
    let change = Change {
        table: TableId(1),
        kind: ChangeKind::Insert(late),
    };
    assert_eq!(
        rule(checker.changes(Offset(12), &[change])),
        Rule::ValueRange
    );

    let mut checker = ChangeChecker::new(&tables(), Offset(10));
    let duplicate = [
        column("id", DataType::Int64, false),
        column("id", DataType::Int64, false),
    ];
    assert_eq!(
        rule(checker.schema(TableId(0), &duplicate)),
        Rule::DuplicateColumn
    );
}

#[test] // allow(test-attribute)
fn schema_declarations_change_the_expected_shape() {
    let mut checker = ChangeChecker::new(&tables(), Offset(10));
    let wider = [
        column("name", DataType::Text, true),
        column("id", DataType::Int64, false),
        column("extra", DataType::Bool, false),
    ];
    checker.schema(TableId(0), &wider).unwrap();
    let row = Row(vec![Value::Null, Value::Int64(1), Value::Bool(true)]);
    let changes = [
        Change {
            table: TableId(0),
            kind: ChangeKind::Upsert(row),
        },
        Change {
            table: TableId(0),
            kind: ChangeKind::Delete(Key(vec![Value::Int64(1)])),
        },
    ];
    checker.changes(Offset(12), &changes).unwrap();
    assert_eq!(
        rule(checker.changes(Offset(13), &[upsert(1)])),
        Rule::RowArity
    );
}

#[test] // allow(test-attribute)
fn change_kinds_and_keys_match_the_table() {
    let cases = [
        (
            Change {
                table: TableId(0),
                kind: ChangeKind::Insert(row(1, "a")),
            },
            Rule::ChangeKind,
        ),
        (
            Change {
                table: TableId(1),
                kind: ChangeKind::Delete(Key(vec![Value::Int64(1)])),
            },
            Rule::ChangeKind,
        ),
        (
            Change {
                table: TableId(0),
                kind: ChangeKind::Delete(Key(vec![])),
            },
            Rule::KeyArity,
        ),
        (
            Change {
                table: TableId(0),
                kind: ChangeKind::Delete(Key(vec![Value::Text("1".into())])),
            },
            Rule::ValueType,
        ),
        (
            Change {
                table: TableId(7),
                kind: ChangeKind::Insert(row(1, "a")),
            },
            Rule::UnknownTable,
        ),
    ];
    for (change, expected) in cases {
        let mut checker = ChangeChecker::new(&tables(), Offset(10));
        assert_eq!(rule(checker.changes(Offset(12), &[change])), expected);
    }
}

#[test] // allow(test-attribute)
fn offsets_and_progress() {
    let mut checker = ChangeChecker::new(&tables(), Offset(10));
    assert_eq!(checker.frontier(), Offset(10));
    checker.changes(Offset(10), &[upsert(1)]).unwrap();
    checker.changes(Offset(12), &[insert(1)]).unwrap();
    checker.changes(Offset(12), &[upsert(2)]).unwrap();
    assert_eq!(checker.frontier(), Offset(12));
    checker.progress(Offset(11)).unwrap();
    assert_eq!(checker.frontier(), Offset(12));
    checker.progress(Offset(20)).unwrap();
    assert_eq!(checker.frontier(), Offset(20));
    checker.changes(Offset(20), &[]).unwrap();

    let cases: [(fn(&mut ChangeChecker) -> Result<(), Violation>, Rule); 6] = [
        (|c| c.changes(Offset(0), &[upsert(1)]), Rule::OffsetZero),
        (
            |c| c.changes(Offset(9), &[upsert(1)]),
            Rule::OffsetBelowProgress,
        ),
        (
            |c| {
                c.progress(Offset(15))?;
                c.changes(Offset(14), &[upsert(1)])
            },
            Rule::OffsetBelowProgress,
        ),
        (
            |c| {
                c.changes(Offset(12), &[upsert(1)])?;
                c.changes(Offset(11), &[upsert(1)])
            },
            Rule::OffsetDecreased,
        ),
        (|c| c.progress(Offset(9)), Rule::ProgressDecreased),
        (
            |c| {
                c.progress(Offset(15))?;
                c.progress(Offset(14))
            },
            Rule::ProgressDecreased,
        ),
    ];
    for (case, expected) in cases {
        let mut checker = ChangeChecker::new(&tables(), Offset(10));
        assert_eq!(rule(case(&mut checker)), expected);
    }
}

#[test] // allow(test-attribute)
fn checkers_stay_failed() {
    let mut checker = ChangeChecker::new(&tables(), Offset(10));
    let first = checker.changes(Offset(0), &[upsert(1)]).unwrap_err();
    assert_eq!(
        checker.changes(Offset(12), &[upsert(1)]),
        Err(first.clone())
    );
    assert_eq!(checker.progress(Offset(20)), Err(first));

    let mut checker = snapshot(SnapshotMode::ExactAt);
    let first = checker.finish(TableId(0)).unwrap_err();
    assert_eq!(checker.start(TableId(0), Offset(10)), Err(first));
}

#[test] // allow(test-attribute)
fn violations_become_contract_violation_errors() {
    let mut checker = ChangeChecker::new(&tables(), Offset(10));
    let violation = checker.changes(Offset(0), &[upsert(1)]).unwrap_err();
    assert!(violation.message.contains("table users"), "{violation}");
    assert!(violation.message.contains("offset 0"), "{violation}");
    let error = ConnectorError::from(violation);
    assert_eq!(error.kind(), ErrorKind::ContractViolation);
    assert!(error.message().contains("OffsetZero"), "{error}");
}

#[test] // allow(test-attribute)
fn projection_follows_the_schema_policy() {
    let ingested = [
        column("id", DataType::Int64, false),
        column("name", DataType::Text, true),
    ];
    let declared = [
        column("extra", DataType::Bool, true),
        column("name", DataType::Text, false),
        column("id", DataType::Int64, false),
    ];
    let projection = Projection::new(TableId(3), &ingested, &declared).unwrap();
    let declared_row = Row(vec![
        Value::Bool(true),
        Value::Text("a".into()),
        Value::Int64(1),
    ]);
    assert_eq!(projection.apply(&declared_row), row(1, "a"));
    assert_eq!(projection.value(&declared_row, 0), &Value::Int64(1));
    assert_eq!(projection.value(&declared_row, 1), &Value::Text("a".into()));

    let dropped = Projection::new(TableId(3), &ingested, &declared[1..2]).unwrap_err();
    assert_eq!(dropped.kind(), ErrorKind::Definite);
    assert_eq!(dropped.scope(), ErrorScope::Table(TableId(3)));

    let retyped = [
        column("id", DataType::Int32, false),
        column("name", DataType::Text, true),
    ];
    let retyped = Projection::new(TableId(3), &ingested, &retyped).unwrap_err();
    assert_eq!(retyped.kind(), ErrorKind::Definite);
    assert!(retyped.message().contains("changed type"), "{retyped}");
}
