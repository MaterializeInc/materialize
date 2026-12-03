// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Runs the reader task against the SDK's mock connector, without timely.

use mz_ore::now::SYSTEM_TIME;
use mz_repr::Datum;
use mz_source_sdk::SnapshotMode;
use mz_source_sdk::catalog::{ChangeShape, Details, TableDesc, TableRef};
use mz_source_sdk::testkit::Mutation;
use mz_source_sdk::testkit::mock::{Fault, MockConnector, MockUpstream};
use mz_source_sdk::types::{DataType, Key, Value};

use super::*;

fn upsert_table() -> TableDesc {
    TableDesc {
        reference: TableRef(vec!["u".into()]),
        columns: vec![
            Column {
                name: "id".into(),
                ty: DataType::Int64,
                nullable: false,
            },
            Column {
                name: "v".into(),
                ty: DataType::Text,
                nullable: true,
            },
        ],
        shape: ChangeShape::Upsert { key: vec![0] },
        details: Details::default(),
    }
}

fn differential_table() -> TableDesc {
    TableDesc {
        reference: TableRef(vec!["d".into()]),
        columns: vec![Column {
            name: "x".into(),
            ty: DataType::Int64,
            nullable: false,
        }],
        shape: ChangeShape::Differential { key: None },
        details: Details::default(),
    }
}

fn upsert(id: i64, v: &str) -> Mutation {
    Mutation {
        table: upsert_table(),
        kind: ChangeKind::Upsert(SdkRow(vec![Value::Int64(id), Value::Text(v.into())])),
    }
}

fn delete(id: i64) -> Mutation {
    Mutation {
        table: upsert_table(),
        kind: ChangeKind::Delete(Key(vec![Value::Int64(id)])),
    }
}

fn insert(x: i64) -> Mutation {
    Mutation {
        table: differential_table(),
        kind: ChangeKind::Insert(SdkRow(vec![Value::Int64(x)])),
    }
}

fn plan(output: usize, table: TableDesc, threshold: Offset, snapshot: bool) -> TablePlan {
    TablePlan {
        output,
        details: SdkSourceExportDetails {
            table,
            snapshot_frontier: threshold,
            text_columns: vec![],
            exclude_columns: vec![],
            options: Default::default(),
        },
        options: Config::new(),
        threshold,
        snapshot: snapshot.then_some(threshold),
    }
}

/// A running reader task and the ends of its channels.
struct Harness {
    events: mpsc::UnboundedReceiver<Envelope>,
    probes: watch::Receiver<Option<Probe<MzOffset>>>,
    _committed: watch::Sender<Option<MzOffset>>,
    _read_only: watch::Sender<bool>,
    _task: mz_ore::task::AbortOnDropHandle<()>,
}

impl Harness {
    fn start(upstream: &MockUpstream, fault: Option<Fault>, tables: Vec<TablePlan>) -> Self {
        let mut connector = MockConnector::new(upstream.clone());
        if let Some(fault) = fault {
            connector = connector.with_fault(fault);
        }
        let connector: &'static dyn SourceConnector = Box::leak(Box::new(connector));
        let (events, rx) = Events::channel();
        let (probes_tx, probes) = watch::channel(None);
        let (committed_tx, committed) = watch::channel(None);
        let (read_only_tx, read_only) = watch::channel(false);
        let args = ReaderArgs {
            connector,
            connection: Config::new(),
            source: Config::new(),
            tables,
            timestamp_interval: Duration::from_millis(10),
            now: SYSTEM_TIME.clone(),
            probes: probes_tx,
            committed,
            read_only,
            events,
        };
        let task = mz_ore::task::spawn(|| "sdk_reader_test", run(args)).abort_on_drop();
        Harness {
            events: rx,
            probes,
            _committed: committed_tx,
            _read_only: read_only_tx,
            _task: task,
        }
    }

    async fn next(&mut self) -> Event {
        let envelope = tokio::time::timeout(Duration::from_secs(30), self.events.recv())
            .await
            .expect("an event within the timeout")
            .expect("the task sends a final event");
        envelope.0
    }

    /// Collects events until `done` holds for one, which is included.
    async fn until(&mut self, mut done: impl FnMut(&Event) -> bool) -> Vec<Event> {
        let mut events = vec![];
        loop {
            let event = self.next().await;
            let stop = done(&event);
            if let Event::Failed(error) = &event
                && !stop
            {
                panic!("reader failed: {error:?}");
            }
            events.push(event);
            if stop {
                return events;
            }
        }
    }
}

/// The data updates in `events` as `(output, message, time, diff)`.
fn updates(events: &[Event]) -> Vec<(usize, String, u64, i64)> {
    let mut updates = vec![];
    for event in events {
        if let Event::Data {
            output,
            updates: data,
        } = event
        {
            for (message, time, diff) in data {
                let message = message.as_ref().expect("no row errors");
                let shown = if message.key.iter().next().is_none() {
                    format!("{:?}", message.value.unpack())
                } else {
                    format!("{:?} => {:?}", message.key.unpack(), message.value.unpack())
                };
                updates.push((*output, shown, time.offset, diff.into_inner()));
            }
        }
    }
    updates.sort();
    updates
}

fn upsert_shown(id: i64, v: &str) -> String {
    let full = Row::pack_slice(&[Datum::Int64(id), Datum::String(v)]);
    let mut value = Row::default();
    value.packer().push_list(full.iter());
    format!("{:?} => {:?}", vec![Datum::Int64(id)], value.unpack())
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // too slow
async fn snapshot_then_stream() {
    let upstream = MockUpstream::new(SnapshotMode::ExactAt);
    upstream.add_table(upsert_table());
    upstream.add_table(differential_table());
    upstream.commit(&[upsert(1, "a"), insert(5)]).unwrap();
    let snapshot_at = upstream.frontier();
    let tables = vec![
        plan(0, upsert_table(), snapshot_at, true),
        plan(1, differential_table(), snapshot_at, true),
    ];
    let mut harness = Harness::start(&upstream, None, tables);
    let at = upstream
        .commit(&[upsert(1, "b"), upsert(1, "c"), upsert(2, "x"), insert(6)])
        .unwrap();

    let events = harness
        .until(|e| matches!(e, Event::Frontier(f) if f.offset > at.0))
        .await;
    assert!(events.iter().any(|e| matches!(e, Event::Running)));
    for output in [0, 1] {
        assert!(
            events
                .iter()
                .any(|e| matches!(e, Event::SnapshotDone { output: o } if *o == output)),
            "output {output} finished its snapshot"
        );
    }
    let mut expected = vec![
        (0, upsert_shown(1, "a"), 0, 1),
        (1, format!("{:?}", vec![Datum::Int64(5)]), 0, 1),
        // The last change to a key within an offset wins.
        (0, upsert_shown(1, "c"), at.0, 1),
        (0, upsert_shown(2, "x"), at.0, 1),
        (1, format!("{:?}", vec![Datum::Int64(6)]), at.0, 1),
    ];
    expected.sort();
    assert_eq!(updates(&events), expected);
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // too slow
async fn resume_skips_durable_changes() {
    let upstream = MockUpstream::new(SnapshotMode::ExactAt);
    upstream.add_table(upsert_table());
    let first = upstream.commit(&[upsert(1, "a")]).unwrap();
    let second = upstream.commit(&[delete(1), upsert(2, "b")]).unwrap();
    // The first transaction is durable.
    let resume = Offset(first.0 + 1);
    let tables = vec![plan(0, upsert_table(), resume, false)];
    let mut harness = Harness::start(&upstream, None, tables);

    let events = harness
        .until(|e| matches!(e, Event::Frontier(f) if f.offset > second.0))
        .await;
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, Event::SnapshotDone { .. })),
        "a resumed table does not snapshot"
    );
    let deleted = format!("{:?} => {:?}", vec![Datum::Int64(1)], vec![Datum::Null]);
    let mut expected = vec![
        (0, deleted, second.0, 1),
        (0, upsert_shown(2, "b"), second.0, 1),
    ];
    expected.sort();
    assert_eq!(updates(&events), expected);
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // too slow
async fn contract_violations_stall() {
    for fault in [
        Fault::OffsetZero,
        Fault::WrongArity,
        Fault::RegressOffset,
        Fault::WrongSnapshotFrontier,
    ] {
        let upstream = MockUpstream::new(SnapshotMode::ExactAt);
        upstream.add_table(upsert_table());
        upstream.commit(&[upsert(1, "a")]).unwrap();
        let snapshot_at = upstream.frontier();
        upstream.commit(&[upsert(2, "b")]).unwrap();
        upstream.commit(&[upsert(3, "c")]).unwrap();
        let tables = vec![plan(0, upsert_table(), snapshot_at, true)];
        let mut harness = Harness::start(&upstream, Some(fault), tables);

        let events = harness.until(|e| matches!(e, Event::Failed(_))).await;
        let Some(Event::Failed(error)) = events.last() else {
            unreachable!("`until` stops at the failure");
        };
        assert!(
            matches!(error, SdkError::ContractViolation(_)),
            "{fault:?} is a contract violation, got {error:?}"
        );
        assert!(
            !events.iter().any(|e| matches!(e, Event::Seal { .. })),
            "{fault:?} writes no definite error"
        );
    }
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // too slow
async fn no_tables_probe_the_connector() {
    let upstream = MockUpstream::new(SnapshotMode::ExactAt);
    upstream.add_table(upsert_table());
    let at = upstream.commit(&[upsert(1, "a")]).unwrap();
    let mut harness = Harness::start(&upstream, None, vec![]);

    harness.until(|e| matches!(e, Event::Running)).await;
    let probe = harness
        .probes
        .wait_for(Option::is_some)
        .await
        .expect("the task is running")
        .clone()
        .expect("a probe");
    assert_eq!(
        probe.upstream_frontier,
        Antichain::from_elem(MzOffset::from(at.0 + 1))
    );
}
