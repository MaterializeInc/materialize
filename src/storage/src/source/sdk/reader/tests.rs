// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Runs the reader task against the SDK's mock connector, without timely.

use std::collections::BTreeSet;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;

use mz_ore::now::SYSTEM_TIME;
use mz_repr::Datum;
use mz_source_sdk::ConnectorInfo;
use mz_source_sdk::catalog::{ChangeShape, Details, Discovery, TableDesc, TableRef};
use mz_source_sdk::testkit::mock::{Fault, MockConnector, MockUpstream};
use mz_source_sdk::testkit::{Mutation, PermissiveContext, Upstream};
use mz_source_sdk::types::{DataType, Key, Value};
use tokio::sync::Notify;

use super::*;

mod bench;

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

fn differential_text_table() -> TableDesc {
    TableDesc {
        reference: TableRef(vec!["dt".into()]),
        columns: vec![Column {
            name: "s".into(),
            ty: DataType::Text,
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
    let details = SdkSourceExportDetails {
        table,
        snapshot_frontier: threshold,
        text_columns: vec![],
        exclude_columns: vec![],
    };
    TablePlan::new(output, details, threshold, snapshot.then_some(threshold)).expect("convertible")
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
        Self::start_with(
            Box::new(connector),
            Events::channel(tables.len()),
            1 << 30,
            tables,
        )
    }

    fn start_with(
        connector: Box<dyn SourceConnector>,
        (events, rx): (Events, mpsc::UnboundedReceiver<Envelope>),
        max_offset_bytes: usize,
        tables: Vec<TablePlan>,
    ) -> Self {
        let connector: &'static dyn SourceConnector = Box::leak(connector);
        let (probes_tx, probes) = watch::channel(None);
        let (committed_tx, committed) = watch::channel(None);
        let (read_only_tx, read_only) = watch::channel(false);
        let reader = Reader {
            connector,
            context: Arc::new(PermissiveContext),
            connection: Config::new(),
            source: Config::new(),
            tables,
            timestamp_interval: Duration::from_millis(10),
            max_offset_bytes,
            revalidate_interval: Duration::from_millis(10),
            now: SYSTEM_TIME.clone(),
            probes: probes_tx,
            committed,
            read_only,
            events,
        };
        let task = mz_ore::task::spawn(|| "sdk_reader_test", reader.run()).abort_on_drop();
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
        let Event::Data { batches, .. } = event else {
            continue;
        };
        for (output, data) in batches {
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
    let upstream = MockUpstream::new();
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
        .until(|e| matches!(e, Event::Data { frontier: Some(f), .. } if f.offset > at.0))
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
    let upstream = MockUpstream::new();
    upstream.add_table(upsert_table());
    let first = upstream.commit(&[upsert(1, "a")]).unwrap();
    let second = upstream.commit(&[delete(1), upsert(2, "b")]).unwrap();
    // The first transaction is durable.
    let resume = Offset(first.0 + 1);
    let tables = vec![plan(0, upsert_table(), resume, false)];
    let mut harness = Harness::start(&upstream, None, tables);

    let events = harness
        .until(|e| matches!(e, Event::Data { frontier: Some(f), .. } if f.offset > second.0))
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
        let upstream = MockUpstream::new();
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
            matches!(error, SdkError::Bug(_)),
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
async fn revalidation_seals_only_the_dropped_table() {
    let mut upstream = MockUpstream::new();
    upstream.add_table(upsert_table());
    upstream.add_table(differential_table());
    upstream.commit(&[upsert(1, "a"), insert(5)]).unwrap();
    upstream
        .drop_table(&differential_table().reference)
        .await
        .unwrap();
    // Resuming past the drop, the stream never sees it.
    let from = upstream.frontier();
    let tables = vec![
        plan(0, upsert_table(), from, false),
        plan(1, differential_table(), from, false),
    ];
    let mut harness = Harness::start(&upstream, None, tables);

    let events = harness.until(|e| matches!(e, Event::Seal { .. })).await;
    assert!(
        matches!(events.last(), Some(Event::Seal { output: 1, offset, .. }) if offset.offset == from.0),
        "the dropped table is sealed where the reader opened, got {:?}",
        events.last()
    );
    let at = upstream.commit(&[upsert(2, "b")]).unwrap();
    let events = harness
        .until(|e| matches!(e, Event::Data { frontier: Some(f), .. } if f.offset > at.0))
        .await;
    assert_eq!(updates(&events), vec![(0, upsert_shown(2, "b"), at.0, 1)]);
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // too slow
async fn a_malformed_table_plan_is_not_blamed_on_the_connector() {
    let mut table = differential_table();
    table.reference = TableRef(vec![]);
    let tables = vec![plan(0, table, Offset(1), false)];
    let mut harness = Harness::start(&MockUpstream::new(), None, tables);

    let events = harness.until(|e| matches!(e, Event::Failed(_))).await;
    let Some(Event::Failed(SdkError::Transient(error))) = events.last() else {
        panic!("expected a transient failure, got {:?}", events.last());
    };
    assert!(error.message().contains("Materialize planned"), "{error}");
}

/// A connector that counts its readers and only reports the upstream frontier through them,
/// one offset further with every call.
#[derive(Debug)]
struct ProbesThroughReaders {
    /// Lends its info, which no test here depends on.
    mock: MockConnector,
    opened: Arc<AtomicU64>,
}

#[async_trait]
impl SourceConnector for ProbesThroughReaders {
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
        Err(ConnectorError::internal("probed without a reader"))
    }

    async fn open(&self, request: OpenRequest) -> Result<Box<dyn SourceReader>, ConnectorError> {
        if !request.tables.is_empty() {
            return Err(ConnectorError::internal("opened with tables"));
        }
        self.opened.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(ProbeReader {
            probed: AtomicU64::new(0),
        }))
    }
}

struct ProbeReader {
    probed: AtomicU64,
}

#[async_trait]
impl SourceReader for ProbeReader {
    async fn upstream_frontier(&self) -> Result<Offset, ConnectorError> {
        Ok(Offset(self.probed.fetch_add(1, Ordering::SeqCst)))
    }

    async fn snapshot(
        &self,
        _: &[SnapshotTable],
        _: &mut dyn SnapshotWriter,
    ) -> Result<(), ConnectorError> {
        Err(ConnectorError::internal("snapshot without tables"))
    }

    async fn stream(
        &self,
        _: Offset,
        _: &mut dyn ChangeWriter,
    ) -> Result<StreamEnd, ConnectorError> {
        Err(ConnectorError::internal("stream without tables"))
    }
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // too slow
async fn a_source_without_tables_probes_through_one_reader() {
    let opened = Arc::new(AtomicU64::new(0));
    let connector = ProbesThroughReaders {
        mock: MockConnector::new(MockUpstream::new()),
        opened: Arc::clone(&opened),
    };
    let mut harness = Harness::start_with(Box::new(connector), Events::channel(0), 1 << 30, vec![]);

    harness.until(|e| matches!(e, Event::Running)).await;
    let third = Antichain::from_elem(MzOffset::from(2));
    harness
        .probes
        .wait_for(|probe| probe.as_ref().is_some_and(|p| p.upstream_frontier == third))
        .await
        .expect("the task is running");
    assert_eq!(opened.load(Ordering::SeqCst), 1);
}

/// The offset at which [`FlushInterrupted`] changes both of its differential tables.
const AT: Offset = Offset(5);

/// A connector whose stream changes outputs 0 and 1 at [`AT`], and whose snapshot of output 2
/// fails with a definite error for that table once the stream has started to flush [`AT`].
#[derive(Debug)]
struct FlushInterrupted {
    /// Lends its info, which no test here depends on.
    mock: MockConnector,
    /// The length of the text output 1 receives.
    big: usize,
}

#[async_trait]
impl SourceConnector for FlushInterrupted {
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
        Ok(Offset(AT.0 + 1))
    }

    async fn open(&self, _: OpenRequest) -> Result<Box<dyn SourceReader>, ConnectorError> {
        Ok(Box::new(FlushInterruptedReader {
            flushing: Notify::new(),
            big: self.big,
        }))
    }
}

struct FlushInterruptedReader {
    flushing: Notify,
    big: usize,
}

#[async_trait]
impl SourceReader for FlushInterruptedReader {
    async fn upstream_frontier(&self) -> Result<Offset, ConnectorError> {
        Ok(Offset(AT.0 + 1))
    }

    async fn snapshot(
        &self,
        tables: &[SnapshotTable],
        _: &mut dyn SnapshotWriter,
    ) -> Result<(), ConnectorError> {
        self.flushing.notified().await;
        Err(ConnectorError::definite("the upstream table was dropped").for_table(tables[0].table))
    }

    async fn stream(
        &self,
        from: Offset,
        out: &mut dyn ChangeWriter,
    ) -> Result<StreamEnd, ConnectorError> {
        if from <= AT {
            let changes = vec![
                Change {
                    table: TableId(0),
                    kind: ChangeKind::Insert(SdkRow(vec![Value::Int64(7)])),
                },
                Change {
                    table: TableId(1),
                    kind: ChangeKind::Insert(SdkRow(vec![Value::Text("x".repeat(self.big))])),
                },
            ];
            out.changes(AT, changes).await?;
        }
        // The snapshot fails as soon as `progress` blocks while flushing `AT`.
        self.flushing.notify_one();
        out.progress(Offset(AT.0 + 1)).await?;
        std::future::pending().await
    }
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // too slow
async fn definite_error_mid_flush_sends_no_offset_twice() {
    let big = 1 << 20;
    let connector = FlushInterrupted {
        mock: MockConnector::new(MockUpstream::new()),
        big,
    };
    let tables = vec![
        plan(0, differential_table(), Offset(1), false),
        plan(1, differential_text_table(), Offset(1), false),
        plan(2, upsert_table(), Offset(1), true),
    ];
    // Leave room for output 0's change at `AT`, but not for output 1's.
    let (events, rx) = Events::channel(3);
    let held = Arc::clone(&events.in_flight)
        .acquire_many_owned(u32::try_from(MAX_IN_FLIGHT_BYTES - (64 << 10)).unwrap())
        .await
        .unwrap();
    let mut harness = Harness::start_with(Box::new(connector), (events, rx), 1 << 30, tables);

    let mut events = harness.until(|e| matches!(e, Event::Seal { .. })).await;
    assert!(matches!(events.last(), Some(Event::Seal { output: 2, .. })));
    // The reader reopens for outputs 0 and 1, from before `AT`.
    drop(held);
    events.extend(
        harness
            .until(|e| matches!(e, Event::Data { frontier: Some(f), .. } if f.offset > AT.0))
            .await,
    );

    let big_shown = format!("{:?}", vec![Datum::String(&"x".repeat(big))]);
    // Long values are compared by length, to keep a failure readable.
    let shorten = |(output, shown, time, diff): (usize, String, u64, i64)| {
        let shown = if shown.len() > 100 {
            format!("{} bytes", shown.len())
        } else {
            shown
        };
        (output, shown, time, diff)
    };
    let expected: Vec<_> = vec![
        (0, format!("{:?}", vec![Datum::Int64(7)]), AT.0, 1),
        (1, big_shown, AT.0, 1),
    ]
    .into_iter()
    .map(shorten)
    .collect();
    let got: Vec<_> = updates(&events).into_iter().map(shorten).collect();
    assert_eq!(got, expected, "every change at AT arrives once");
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // too slow
async fn replaced_upserts_do_not_count_toward_the_offset_limit() {
    let upstream = MockUpstream::new();
    upstream.add_table(upsert_table());
    let from = upstream.frontier();
    let mut changes: Vec<_> = (0..100).map(|i| upsert(1, &format!("v{i}"))).collect();
    changes.push(upsert(2, "b"));
    let at = upstream.commit(&changes).unwrap();
    let tables = vec![plan(0, upsert_table(), from, false)];
    let connector = Box::new(MockConnector::new(upstream.clone()));
    let mut harness = Harness::start_with(connector, Events::channel(1), 1024, tables);

    let events = harness
        .until(|e| matches!(e, Event::Data { frontier: Some(f), .. } if f.offset > at.0))
        .await;
    let mut expected = vec![
        (0, upsert_shown(1, "v99"), at.0, 1),
        (0, upsert_shown(2, "b"), at.0, 1),
    ];
    expected.sort();
    assert_eq!(updates(&events), expected);
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // too slow
async fn upserts_past_the_scan_limit_keep_the_last_change_per_key() {
    let upstream = MockUpstream::new();
    upstream.add_table(upsert_table());
    let from = upstream.frontier();
    let mut changes = vec![upsert(0, "a"), upsert(1, "a"), upsert(1, "z")];
    changes.extend((2..20).map(|id| upsert(id, "a")));
    changes.push(upsert(3, "b"));
    changes.extend((10..30).map(|id| upsert(id, "c")));
    let first = upstream.commit(&changes).unwrap();
    let changes: Vec<_> = (0..17).map(|id| upsert(id, "e")).collect();
    let second = upstream.commit(&changes).unwrap();
    let tables = vec![plan(0, upsert_table(), from, false)];
    let mut harness = Harness::start(&upstream, None, tables);

    let events = harness
        .until(|e| matches!(e, Event::Data { frontier: Some(f), .. } if f.offset > second.0))
        .await;
    let mut expected: Vec<_> = (0..30)
        .map(|id| {
            let v = match id {
                1 => "z",
                3 => "b",
                10.. => "c",
                _ => "a",
            };
            (0, upsert_shown(id, v), first.0, 1)
        })
        .chain((0..17).map(|id| (0, upsert_shown(id, "e"), second.0, 1)))
        .collect();
    expected.sort();
    assert_eq!(updates(&events), expected);
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // too slow
async fn oversized_offset_stalls_the_source() {
    let upstream = MockUpstream::new();
    upstream.add_table(upsert_table());
    let from = upstream.frontier();
    let small = upstream.commit(&[upsert(1, "a")]).unwrap();
    let large: Vec<_> = (2..100).map(|id| upsert(id, "a value")).collect();
    let at = upstream.commit(&large).unwrap();
    let tables = vec![plan(0, upsert_table(), from, false)];
    let connector = Box::new(MockConnector::new(upstream.clone()));
    let mut harness = Harness::start_with(connector, Events::channel(1), 1024, tables);

    let events = harness.until(|e| matches!(e, Event::Failed(_))).await;
    let Some(Event::Failed(SdkError::Transient(error))) = events.last() else {
        panic!("an oversized offset is transient, got {:?}", events.last());
    };
    assert!(
        error.message().contains(&format!("offset {}", at.0))
            && error
                .message()
                .contains("storage_source_sdk_max_offset_bytes"),
        "{error}"
    );
    assert!(
        !events.iter().any(|e| matches!(e, Event::Seal { .. })),
        "an oversized offset writes no definite error"
    );
    let times: BTreeSet<_> = updates(&events).into_iter().map(|u| u.2).collect();
    assert_eq!(
        times,
        BTreeSet::from([small.0]),
        "no part of the oversized offset is sent"
    );
}

/// A connector whose reader ignores the errors its writers return and keeps calling them, then
/// returns `Ok`, or never returns if `waits`. Its snapshot sends a row one column short, and its
/// stream starts at offset 0.
#[derive(Debug)]
struct Swallowing {
    /// Lends its info, which no test here depends on.
    mock: MockConnector,
    waits: bool,
}

#[async_trait]
impl SourceConnector for Swallowing {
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
        Ok(Offset(3))
    }

    async fn open(&self, _: OpenRequest) -> Result<Box<dyn SourceReader>, ConnectorError> {
        Ok(Box::new(SwallowingReader { waits: self.waits }))
    }
}

struct SwallowingReader {
    waits: bool,
}

impl SwallowingReader {
    async fn finish(&self) {
        if self.waits {
            std::future::pending().await
        }
    }
}

#[async_trait]
impl SourceReader for SwallowingReader {
    async fn upstream_frontier(&self) -> Result<Offset, ConnectorError> {
        Ok(Offset(3))
    }

    async fn snapshot(
        &self,
        tables: &[SnapshotTable],
        out: &mut dyn SnapshotWriter,
    ) -> Result<(), ConnectorError> {
        let SnapshotTable { table, frontier } = tables[0];
        let _ = out.start(table, frontier).await;
        let _ = out.rows(table, vec![SdkRow(vec![Value::Int64(1)])]).await;
        let _ = out.finish(table).await;
        self.finish().await;
        Ok(())
    }

    async fn stream(
        &self,
        _: Offset,
        out: &mut dyn ChangeWriter,
    ) -> Result<StreamEnd, ConnectorError> {
        let change = |id| Change {
            table: TableId(0),
            kind: ChangeKind::Upsert(SdkRow(vec![Value::Int64(id), Value::Text("a".into())])),
        };
        let _ = out.changes(Offset(0), vec![change(1)]).await;
        let _ = out.changes(Offset(2), vec![change(2)]).await;
        let _ = out.progress(Offset(3)).await;
        self.finish().await;
        Ok(StreamEnd::UpstreamClosed)
    }
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // too slow
async fn swallowed_violations_fail_every_later_call() {
    for (snapshot, waits) in [(true, false), (false, false), (true, true), (false, true)] {
        let connector = Swallowing {
            mock: MockConnector::new(MockUpstream::new()),
            waits,
        };
        let tables = vec![plan(0, upsert_table(), Offset(1), snapshot)];
        let mut harness =
            Harness::start_with(Box::new(connector), Events::channel(1), 1 << 30, tables);

        let events = harness.until(|e| matches!(e, Event::Failed(_))).await;
        assert!(
            matches!(events.last(), Some(Event::Failed(SdkError::Bug(_)))),
            "{events:?}"
        );
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, Event::SnapshotDone { .. })),
            "{events:?}"
        );
        assert_eq!(updates(&events), vec![], "{events:?}");
    }
}

/// A connector whose stream gives up on a `progress` call that waits for the operator, then frees
/// the operator's byte bound and reports progress again.
#[derive(Debug)]
struct CancelsProgress {
    /// Lends its info, which no test here depends on.
    mock: MockConnector,
    /// The share of the byte bound that makes the first `progress` wait.
    held: Arc<Mutex<Option<OwnedSemaphorePermit>>>,
}

#[async_trait]
impl SourceConnector for CancelsProgress {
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
        Ok(Offset(AT.0 + 2))
    }

    async fn open(&self, _: OpenRequest) -> Result<Box<dyn SourceReader>, ConnectorError> {
        Ok(Box::new(CancelsProgressReader {
            held: Arc::clone(&self.held),
        }))
    }
}

struct CancelsProgressReader {
    held: Arc<Mutex<Option<OwnedSemaphorePermit>>>,
}

#[async_trait]
impl SourceReader for CancelsProgressReader {
    async fn upstream_frontier(&self) -> Result<Offset, ConnectorError> {
        Ok(Offset(AT.0 + 2))
    }

    async fn snapshot(
        &self,
        _: &[SnapshotTable],
        _: &mut dyn SnapshotWriter,
    ) -> Result<(), ConnectorError> {
        Ok(())
    }

    async fn stream(
        &self,
        _: Offset,
        out: &mut dyn ChangeWriter,
    ) -> Result<StreamEnd, ConnectorError> {
        let change = Change {
            table: TableId(0),
            kind: ChangeKind::Insert(SdkRow(vec![Value::Int64(7)])),
        };
        out.changes(AT, vec![change]).await?;
        let waited = Duration::from_millis(100);
        let first = tokio::time::timeout(waited, out.progress(Offset(AT.0 + 1))).await;
        if first.is_ok() {
            return Err(ConnectorError::internal(
                "the first progress call did not wait",
            ));
        }
        drop(self.held.lock().expect("not poisoned").take());
        out.progress(Offset(AT.0 + 2)).await?;
        std::future::pending().await
    }
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // too slow
async fn a_dropped_progress_call_keeps_the_buffered_offset() {
    let (events, rx) = Events::channel(1);
    let held = Arc::clone(&events.in_flight)
        .acquire_many_owned(u32::try_from(MAX_IN_FLIGHT_BYTES).unwrap())
        .await
        .unwrap();
    let connector = CancelsProgress {
        mock: MockConnector::new(MockUpstream::new()),
        held: Arc::new(Mutex::new(Some(held))),
    };
    let tables = vec![plan(0, differential_table(), Offset(1), false)];
    let mut harness = Harness::start_with(Box::new(connector), (events, rx), 1 << 30, tables);

    let events = harness
        .until(|e| matches!(e, Event::Data { frontier: Some(f), .. } if f.offset > AT.0))
        .await;
    assert_eq!(
        updates(&events),
        vec![(0, format!("{:?}", vec![Datum::Int64(7)]), AT.0, 1)],
        "{events:?}"
    );
}

/// The first offset [`StartsLate`] can stream from.
const RETAINED: Offset = Offset(50);

/// A connector whose stream fails the source with a definite error when it starts below
/// [`RETAINED`], and otherwise changes table 1 at offset 100. Its snapshots start and never end.
#[derive(Debug)]
struct StartsLate {
    /// Lends its info, which no test here depends on.
    mock: MockConnector,
}

#[async_trait]
impl SourceConnector for StartsLate {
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
        Ok(Offset(101))
    }

    async fn open(&self, _: OpenRequest) -> Result<Box<dyn SourceReader>, ConnectorError> {
        Ok(Box::new(StartsLateReader))
    }
}

struct StartsLateReader;

#[async_trait]
impl SourceReader for StartsLateReader {
    async fn upstream_frontier(&self) -> Result<Offset, ConnectorError> {
        Ok(Offset(101))
    }

    async fn snapshot(
        &self,
        tables: &[SnapshotTable],
        out: &mut dyn SnapshotWriter,
    ) -> Result<(), ConnectorError> {
        for SnapshotTable { table, frontier } in tables {
            out.start(*table, *frontier).await?;
        }
        std::future::pending().await
    }

    async fn stream(
        &self,
        from: Offset,
        out: &mut dyn ChangeWriter,
    ) -> Result<StreamEnd, ConnectorError> {
        if from < RETAINED {
            return Err(ConnectorError::definite(
                "the start is outside the retention",
            ));
        }
        let change = Change {
            table: TableId(1),
            kind: ChangeKind::Insert(SdkRow(vec![Value::Int64(7)])),
        };
        out.changes(Offset(100), vec![change]).await?;
        out.progress(Offset(101)).await?;
        std::future::pending().await
    }
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // too slow
async fn a_source_error_at_an_early_start_spares_tables_that_start_later() {
    let connector = StartsLate {
        mock: MockConnector::new(MockUpstream::new()),
    };
    let tables = vec![
        plan(0, upsert_table(), Offset(10), true),
        plan(1, differential_table(), Offset(100), false),
    ];
    let mut harness = Harness::start_with(Box::new(connector), Events::channel(2), 1 << 30, tables);

    let events = harness
        .until(|e| matches!(e, Event::Data { frontier: Some(f), .. } if f.offset > 100))
        .await;
    let sealed: Vec<_> = events
        .iter()
        .filter_map(|e| match e {
            Event::Seal { output, .. } => Some(*output),
            _ => None,
        })
        .collect();
    assert_eq!(sealed, vec![0], "{events:?}");
    assert_eq!(
        updates(&events),
        vec![(1, format!("{:?}", vec![Datum::Int64(7)]), 100, 1)],
        "{events:?}"
    );
}

/// A connector whose reader's first `failures` probes fail transiently, and whose snapshot of its
/// one table finishes only after those failures.
#[derive(Debug)]
struct FlakyProbes {
    /// Lends its info, which no test here depends on.
    mock: MockConnector,
    failures: u32,
}

#[async_trait]
impl SourceConnector for FlakyProbes {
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
        Ok(Offset(2))
    }

    async fn open(&self, _: OpenRequest) -> Result<Box<dyn SourceReader>, ConnectorError> {
        Ok(Box::new(FlakyProbesReader {
            failures: self.failures,
            probes: Mutex::new(0),
            failed: Notify::new(),
        }))
    }
}

struct FlakyProbesReader {
    failures: u32,
    probes: Mutex<u32>,
    /// Notified once every planned failure has happened.
    failed: Notify,
}

#[async_trait]
impl SourceReader for FlakyProbesReader {
    async fn upstream_frontier(&self) -> Result<Offset, ConnectorError> {
        let mut probes = self.probes.lock().expect("lock poisoned");
        *probes += 1;
        if *probes <= self.failures {
            return Err(ConnectorError::transient("the probe timed out"));
        }
        self.failed.notify_one();
        Ok(Offset(2))
    }

    async fn snapshot(
        &self,
        tables: &[SnapshotTable],
        out: &mut dyn SnapshotWriter,
    ) -> Result<(), ConnectorError> {
        self.failed.notified().await;
        let SnapshotTable { table, frontier } = tables[0];
        out.start(table, frontier).await?;
        out.rows(
            table,
            vec![SdkRow(vec![Value::Int64(1), Value::Text("a".into())])],
        )
        .await?;
        out.finish(table).await
    }

    async fn stream(
        &self,
        _: Offset,
        out: &mut dyn ChangeWriter,
    ) -> Result<StreamEnd, ConnectorError> {
        out.progress(Offset(2)).await?;
        std::future::pending().await
    }
}

fn flaky_probes(failures: u32) -> Harness {
    let connector = FlakyProbes {
        mock: MockConnector::new(MockUpstream::new()),
        failures,
    };
    let tables = vec![plan(0, upsert_table(), Offset(1), true)];
    Harness::start_with(Box::new(connector), Events::channel(1), 1 << 30, tables)
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // too slow
async fn transient_probe_failures_keep_the_snapshot() {
    let mut harness = flaky_probes(TOLERATED_PROBE_FAILURES);
    let events = harness
        .until(|e| matches!(e, Event::SnapshotDone { output: 0 }))
        .await;
    assert_eq!(updates(&events), vec![(0, upsert_shown(1, "a"), 0, 1)]);
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // too slow
async fn failing_probes_restart_the_source() {
    let mut harness = flaky_probes(TOLERATED_PROBE_FAILURES + 1);
    let events = harness.until(|e| matches!(e, Event::Failed(_))).await;
    assert!(
        matches!(events.last(), Some(Event::Failed(SdkError::Transient(_)))),
        "{:?}",
        events.last()
    );
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, Event::SnapshotDone { .. })),
        "the snapshot waits for a successful probe"
    );
}
