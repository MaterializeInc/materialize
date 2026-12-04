// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The bridge is transparent: the testkit's mock connector, served over gRPC by a small Rust
//! server, passes the conformance suite through [`CONNECTOR`] as it does in process, and a mock
//! that breaks the contract is still caught on the Materialize side.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use mz_source_grpc::CONNECTOR;
use mz_source_grpc::proto::source_connector_server::{
    SourceConnector as Service, SourceConnectorServer,
};
use mz_source_grpc::proto::{self, snapshot_response, stream_response};
use mz_source_sdk::catalog::{
    ChangeShape, Column, Details, Discovery, ExcludedColumn, TableDesc, TableRef, UnavailableTable,
};
use mz_source_sdk::config::{Config, ConfigValue};
use mz_source_sdk::reader::{ChangeWriter, SnapshotTable, SnapshotWriter, StreamEnd, TableId};
use mz_source_sdk::spec::{Capabilities, ConnectorInfo};
use mz_source_sdk::testkit::PermissiveContext;
use mz_source_sdk::testkit::conformance::{self, Check, Report};
use mz_source_sdk::testkit::driver::{Driver, DriverOptions, RunError, Until};
use mz_source_sdk::testkit::mock::{Fault, MockConnector, MockUpstream};
use mz_source_sdk::types::{DataType, Row};
use mz_source_sdk::validate::Rule;
use mz_source_sdk::{
    Change, ConnectorContext, ConnectorError, ErrorKind, Offset, OpenRequest, ReaderTable,
    SourceConnector, SourceReader,
};
use tokio::sync::mpsc;
use tonic::codegen::BoxStream;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

/// Events buffered between a reader and its call, which bounds the server's memory.
const EVENTS: usize = 16;

/// Serves a [`SourceConnector`] over the protocol, as a Rust connector server would. It keeps the
/// readers it opens and never closes them, which only a test may do.
struct Served {
    connector: Arc<dyn SourceConnector>,
    readers: Mutex<BTreeMap<Vec<u8>, Arc<dyn SourceReader>>>,
    /// Looks up no reader, as a server that restarts before every call would.
    forget_readers: bool,
    /// Ends streams without a reason, as a server that forgets to set one would.
    reasonless_end: bool,
}

impl Served {
    fn new(connector: impl SourceConnector) -> Self {
        Served {
            connector: Arc::new(connector),
            readers: Mutex::default(),
            forget_readers: false,
            reasonless_end: false,
        }
    }

    /// The reader a request names: the one kept for its id, or one opened from its full reader.
    /// The outer error is the call's status, and the inner one the connector's.
    async fn reader(
        &self,
        reference: Option<proto::ReaderRef>,
    ) -> Result<Result<Arc<dyn SourceReader>, ConnectorError>, Status> {
        let reference = reference.unwrap_or_default();
        let kept = self
            .readers
            .lock()
            .expect("lock")
            .get(&reference.id)
            .cloned();
        if let Some(reader) = kept.filter(|_| !self.forget_readers) {
            return Ok(Ok(reader));
        }
        let Some(reader) = reference.reader else {
            return Err(Status::not_found("unknown reader"));
        };
        let reader = match self.connector.open(open_request(reader)?).await {
            Ok(reader) => Arc::<dyn SourceReader>::from(reader),
            Err(e) => return Ok(Err(e)),
        };
        let mut readers = self.readers.lock().expect("lock");
        readers.insert(reference.id, Arc::clone(&reader));
        Ok(Ok(reader))
    }
}

fn invalid(error: impl std::fmt::Display) -> Status {
    Status::invalid_argument(error.to_string())
}

/// The request that opens `reader`. The served connectors take no options, so the reader's
/// `config_json` is dropped.
fn open_request(reader: proto::Reader) -> Result<OpenRequest, Status> {
    let tables = reader.tables.into_iter();
    Ok(OpenRequest {
        context: Arc::new(PermissiveContext),
        connection: Config::new(),
        source: Config::new(),
        tables: tables
            .map(ReaderTable::try_from)
            .collect::<Result<_, _>>()
            .map_err(invalid)?,
    })
}

fn error(error: Result<(), ConnectorError>) -> Option<proto::Error> {
    error.err().as_ref().map(proto::Error::from)
}

/// A writer that turns each call into an event of a streaming call.
struct Events<T>(mpsc::Sender<T>);

impl<T: Send> Events<T> {
    async fn send(&self, event: T) -> Result<(), ConnectorError> {
        self.0
            .send(event)
            .await
            .map_err(|_| ConnectorError::transient("the call was cancelled"))
    }
}

fn snapshot_event(event: snapshot_response::Event) -> proto::SnapshotResponse {
    proto::SnapshotResponse { event: Some(event) }
}

fn stream_event(event: stream_response::Event) -> proto::StreamResponse {
    proto::StreamResponse { event: Some(event) }
}

#[async_trait]
impl SnapshotWriter for Events<proto::SnapshotResponse> {
    async fn start(&mut self, table: TableId, frontier: Offset) -> Result<(), ConnectorError> {
        let start = proto::SnapshotStart {
            table: table.0,
            frontier: frontier.0,
        };
        self.send(snapshot_event(snapshot_response::Event::Start(start)))
            .await
    }

    async fn schema(&mut self, table: TableId, columns: Vec<Column>) -> Result<(), ConnectorError> {
        let schema = proto::Schema {
            table: table.0,
            columns: columns.iter().map(proto::Column::from).collect(),
        };
        self.send(snapshot_event(snapshot_response::Event::Schema(schema)))
            .await
    }

    async fn rows(&mut self, table: TableId, rows: Vec<Row>) -> Result<(), ConnectorError> {
        let rows = proto::Rows {
            table: table.0,
            rows: rows.iter().map(proto::Row::from).collect(),
        };
        self.send(snapshot_event(snapshot_response::Event::Rows(rows)))
            .await
    }

    async fn finish(&mut self, table: TableId) -> Result<(), ConnectorError> {
        let finish = proto::SnapshotFinish { table: table.0 };
        self.send(snapshot_event(snapshot_response::Event::Finish(finish)))
            .await
    }
}

#[async_trait]
impl ChangeWriter for Events<proto::StreamResponse> {
    async fn schema(&mut self, table: TableId, columns: Vec<Column>) -> Result<(), ConnectorError> {
        let schema = proto::Schema {
            table: table.0,
            columns: columns.iter().map(proto::Column::from).collect(),
        };
        self.send(stream_event(stream_response::Event::Schema(schema)))
            .await
    }

    async fn changes(
        &mut self,
        offset: Offset,
        changes: Vec<Change>,
    ) -> Result<(), ConnectorError> {
        let changes = proto::Changes {
            offset: offset.0,
            changes: changes.iter().map(proto::Change::from).collect(),
        };
        self.send(stream_event(stream_response::Event::Changes(changes)))
            .await
    }

    async fn progress(&mut self, frontier: Offset) -> Result<(), ConnectorError> {
        let progress = proto::Progress {
            frontier: frontier.0,
        };
        self.send(stream_event(stream_response::Event::Progress(progress)))
            .await
    }
}

/// Runs `work`, a reader call writing to `Events` over `tx`, as a stream of events with a
/// heartbeat, ending with `terminal` of the call's result.
fn events<T, R, W>(
    heartbeat_millis: u32,
    work: W,
    mut rx: mpsc::Receiver<T>,
    heartbeat: fn() -> T,
    terminal: impl FnOnce(Result<R, ConnectorError>) -> T + Send + 'static,
) -> BoxStream<T>
where
    T: Send + 'static,
    R: Send + 'static,
    W: Future<Output = Result<R, ConnectorError>> + Send + 'static,
{
    let period = Duration::from_millis(heartbeat_millis.max(1).into());
    Box::pin(async_stream::stream! {
        let mut work = pin!(work);
        let mut ticks = tokio::time::interval(period);
        let result = loop {
            let next = tokio::select! {
                biased;
                Some(event) = rx.recv() => Ok(event),
                result = &mut work => Err(result),
                _ = ticks.tick() => Ok(heartbeat()),
            };
            match next {
                Ok(event) => yield Ok(event),
                Err(result) => break result,
            }
        };
        while let Ok(event) = rx.try_recv() {
            yield Ok(event);
        }
        yield Ok(terminal(result));
    })
}

#[async_trait]
impl Service for Served {
    async fn info(
        &self,
        request: Request<proto::InfoRequest>,
    ) -> Result<Response<proto::InfoResponse>, Status> {
        let request = request.into_inner();
        let version = if (request.min_version..=request.max_version).contains(&proto::VERSION) {
            proto::VERSION
        } else {
            0
        };
        Ok(Response::new(proto::InfoResponse {
            version,
            info: Some(self.connector.info().into()),
        }))
    }

    async fn check_connection(
        &self,
        _: Request<proto::CheckConnectionRequest>,
    ) -> Result<Response<proto::CheckConnectionResponse>, Status> {
        let result = self
            .connector
            .check_connection(&PermissiveContext, &Config::new())
            .await;
        Ok(Response::new(proto::CheckConnectionResponse {
            error: error(result),
        }))
    }

    async fn discover(
        &self,
        _: Request<proto::DiscoverRequest>,
    ) -> Result<Response<proto::DiscoverResponse>, Status> {
        let discovery = self
            .connector
            .discover(&PermissiveContext, &Config::new(), &Config::new())
            .await;
        Ok(Response::new(match discovery {
            Ok(discovery) => proto::DiscoverResponse::from(&discovery),
            Err(e) => proto::DiscoverResponse {
                error: Some((&e).into()),
                ..Default::default()
            },
        }))
    }

    async fn upstream_frontier(
        &self,
        _: Request<proto::UpstreamFrontierRequest>,
    ) -> Result<Response<proto::UpstreamFrontierResponse>, Status> {
        let result = self
            .connector
            .upstream_frontier(&PermissiveContext, &Config::new(), &Config::new())
            .await;
        Ok(Response::new(proto::UpstreamFrontierResponse {
            frontier: result.as_ref().map_or(0, |f| f.0),
            error: error(result.map(|_| ())),
        }))
    }

    async fn open(
        &self,
        request: Request<proto::OpenRequest>,
    ) -> Result<Response<proto::OpenResponse>, Status> {
        let result = self.reader(request.into_inner().reader).await?.map(|_| ());
        Ok(Response::new(proto::OpenResponse {
            error: error(result),
        }))
    }

    async fn reader_frontier(
        &self,
        request: Request<proto::ReaderFrontierRequest>,
    ) -> Result<Response<proto::ReaderFrontierResponse>, Status> {
        let result = match self.reader(request.into_inner().reader).await? {
            Ok(reader) => reader.upstream_frontier().await,
            Err(e) => Err(e),
        };
        Ok(Response::new(proto::ReaderFrontierResponse {
            frontier: result.as_ref().map_or(0, |f| f.0),
            error: error(result.map(|_| ())),
        }))
    }

    async fn revalidate(
        &self,
        request: Request<proto::RevalidateRequest>,
    ) -> Result<Response<proto::RevalidateResponse>, Status> {
        let result = match self.reader(request.into_inner().reader).await? {
            Ok(reader) => reader.revalidate().await,
            Err(e) => Err(e),
        };
        Ok(Response::new(proto::RevalidateResponse {
            error: error(result),
        }))
    }

    type SnapshotStream = BoxStream<proto::SnapshotResponse>;

    async fn snapshot(
        &self,
        request: Request<proto::SnapshotRequest>,
    ) -> Result<Response<Self::SnapshotStream>, Status> {
        let request = request.into_inner();
        let reader = self.reader(request.reader).await?;
        let tables: Vec<SnapshotTable> = request.tables.into_iter().map(Into::into).collect();
        let (tx, rx) = mpsc::channel(EVENTS);
        let work = async move { reader?.snapshot(&tables, &mut Events(tx)).await };
        Ok(Response::new(events(
            request.heartbeat_millis,
            work,
            rx,
            || snapshot_event(snapshot_response::Event::Heartbeat(proto::Heartbeat {})),
            |result| {
                snapshot_event(match result {
                    Ok(()) => snapshot_response::Event::End(proto::SnapshotEnd {}),
                    Err(e) => snapshot_response::Event::Error((&e).into()),
                })
            },
        )))
    }

    type StreamStream = BoxStream<proto::StreamResponse>;

    async fn stream(
        &self,
        request: Request<proto::StreamRequest>,
    ) -> Result<Response<Self::StreamStream>, Status> {
        let request = request.into_inner();
        let reader = self.reader(request.reader).await?;
        let from = Offset(request.from_frontier);
        let reason = if self.reasonless_end {
            proto::StreamEndReason::Unspecified
        } else {
            proto::StreamEndReason::UpstreamClosed
        };
        let (tx, rx) = mpsc::channel(EVENTS);
        let work = async move { reader?.stream(from, &mut Events(tx)).await };
        Ok(Response::new(events(
            request.heartbeat_millis,
            work,
            rx,
            || stream_event(stream_response::Event::Heartbeat(proto::Heartbeat {})),
            move |result| {
                stream_event(match result {
                    Ok(StreamEnd::UpstreamClosed) => {
                        stream_response::Event::End(proto::StreamEnd {
                            reason: reason.into(),
                        })
                    }
                    Ok(end) => panic!("unknown stream end {end:?}"),
                    Err(e) => stream_response::Event::Error((&e).into()),
                })
            },
        )))
    }

    async fn committed(
        &self,
        request: Request<proto::CommittedRequest>,
    ) -> Result<Response<proto::CommittedResponse>, Status> {
        let request = request.into_inner();
        let result = match self.reader(request.reader).await? {
            Ok(reader) => reader.committed(Offset(request.frontier)).await,
            Err(e) => Err(e),
        };
        Ok(Response::new(proto::CommittedResponse {
            error: error(result),
        }))
    }
}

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
        details: Details {
            version: 1,
            bytes: name.as_bytes().to_vec(),
        },
    }
}

/// Tables with every value type, both change shapes, and keys that are not leading columns.
fn tables() -> Vec<TableDesc> {
    vec![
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
        ),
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
        ),
        table(
            "events",
            vec![
                column("kind", DataType::Int16, false),
                column("at", DataType::Time, true),
                column("span", DataType::Interval, true),
            ],
            ChangeShape::Differential { key: None },
        ),
        table(
            "ledger",
            vec![
                column("account", DataType::Text, false),
                column("amount", DataType::Float32, true),
                column("ts", DataType::Timestamp, true),
            ],
            ChangeShape::Differential { key: Some(vec![0]) },
        ),
    ]
}

/// Serves `served` on a local port and returns the bridge's connection options for it.
fn serve(served: Served) -> (Config, impl Future<Output = ()>) {
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().expect("valid address")).expect("bind");
    let addr = incoming.local_addr().expect("bound");
    let server = Server::builder()
        .add_service(SourceConnectorServer::new(served))
        .serve_with_incoming(incoming);
    let mut connection = Config::new();
    connection.insert("URL", ConfigValue::Text(format!("http://{addr}")));
    connection.insert("INSECURE", ConfigValue::Bool(true));
    let server = async move { panic!("the server stopped: {:?}", server.await) };
    (connection, server)
}

/// Runs the conformance suite through the bridge against a mock served on a local port.
async fn check(upstream: MockUpstream, fault: Option<Fault>, forget_readers: bool) -> Report {
    let mut mock = MockConnector::new(upstream.clone());
    if let Some(fault) = fault {
        mock = mock.with_fault(fault);
    }
    let served = Served {
        forget_readers,
        ..Served::new(mock)
    };
    let (connection, server) = serve(served);
    let (source, mut upstream) = (Config::new(), upstream);
    let suite = conformance::run_all(&CONNECTOR, &connection, &source, &mut upstream);
    tokio::select! {
        () = server => unreachable!(),
        report = suite => report,
    }
}

fn mock_upstream() -> MockUpstream {
    let upstream = MockUpstream::new();
    for table in tables() {
        upstream.add_table(table);
    }
    upstream
}

#[tokio::test] // allow(test-attribute)
async fn mock_passes_through_the_bridge() {
    for forget_readers in [false, true] {
        let report = check(mock_upstream(), None, forget_readers).await;
        println!("forget_readers {forget_readers}: {report}");
        report.assert_passed_requiring(&Check::ALL);
    }
}

/// The bridge forwards what a server sends without fixing it, so Materialize's writers still
/// catch a server that breaks the contract.
#[tokio::test] // allow(test-attribute)
async fn violations_are_caught_through_the_bridge() {
    for (fault, check, rule) in [
        (Fault::WrongArity, Check::SnapshotAndStream, Rule::RowArity),
        (
            Fault::OffsetZero,
            Check::SnapshotAndStream,
            Rule::OffsetZero,
        ),
        (
            Fault::WrongSnapshotFrontier,
            Check::Snapshot,
            Rule::SnapshotFrontier,
        ),
    ] {
        let report = check_fault(fault).await;
        let failure = report
            .failure(check)
            .unwrap_or_else(|| panic!("{fault:?}: {} did not fail:\n{report}", check.name()));
        assert_eq!(failure.rule, Some(rule), "{fault:?}:\n{report}");
    }
}

/// A server's definite error for a dropped table stays scoped to that table, and its injected
/// read failures stay transient, through the transport.
#[tokio::test] // allow(test-attribute)
async fn error_kinds_survive_the_bridge() {
    let report = check_fault(Fault::TransientAsDefinite).await;
    let failure = report
        .failure(Check::UpstreamFaults)
        .unwrap_or_else(|| panic!("upstream_faults did not fail:\n{report}"));
    assert!(failure.message.contains("definite"), "{report}");
    let report = check_fault(Fault::SourceScopedDrop).await;
    let failure = report
        .failure(Check::DropTable)
        .unwrap_or_else(|| panic!("drop_table did not fail:\n{report}"));
    assert!(failure.message.contains("whole source"), "{report}");
}

async fn check_fault(fault: Fault) -> Report {
    let upstream = MockUpstream::new();
    let all = tables();
    upstream.add_table(all[0].clone());
    upstream.add_table(all[2].clone());
    check(upstream, Some(fault), false).await
}

/// A connector over an upstream that has already closed, with one empty table.
#[derive(Debug)]
struct Closed;

fn closed_table() -> TableDesc {
    table(
        "t",
        vec![column("id", DataType::Int64, false)],
        ChangeShape::Differential { key: None },
    )
}

#[async_trait]
impl SourceConnector for Closed {
    fn info(&self) -> &ConnectorInfo {
        static INFO: LazyLock<ConnectorInfo> = LazyLock::new(|| ConnectorInfo {
            name: "closed".into(),
            version: "1".into(),
            description: "An upstream that closed.".into(),
            capabilities: Capabilities::new().read_only_safe(),
            connection_options: vec![],
            source_options: vec![],
            table_options: vec![],
        });
        &INFO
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
            tables: vec![closed_table()],
            excluded_columns: vec![ExcludedColumn {
                table: closed_table().reference,
                column: "blob".into(),
                reason: "its type cannot be read".into(),
            }],
            unavailable: vec![UnavailableTable {
                reference: TableRef(vec!["public".into(), "hidden".into()]),
                reason: "it is not replicated".into(),
                hint: Some("Replicate it.".into()),
            }],
        })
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
        Ok(Box::new(Closed))
    }
}

#[async_trait]
impl SourceReader for Closed {
    async fn upstream_frontier(&self) -> Result<Offset, ConnectorError> {
        Ok(Offset(1))
    }

    async fn snapshot(
        &self,
        tables: &[SnapshotTable],
        out: &mut dyn SnapshotWriter,
    ) -> Result<(), ConnectorError> {
        for table in tables {
            out.start(table.table, table.frontier).await?;
            out.finish(table.table).await?;
        }
        Ok(())
    }

    async fn stream(
        &self,
        from: Offset,
        out: &mut dyn ChangeWriter,
    ) -> Result<StreamEnd, ConnectorError> {
        out.progress(from).await?;
        Ok(StreamEnd::UpstreamClosed)
    }
}

/// Runs a reader of [`Closed`] through the bridge until the stream ends.
async fn run_closed(served: Served) -> Result<bool, RunError> {
    let (connection, server) = serve(served);
    let run = async {
        let mut driver = Driver::new(
            &CONNECTOR,
            connection,
            Config::new(),
            DriverOptions::default(),
        );
        let desc = closed_table();
        let table = ReaderTable {
            id: TableId(0),
            reference: desc.reference,
            ingested: vec!["id".into()],
            columns: desc.columns,
            shape: desc.shape,
            details: desc.details,
            options: Config::new(),
        };
        driver.add_table(table, Offset(1)).expect("valid table");
        driver
            .run(Until::Frontier(Offset(100)))
            .await
            .map(|report| report.closed)
    };
    tokio::select! {
        () = server => unreachable!(),
        closed = run => closed,
    }
}

#[tokio::test] // allow(test-attribute)
async fn stream_ends_need_a_reason() {
    assert!(run_closed(Served::new(Closed)).await.expect("closed"));
    let reasonless = Served {
        reasonless_end: true,
        ..Served::new(Closed)
    };
    match run_closed(reasonless).await {
        Err(RunError::Internal(error)) => {
            assert!(error.message().contains("without a reason"), "{error}")
        }
        other => panic!("expected an internal error, got {other:?}"),
    }
}

#[tokio::test] // allow(test-attribute)
async fn discovery_explains_absences_through_the_bridge() {
    let (connection, server) = serve(Served::new(Closed));
    let source = Config::new();
    let discover = CONNECTOR.discover(&PermissiveContext, &connection, &source);
    let discovery = tokio::select! {
        () = server => unreachable!(),
        discovery = discover => discovery.expect("discovered"),
    };
    let expected = Closed
        .discover(&PermissiveContext, &Config::new(), &Config::new())
        .await
        .expect("discovered");
    assert_eq!(discovery, expected);
}

/// A network policy that records what it was asked and allows nothing.
#[derive(Debug, Default)]
struct DenyAll(Mutex<Vec<(String, u16)>>);

#[async_trait]
impl ConnectorContext for DenyAll {
    async fn check_address(
        &self,
        host: &str,
        port: u16,
    ) -> Result<Vec<SocketAddr>, ConnectorError> {
        self.0.lock().expect("lock").push((host.into(), port));
        Err(ConnectorError::transient(format!("{host} is not allowed")))
    }
}

#[tokio::test] // allow(test-attribute)
async fn the_network_policy_vets_the_url_before_connecting() {
    let policy = DenyAll::default();
    for (url, host, port) in [
        ("https://10.0.0.5", "10.0.0.5", 443),
        ("https://[fd00::1]:8443", "fd00::1", 8443),
    ] {
        let mut connection = Config::new();
        connection.insert("URL", ConfigValue::Text(url.into()));
        let error = CONNECTOR
            .check_connection(&policy, &connection)
            .await
            .expect_err("denied");
        assert_eq!(error.message(), format!("{host} is not allowed"));
        assert_eq!(error.kind(), ErrorKind::Transient);
        let asked = policy.0.lock().expect("lock").pop();
        assert_eq!(asked, Some((host.to_string(), port)));
    }
}
