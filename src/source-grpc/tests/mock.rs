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

use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mz_source_grpc::CONNECTOR;
use mz_source_grpc::proto::source_connector_server::{
    SourceConnector as Service, SourceConnectorServer,
};
use mz_source_grpc::proto::{self, snapshot_response, stream_response};
use mz_source_sdk::catalog::{ChangeShape, Column, Details, TableDesc, TableRef};
use mz_source_sdk::config::{Config, ConfigValue};
use mz_source_sdk::reader::{ChangeWriter, SnapshotTable, SnapshotWriter, TableId};
use mz_source_sdk::testkit::conformance::{self, Check, Outcome, Report};
use mz_source_sdk::testkit::mock::{Fault, MockConnector, MockUpstream};
use mz_source_sdk::types::{DataType, Row};
use mz_source_sdk::validate::Rule;
use mz_source_sdk::{
    Change, ConnectorError, Offset, OpenRequest, SnapshotMode, SourceConnector, SourceReader,
};
use tokio::sync::mpsc;
use tonic::codegen::BoxStream;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

/// Events buffered between a reader and its call, which bounds the server's memory.
const EVENTS: usize = 16;

/// Serves a [`SourceConnector`] over the protocol, as a Rust connector server would. It opens a
/// reader per call, since every call carries the full reader.
struct Served(Arc<dyn SourceConnector>);

fn invalid(error: impl std::fmt::Display) -> Status {
    Status::invalid_argument(error.to_string())
}

fn config(config: Option<proto::Config>) -> Result<Config, Status> {
    config.unwrap_or_default().try_into().map_err(invalid)
}

fn reader(reader: Option<proto::Reader>) -> Result<OpenRequest, Status> {
    reader.unwrap_or_default().try_into().map_err(invalid)
}

fn error(error: Result<(), ConnectorError>) -> Option<proto::Error> {
    error.err().as_ref().map(proto::Error::from)
}

impl Served {
    async fn open_reader(
        &self,
        request: OpenRequest,
    ) -> Result<Box<dyn SourceReader>, ConnectorError> {
        self.0.open(request).await
    }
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
/// heartbeat, ending with `end` or the call's error.
fn events<T, W>(
    heartbeat_millis: u32,
    work: W,
    mut rx: mpsc::Receiver<T>,
    heartbeat: fn() -> T,
    terminal: fn(Result<(), ConnectorError>) -> T,
) -> BoxStream<T>
where
    T: Send + 'static,
    W: Future<Output = Result<(), ConnectorError>> + Send + 'static,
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
        let version = if (request.min_version..=request.max_version).contains(&1) {
            1
        } else {
            0
        };
        Ok(Response::new(proto::InfoResponse {
            version,
            info: Some(self.0.info().into()),
        }))
    }

    async fn check_connection(
        &self,
        request: Request<proto::CheckConnectionRequest>,
    ) -> Result<Response<proto::CheckConnectionResponse>, Status> {
        let connection = config(request.into_inner().connection)?;
        let result = self.0.check_connection(&connection).await;
        Ok(Response::new(proto::CheckConnectionResponse {
            error: error(result),
        }))
    }

    async fn discover(
        &self,
        request: Request<proto::DiscoverRequest>,
    ) -> Result<Response<proto::DiscoverResponse>, Status> {
        let request = request.into_inner();
        let (connection, source) = (config(request.connection)?, config(request.source)?);
        Ok(Response::new(
            match self.0.discover(&connection, &source).await {
                Ok(discovery) => proto::DiscoverResponse {
                    error: None,
                    tables: discovery
                        .tables
                        .iter()
                        .map(proto::TableDesc::from)
                        .collect(),
                },
                Err(e) => proto::DiscoverResponse {
                    error: Some((&e).into()),
                    tables: vec![],
                },
            },
        ))
    }

    async fn upstream_frontier(
        &self,
        request: Request<proto::UpstreamFrontierRequest>,
    ) -> Result<Response<proto::UpstreamFrontierResponse>, Status> {
        let request = request.into_inner();
        let (connection, source) = (config(request.connection)?, config(request.source)?);
        let result = self.0.upstream_frontier(&connection, &source).await;
        Ok(Response::new(proto::UpstreamFrontierResponse {
            frontier: result.as_ref().map_or(0, |f| f.0),
            error: error(result.map(|_| ())),
        }))
    }

    async fn open(
        &self,
        request: Request<proto::OpenRequest>,
    ) -> Result<Response<proto::OpenResponse>, Status> {
        let request = reader(request.into_inner().reader)?;
        let result = self.open_reader(request).await.map(|_| ());
        Ok(Response::new(proto::OpenResponse {
            error: error(result),
        }))
    }

    async fn reader_frontier(
        &self,
        request: Request<proto::ReaderFrontierRequest>,
    ) -> Result<Response<proto::ReaderFrontierResponse>, Status> {
        let request = reader(request.into_inner().reader)?;
        let result = match self.open_reader(request).await {
            Ok(reader) => reader.upstream_frontier().await,
            Err(e) => Err(e),
        };
        Ok(Response::new(proto::ReaderFrontierResponse {
            frontier: result.as_ref().map_or(0, |f| f.0),
            error: error(result.map(|_| ())),
        }))
    }

    type SnapshotStream = BoxStream<proto::SnapshotResponse>;

    async fn snapshot(
        &self,
        request: Request<proto::SnapshotRequest>,
    ) -> Result<Response<Self::SnapshotStream>, Status> {
        let request = request.into_inner();
        let open = reader(request.reader)?;
        let tables: Vec<SnapshotTable> = request.tables.into_iter().map(Into::into).collect();
        let connector = Arc::clone(&self.0);
        let (tx, rx) = mpsc::channel(EVENTS);
        let work = async move {
            let reader = connector.open(open).await?;
            reader.snapshot(&tables, &mut Events(tx)).await
        };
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
        let open = reader(request.reader)?;
        let from = Offset(request.from_frontier);
        let connector = Arc::clone(&self.0);
        let (tx, rx) = mpsc::channel(EVENTS);
        let work = async move {
            let reader = connector.open(open).await?;
            reader.stream(from, &mut Events(tx)).await
        };
        Ok(Response::new(events(
            request.heartbeat_millis,
            work,
            rx,
            || stream_event(stream_response::Event::Heartbeat(proto::Heartbeat {})),
            |result| {
                stream_event(match result {
                    Ok(()) => stream_response::Event::End(proto::StreamEnd {}),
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
        let open = reader(request.reader)?;
        let result = match self.open_reader(open).await {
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

/// Runs the conformance suite through the bridge against a mock served on a local port.
async fn check(upstream: MockUpstream, fault: Option<Fault>) -> Report {
    let mut mock = MockConnector::new(upstream.clone());
    if let Some(fault) = fault {
        mock = mock.with_fault(fault);
    }
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().expect("valid address")).expect("bind");
    let addr = incoming.local_addr().expect("bound");
    let server = Server::builder()
        .add_service(SourceConnectorServer::new(Served(Arc::new(mock))))
        .serve_with_incoming(incoming);
    let mut connection = Config::new();
    connection.insert("URL", ConfigValue::Text(format!("http://{addr}")));
    connection.insert("INSECURE", ConfigValue::Bool(true));
    let (source, mut upstream) = (Config::new(), upstream);
    let suite = conformance::run_all(&CONNECTOR, &connection, &source, &mut upstream);
    tokio::select! {
        result = server => panic!("the server stopped: {result:?}"),
        report = suite => report,
    }
}

fn mock_upstream() -> MockUpstream {
    let upstream = MockUpstream::new(SnapshotMode::ExactAt);
    for table in tables() {
        upstream.add_table(table);
    }
    upstream
}

#[tokio::test] // allow(test-attribute)
async fn mock_passes_through_the_bridge() {
    let report = check(mock_upstream(), None).await;
    println!("{report}");
    for check in &report.checks {
        assert!(
            matches!(check.outcome, Outcome::Passed),
            "{} did not pass:\n{report}",
            check.check.name()
        );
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
    let upstream = MockUpstream::new(SnapshotMode::ExactAt);
    let all = tables();
    upstream.add_table(all[0].clone());
    upstream.add_table(all[2].clone());
    check(upstream, Some(fault)).await
}
