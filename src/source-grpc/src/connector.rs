// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! [`GrpcConnector`] and its reader, which forward every call to a connector server.
//!
//! The bridge translates and never interprets. Each event a server streams becomes exactly one
//! writer call, so Materialize's writers check everything a server sends, as they do for an
//! in-process connector. The bridge itself rejects only what the SDK's types cannot represent, and
//! it classifies failures: a server's in-band error keeps its kind, a malformed message is a
//! contract violation, and everything that goes wrong in transport is transient.

use std::collections::BTreeSet;
use std::future::Future;
use std::hash::{BuildHasher, RandomState};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use hyper_util::rt::TokioIo;
use mz_source_sdk::catalog::Discovery;
use mz_source_sdk::config::{Config, Secret};
use mz_source_sdk::reader::{ChangeWriter, SnapshotTable, SnapshotWriter, StreamEnd, TableId};
use mz_source_sdk::spec::OptionType;
use mz_source_sdk::{
    Capabilities, ConnectorContext, ConnectorError, ConnectorInfo, ErrorScope, Offset, OpenRequest,
    OptionScope, OptionSpec, SourceConnector, SourceReader,
};
use tokio::net::TcpStream;
use tonic::codegen::Service;
use tonic::metadata::{AsciiMetadataValue, MetadataValue};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint, Uri};
use tonic::{Code, Request, Response, Status, Streaming};

use crate::proto::source_connector_client::SourceConnectorClient;
use crate::proto::{self, DecodeError, snapshot_response, stream_response};

const URL: &str = "URL";
const TOKEN: &str = "TOKEN";
const INSECURE: &str = "INSECURE";
const CONFIG: &str = "CONFIG";

/// The deadline of every unary call, sent to the server in `grpc-timeout` and enforced here.
const CALL_TIMEOUT: Duration = Duration::from_secs(30);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// How often a server heartbeats a `Snapshot` or `Stream` call that has nothing else to send.
const HEARTBEAT: Duration = Duration::from_secs(5);
/// How long a `Snapshot` or `Stream` call may go without a message: six heartbeats.
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);
/// HTTP/2 pings detect a dead server on a call that is waiting for upstream changes.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(20);
const MAX_MESSAGE_BYTES: usize = 4 << 20;
// NOTE: The connection window must exceed the windows of all of a reader's concurrent calls.
// Materialize stops reading a call while a writer call blocks, and data the bridge has not read
// still counts against the connection window, so a smaller one would let a blocked `Stream`
// starve the reader's `Snapshot`.
const STREAM_WINDOW: u32 = 2 << 20;
const CONNECTION_WINDOW: u32 = 8 << 20;

/// The `grpc` connector, as registered in `mz-source-connectors`.
pub static CONNECTOR: GrpcConnector = GrpcConnector;

/// See [`CONNECTOR`].
#[derive(Debug)]
pub struct GrpcConnector;

fn connector_info() -> ConnectorInfo {
    ConnectorInfo {
        name: "grpc".into(),
        version: env!("CARGO_PKG_VERSION").into(),
        description: "Tables from a connector server that speaks the Materialize source protocol \
                      over gRPC."
            .into(),
        // The bridge cannot know whether a server's readers leave the upstream unchanged or may
        // run on several replicas at once, so it assumes neither.
        capabilities: Capabilities::new().prefers_single_replica(),
        connection_options: vec![
            // NOTE: `Remote::connect` checks the URL's addresses against Materialize's network
            // policy. The option is still unsafe-only, which keeps the bridge out of production
            // until it is offered there deliberately.
            OptionSpec::new(
                URL,
                OptionType::Text,
                "The address of the connector server, as `https://host:port`.",
            )
            .required()
            .unsafe_only(),
            OptionSpec::new(
                TOKEN,
                OptionType::Secret,
                "A secret containing a token that Materialize sends to the connector server as \
                 `authorization: Bearer <token>` with every call.",
            ),
            OptionSpec::new(
                INSECURE,
                OptionType::Bool,
                "Allows an `http://` URL, which connects without TLS. For testing only.",
            )
            .unsafe_only(),
        ],
        source_options: vec![OptionSpec::new(
            CONFIG,
            OptionType::Text,
            "JSON that Materialize passes to the connector server unchanged, as the `CONFIG` \
             option of the source.",
        )],
        table_options: vec![],
    }
}

#[async_trait]
impl SourceConnector for GrpcConnector {
    fn info(&self) -> &ConnectorInfo {
        static INFO: LazyLock<ConnectorInfo> = LazyLock::new(connector_info);
        &INFO
    }

    fn validate_config(&self, scope: OptionScope, config: &Config) -> Result<(), ConnectorError> {
        match scope {
            OptionScope::Connection => {
                let url: &str = config.get(URL)?;
                let insecure: Option<bool> = config.get_opt(INSECURE)?;
                parse_url(url, insecure.unwrap_or(false)).map(|_| ())
            }
            OptionScope::Source => {
                if let Some(json) = config.get_opt::<&str>(CONFIG)? {
                    serde_json::from_str::<serde_json::Value>(json).map_err(|e| {
                        ConnectorError::definite(format!("CONFIG is not valid JSON: {e}"))
                    })?;
                }
                Ok(())
            }
            OptionScope::Table => Ok(()),
        }
    }

    async fn check_connection(
        &self,
        cx: &dyn ConnectorContext,
        connection: &Config,
    ) -> Result<(), ConnectorError> {
        let remote = Remote::connect(cx, connection).await?;
        remote.negotiate().await?;
        let request = proto::CheckConnectionRequest {};
        let response = remote
            .unary("CheckConnection", request, |mut c, r| async move {
                c.check_connection(r).await
            })
            .await?;
        remote_result(response.error)
    }

    async fn discover(
        &self,
        cx: &dyn ConnectorContext,
        connection: &Config,
        source: &Config,
    ) -> Result<Discovery, ConnectorError> {
        let remote = Remote::connect(cx, connection).await?;
        remote.negotiate().await?;
        let request = proto::DiscoverRequest {
            config_json: config_json(source)?,
        };
        let mut response = remote
            .unary("Discover", request, |mut c, r| async move {
                c.discover(r).await
            })
            .await?;
        remote_result(response.error.take())?;
        proto::discovery(response).map_err(|e| remote.malformed("Discover", e))
    }

    async fn upstream_frontier(
        &self,
        cx: &dyn ConnectorContext,
        connection: &Config,
        source: &Config,
    ) -> Result<Offset, ConnectorError> {
        let remote = Remote::connect(cx, connection).await?;
        remote.negotiate().await?;
        let request = proto::UpstreamFrontierRequest {
            config_json: config_json(source)?,
        };
        let response = remote
            .unary("UpstreamFrontier", request, |mut c, r| async move {
                c.upstream_frontier(r).await
            })
            .await?;
        remote_result(response.error)?;
        Ok(Offset(response.frontier))
    }

    async fn open(&self, request: OpenRequest) -> Result<Box<dyn SourceReader>, ConnectorError> {
        // An operator can fix the options of an existing connection, for example by altering a
        // secret, so these errors are transient here.
        let remote = Remote::connect(&*request.context, &request.connection)
            .await
            .map_err(retryable)?;
        remote.negotiate().await?;
        let reader = GrpcReader {
            remote,
            id: reader_id(),
            reader: proto::Reader {
                config_json: config_json(&request.source).map_err(retryable)?,
                tables: request
                    .tables
                    .iter()
                    .map(proto::ReaderTable::from)
                    .collect(),
            },
            tables: request.tables.iter().map(|t| t.id).collect(),
        };
        let open = proto::OpenRequest {
            reader: reader.reference(true),
        };
        let response = reader
            .remote
            .unary("Open", open, |mut c, r| async move { c.open(r).await })
            .await?;
        if let Some(error) = response.error {
            return Err(reader.remote_error(error));
        }
        Ok(Box::new(reader))
    }
}

/// Checks that `url` names a server and uses TLS, unless `insecure` allows plaintext.
fn parse_url(url: &str, insecure: bool) -> Result<Uri, ConnectorError> {
    let invalid = |problem: &str| {
        ConnectorError::definite(format!("invalid URL {url:?}: {problem}"))
            .with_hint("Set URL to the address of the connector server, as https://host:port.")
    };
    let uri: Uri = url.parse().map_err(|e| invalid(&format!("{e}")))?;
    match uri.scheme_str() {
        Some("https") => {}
        Some("http") if insecure => {}
        Some("http") => {
            return Err(
                ConnectorError::definite(format!("URL {url:?} does not use TLS")).with_hint(
                    "Use an https:// URL. Plaintext http:// URLs need INSECURE = true, which only \
                 unsafe mode accepts.",
                ),
            );
        }
        _ => return Err(invalid("the scheme must be https")),
    }
    if uri.host().is_none_or(str::is_empty) {
        return Err(invalid("no host"));
    }
    if !matches!(uri.path(), "" | "/") || uri.query().is_some() {
        return Err(invalid("a path or query is not allowed"));
    }
    Ok(uri)
}

/// The `authorization` metadata for `token`, marked sensitive so that `Debug` output omits it and
/// HTTP/2 header compression never indexes it.
fn bearer(token: &Secret) -> Result<AsciiMetadataValue, ConnectorError> {
    let token = token.expose_str()?;
    let mut value = MetadataValue::try_from(format!("Bearer {token}")).map_err(|_| {
        ConnectorError::definite("TOKEN contains characters not allowed in a header")
    })?;
    value.set_sensitive(true);
    Ok(value)
}

/// The source's `CONFIG`, or empty if unset.
fn config_json(source: &Config) -> Result<String, ConnectorError> {
    Ok(source
        .get_opt::<&str>(CONFIG)?
        .unwrap_or_default()
        .to_string())
}

/// An id for a new reader, random so that the readers of different Materialize processes do not
/// collide on one server.
fn reader_id() -> Vec<u8> {
    // Each `RandomState` has keys of its own, seeded from the OS's randomness.
    let random = || RandomState::new().hash_one(()).to_le_bytes();
    [random(), random()].concat()
}

/// The remote's error in a unary response, if any. Kind and scope do not matter outside a reader.
fn remote_result(error: Option<proto::Error>) -> Result<(), ConnectorError> {
    match error {
        Some(error) => Err(error.into()),
        None => Ok(()),
    }
}

/// Makes an error transient, keeping its message, detail and hint.
fn retryable(error: ConnectorError) -> ConnectorError {
    let mut out = ConnectorError::transient(error.message());
    if let Some(detail) = error.detail() {
        out = out.with_detail(detail);
    }
    if let Some(hint) = error.hint() {
        out = out.with_hint(hint);
    }
    out
}

/// A client of one connector server.
#[derive(Clone, Debug)]
struct Remote {
    url: String,
    client: SourceConnectorClient<Channel>,
    authorization: Option<AsciiMetadataValue>,
}

impl Remote {
    /// A client on a new channel to the URL's addresses that the network policy allows, which
    /// connects on first use.
    ///
    /// NOTE: Channels are not cached across calls. A channel runs a worker task on the runtime
    /// that created it, so a cached one would fail once that runtime shuts down. A reader also
    /// needs a connection of its own, see `CONNECTION_WINDOW`.
    async fn connect(
        cx: &dyn ConnectorContext,
        connection: &Config,
    ) -> Result<Remote, ConnectorError> {
        let url: &str = connection.get(URL)?;
        let insecure: Option<bool> = connection.get_opt(INSECURE)?;
        let uri = parse_url(url, insecure.unwrap_or(false))?;
        let host = uri.host().expect("parse_url checks for a host");
        // `Uri::host` keeps the brackets of an IPv6 literal.
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let tls = uri.scheme_str() == Some("https");
        let port = uri.port_u16().unwrap_or(if tls { 443 } else { 80 });
        let addresses = cx.check_address(host, port).await?;
        let authorization = match connection.get_opt::<&Secret>(TOKEN)? {
            Some(token) => Some(bearer(token)?),
            None => None,
        };
        let mut endpoint = Endpoint::from(uri)
            .connect_timeout(CONNECT_TIMEOUT)
            .http2_keep_alive_interval(KEEPALIVE_INTERVAL)
            .keep_alive_timeout(KEEPALIVE_TIMEOUT)
            .keep_alive_while_idle(true)
            .initial_stream_window_size(STREAM_WINDOW)
            .initial_connection_window_size(CONNECTION_WINDOW);
        if tls {
            endpoint = endpoint
                .tls_config(ClientTlsConfig::new().with_native_roots())
                .map_err(|e| {
                    ConnectorError::definite(format!("cannot configure TLS for {url}: {e}"))
                })?;
        }
        let channel = endpoint.connect_with_connector_lazy(Vetted(addresses.into()));
        let client = SourceConnectorClient::new(channel)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);
        Ok(Remote {
            url: url.to_string(),
            client,
            authorization,
        })
    }

    /// Checks that the server speaks [`proto::VERSION`].
    async fn negotiate(&self) -> Result<(), ConnectorError> {
        let request = proto::InfoRequest {
            min_version: proto::VERSION,
            max_version: proto::VERSION,
        };
        let response = self
            .unary("Info", request, |mut c, r| async move { c.info(r).await })
            .await?;
        if response.version != proto::VERSION {
            return Err(ConnectorError::transient(format!(
                "the connector server at {} does not speak revision {} of materialize.source.v1",
                self.url,
                proto::VERSION,
            ))
            .with_hint("Upgrade the connector server, or point URL at a compatible one."));
        }
        Ok(())
    }

    fn request<T>(&self, message: T, timeout: Option<Duration>) -> Request<T> {
        let mut request = Request::new(message);
        if let Some(timeout) = timeout {
            request.set_timeout(timeout);
        }
        let metadata = request.metadata_mut();
        if let Some(authorization) = &self.authorization {
            metadata.insert("authorization", authorization.clone());
        }
        metadata.insert(proto::VERSION_HEADER, MetadataValue::from(proto::VERSION));
        request
    }

    /// Makes a unary call with a deadline.
    async fn unary<Req, Resp, F, Fut>(
        &self,
        what: &str,
        message: Req,
        call: F,
    ) -> Result<Resp, ConnectorError>
    where
        F: FnOnce(SourceConnectorClient<Channel>, Request<Req>) -> Fut,
        Fut: Future<Output = Result<Response<Resp>, Status>>,
    {
        self.try_unary(what, message, call)
            .await?
            .map_err(|status| self.transport(what, &status))
    }

    /// [`Remote::unary`], leaving the server's status to the caller.
    async fn try_unary<Req, Resp, F, Fut>(
        &self,
        what: &str,
        message: Req,
        call: F,
    ) -> Result<Result<Resp, Status>, ConnectorError>
    where
        F: FnOnce(SourceConnectorClient<Channel>, Request<Req>) -> Fut,
        Fut: Future<Output = Result<Response<Resp>, Status>>,
    {
        let request = self.request(message, Some(CALL_TIMEOUT));
        match tokio::time::timeout(CALL_TIMEOUT, call(self.client.clone(), request)).await {
            Ok(result) => Ok(result.map(Response::into_inner)),
            Err(_) => Err(self.transport(
                what,
                &Status::deadline_exceeded(format!("no answer within {CALL_TIMEOUT:?}")),
            )),
        }
    }

    /// Starts a server-streaming call, whose events must then arrive at least every
    /// `IDLE_TIMEOUT`, leaving the server's status to the caller.
    async fn start_stream<Req, Resp, F, Fut>(
        &self,
        what: &str,
        message: Req,
        call: F,
    ) -> Result<Result<Streaming<Resp>, Status>, ConnectorError>
    where
        F: FnOnce(SourceConnectorClient<Channel>, Request<Req>) -> Fut,
        Fut: Future<Output = Result<Response<Streaming<Resp>>, Status>>,
    {
        let request = self.request(message, None);
        match tokio::time::timeout(IDLE_TIMEOUT, call(self.client.clone(), request)).await {
            Ok(result) => Ok(result.map(Response::into_inner)),
            Err(_) => Err(self.idle(what)),
        }
    }

    /// The next message of a streaming call. A call that ends without a terminal event was cut
    /// off, for example by a proxy, which is transient.
    async fn next<T>(&self, what: &str, stream: &mut Streaming<T>) -> Result<T, ConnectorError> {
        match tokio::time::timeout(IDLE_TIMEOUT, stream.message()).await {
            Ok(Ok(Some(message))) => Ok(message),
            Ok(Ok(None)) => Err(ConnectorError::transient(format!(
                "{what} call to the connector server at {} ended without a terminal event",
                self.url
            ))),
            Ok(Err(status)) => Err(self.transport(what, &status)),
            Err(_) => Err(self.idle(what)),
        }
    }

    fn idle(&self, what: &str) -> ConnectorError {
        ConnectorError::transient(format!(
            "{what} call to the connector server at {} sent nothing for {IDLE_TIMEOUT:?}",
            self.url
        ))
        .with_hint(format!(
            "The server must send a heartbeat every {HEARTBEAT:?} while it has nothing else to \
             send."
        ))
    }

    fn transport(&self, what: &str, status: &Status) -> ConnectorError {
        let error = ConnectorError::transient(format!(
            "{what} call to the connector server at {} failed: {}: {}",
            self.url,
            status.code(),
            status.message()
        ));
        let hint = match status.code() {
            Code::Unauthenticated | Code::PermissionDenied => {
                "Check that TOKEN holds a token the connector server accepts."
            }
            Code::Unavailable => "Check that the connector server is running and reachable at URL.",
            Code::Unimplemented => {
                "Check that URL points at a server of the Materialize source protocol \
                 materialize.source.v1."
            }
            Code::OutOfRange | Code::ResourceExhausted => {
                "Messages are limited to 4 MiB. The server must split larger batches."
            }
            _ => return error,
        };
        error.with_hint(hint)
    }

    /// A message the SDK's types cannot represent. The server broke the protocol, which only a
    /// new server release fixes, so this stalls the source like any contract violation.
    fn malformed(&self, what: &str, error: DecodeError) -> ConnectorError {
        ConnectorError::internal(format!(
            "the connector server at {} sent a malformed {what} message: {error}",
            self.url
        ))
    }
}

/// Connects to the addresses the network policy allowed, whatever the URL's host resolves to by
/// then. TLS still verifies the server's certificate against the URL's host.
#[derive(Clone, Debug)]
struct Vetted(Arc<[SocketAddr]>);

impl Service<Uri> for Vetted {
    type Response = TokioIo<TcpStream>;
    type Error = std::io::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _uri: Uri) -> Self::Future {
        let addresses = Arc::clone(&self.0);
        Box::pin(async move {
            let stream = TcpStream::connect(&addresses[..]).await?;
            stream.set_nodelay(true)?;
            Ok(TokioIo::new(stream))
        })
    }
}

/// A reader that the server holds under `id`.
#[derive(Debug)]
struct GrpcReader {
    remote: Remote,
    id: Vec<u8>,
    reader: proto::Reader,
    tables: BTreeSet<TableId>,
}

impl GrpcReader {
    fn reference(&self, full: bool) -> Option<proto::ReaderRef> {
        Some(proto::ReaderRef {
            id: self.id.clone(),
            reader: full.then(|| self.reader.clone()),
        })
    }

    /// Makes a reader call, and makes it again with the full reader if the server holds no reader
    /// for the id.
    async fn call<T, F, Fut>(&self, what: &str, call: F) -> Result<T, ConnectorError>
    where
        F: Fn(Option<proto::ReaderRef>) -> Fut,
        Fut: Future<Output = Result<Result<T, Status>, ConnectorError>>,
    {
        let result = match call(self.reference(false)).await? {
            Err(status) if status.code() == Code::NotFound => call(self.reference(true)).await?,
            result => result,
        };
        result.map_err(|status| self.remote.transport(what, &status))
    }

    /// A server's in-band error. Its kind and scope are kept, unless the scope names a table the
    /// reader does not have.
    fn remote_error(&self, error: proto::Error) -> ConnectorError {
        let error = ConnectorError::from(error);
        match error.scope() {
            ErrorScope::Table(table) if !self.tables.contains(&table) => {
                ConnectorError::internal(format!(
                    "the connector server at {} reported an error for unknown {table:?}: {error}",
                    self.remote.url
                ))
            }
            _ => error,
        }
    }

    fn heartbeat_millis() -> u32 {
        u32::try_from(HEARTBEAT.as_millis()).expect("heartbeat fits u32 milliseconds")
    }
}

#[async_trait]
impl SourceReader for GrpcReader {
    async fn upstream_frontier(&self) -> Result<Offset, ConnectorError> {
        const WHAT: &str = "ReaderFrontier";
        let response = self
            .call(WHAT, |reader| {
                let request = proto::ReaderFrontierRequest { reader };
                self.remote.try_unary(WHAT, request, |mut c, r| async move {
                    c.reader_frontier(r).await
                })
            })
            .await?;
        match response.error {
            Some(error) => Err(self.remote_error(error)),
            None => Ok(Offset(response.frontier)),
        }
    }

    async fn snapshot(
        &self,
        tables: &[SnapshotTable],
        out: &mut dyn SnapshotWriter,
    ) -> Result<(), ConnectorError> {
        use snapshot_response::Event;
        const WHAT: &str = "Snapshot";
        let tables: Vec<_> = tables.iter().map(proto::SnapshotTable::from).collect();
        let remote = &self.remote;
        let mut stream = self
            .call(WHAT, |reader| {
                let request = proto::SnapshotRequest {
                    reader,
                    tables: tables.clone(),
                    heartbeat_millis: Self::heartbeat_millis(),
                };
                remote.start_stream(WHAT, request, |mut c, r| async move { c.snapshot(r).await })
            })
            .await?;
        let malformed = |e| remote.malformed(WHAT, e);
        loop {
            let event = remote.next(WHAT, &mut stream).await?.event;
            match event.ok_or_else(|| malformed(DecodeError("event is missing".into())))? {
                Event::Start(start) => {
                    out.start(TableId(start.table), Offset(start.frontier))
                        .await?
                }
                Event::Schema(schema) => {
                    let columns = proto::columns(schema.columns).map_err(malformed)?;
                    out.schema(TableId(schema.table), columns).await?
                }
                Event::Rows(rows) => {
                    let batch = proto::rows(rows.rows).map_err(malformed)?;
                    out.rows(TableId(rows.table), batch).await?
                }
                Event::Finish(finish) => out.finish(TableId(finish.table)).await?,
                Event::Heartbeat(_) => {}
                Event::End(_) => return Ok(()),
                Event::Error(error) => return Err(self.remote_error(error)),
            }
        }
    }

    async fn revalidate(&self) -> Result<(), ConnectorError> {
        const WHAT: &str = "Revalidate";
        let response = self
            .call(WHAT, |reader| {
                let request = proto::RevalidateRequest { reader };
                self.remote.try_unary(
                    WHAT,
                    request,
                    |mut c, r| async move { c.revalidate(r).await },
                )
            })
            .await?;
        match response.error {
            Some(error) => Err(self.remote_error(error)),
            None => Ok(()),
        }
    }

    async fn stream(
        &self,
        from: Offset,
        out: &mut dyn ChangeWriter,
    ) -> Result<StreamEnd, ConnectorError> {
        use stream_response::Event;
        const WHAT: &str = "Stream";
        let remote = &self.remote;
        let mut stream = self
            .call(WHAT, |reader| {
                let request = proto::StreamRequest {
                    reader,
                    from_frontier: from.0,
                    heartbeat_millis: Self::heartbeat_millis(),
                };
                remote.start_stream(WHAT, request, |mut c, r| async move { c.stream(r).await })
            })
            .await?;
        let malformed = |e| remote.malformed(WHAT, e);
        loop {
            let event = remote.next(WHAT, &mut stream).await?.event;
            match event.ok_or_else(|| malformed(DecodeError("event is missing".into())))? {
                Event::Schema(schema) => {
                    let columns = proto::columns(schema.columns).map_err(malformed)?;
                    out.schema(TableId(schema.table), columns).await?
                }
                Event::Changes(changes) => {
                    let batch = proto::changes(changes.changes).map_err(malformed)?;
                    out.changes(Offset(changes.offset), batch).await?
                }
                Event::Progress(progress) => out.progress(Offset(progress.frontier)).await?,
                Event::Heartbeat(_) => {}
                Event::End(end) => {
                    return match proto::StreamEndReason::try_from(end.reason) {
                        Ok(proto::StreamEndReason::UpstreamClosed) => Ok(StreamEnd::UpstreamClosed),
                        Ok(proto::StreamEndReason::Unspecified) | Err(_) => {
                            Err(ConnectorError::internal(format!(
                                "the connector server at {} ended a stream without a reason",
                                remote.url
                            )))
                        }
                    };
                }
                Event::Error(error) => return Err(self.remote_error(error)),
            }
        }
    }

    async fn committed(&self, frontier: Offset) -> Result<(), ConnectorError> {
        const WHAT: &str = "Committed";
        let response = self
            .call(WHAT, |reader| {
                let request = proto::CommittedRequest {
                    reader,
                    frontier: frontier.0,
                };
                self.remote.try_unary(
                    WHAT,
                    request,
                    |mut c, r| async move { c.committed(r).await },
                )
            })
            .await?;
        match response.error {
            Some(error) => Err(self.remote_error(error)),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use mz_source_sdk::config::ConfigValue;

    use super::*;

    fn connection(url: &str, insecure: Option<bool>) -> Config {
        let mut config = Config::new();
        config.insert(URL, ConfigValue::Text(url.into()));
        if let Some(insecure) = insecure {
            config.insert(INSECURE, ConfigValue::Bool(insecure));
        }
        config
    }

    #[test] // allow(test-attribute)
    fn info_is_valid() {
        CONNECTOR.info().validate().expect("valid info");
        let url = CONNECTOR
            .info()
            .connection_options
            .iter()
            .find(|o| o.name == URL);
        assert!(
            url.expect("URL option").unsafe_only,
            "URL must be unsafe-only"
        );
    }

    #[test] // allow(test-attribute)
    fn tokens_stay_out_of_debug_output() {
        let value = bearer(&Secret::new(b"s3cret".to_vec())).unwrap();
        assert_eq!(value.to_str().unwrap(), "Bearer s3cret");
        assert!(!format!("{value:?}").contains("s3cret"));
        let error = bearer(&Secret::new(b"s3cret\n".to_vec())).unwrap_err();
        assert!(!error.message().contains("s3cret"), "{error}");
    }

    #[test] // allow(test-attribute)
    fn urls_need_tls_unless_insecure() {
        let validate = |config: &Config| CONNECTOR.validate_config(OptionScope::Connection, config);
        validate(&connection("https://connector.example.com:443", None)).expect("https");
        validate(&connection("http://localhost:50051", Some(true))).expect("insecure http");
        let error = validate(&connection("http://localhost:50051", None)).unwrap_err();
        assert!(error.message().contains("does not use TLS"), "{error}");
        let error = validate(&connection("http://localhost:50051", Some(false))).unwrap_err();
        assert!(error.message().contains("does not use TLS"), "{error}");
        for bad in [
            "connector.example.com:443",
            "ftp://connector.example.com",
            "https://connector.example.com/v1",
            "https://connector.example.com?x=1",
            "https://",
        ] {
            assert!(
                validate(&connection(bad, None)).is_err(),
                "{bad} is invalid"
            );
        }
    }

    #[test] // allow(test-attribute)
    fn config_must_be_json() {
        let validate = |json: &str| {
            let mut config = Config::new();
            config.insert(CONFIG, ConfigValue::Text(json.into()));
            CONNECTOR.validate_config(OptionScope::Source, &config)
        };
        validate(r#"{"tables": ["orders"]}"#).expect("json");
        assert!(validate("{tables").is_err());
        CONNECTOR
            .validate_config(OptionScope::Source, &Config::new())
            .expect("CONFIG is optional");
    }

    #[test] // allow(test-attribute)
    fn remote_errors_keep_their_kind_but_never_claim_violations() {
        use mz_source_sdk::ErrorKind;
        let error = |kind: proto::ErrorKind, table: Option<u32>| proto::Error {
            kind: kind.into(),
            table,
            message: "boom".into(),
            detail: Some("detail".into()),
            hint: Some("hint".into()),
        };
        let definite = ConnectorError::from(error(proto::ErrorKind::Definite, Some(3)));
        assert_eq!(definite.kind(), ErrorKind::Definite);
        assert_eq!(definite.scope(), ErrorScope::Table(TableId(3)));
        assert_eq!(definite.hint(), Some("hint"));
        let unspecified = ConnectorError::from(error(proto::ErrorKind::Unspecified, None));
        assert_eq!(unspecified.kind(), ErrorKind::Transient);
        let unknown = ConnectorError::from(proto::Error {
            kind: 7,
            ..error(proto::ErrorKind::Definite, None)
        });
        assert_eq!(unknown.kind(), ErrorKind::Transient);
        let internal = ConnectorError::from(error(proto::ErrorKind::Internal, None));
        assert_eq!(internal.kind(), ErrorKind::Internal);
        let internal = proto::Error::from(&ConnectorError::internal("bug"));
        assert_eq!(internal.kind(), proto::ErrorKind::Internal);
    }
}
