// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Model Context Protocol (MCP) HTTP handlers.
//!
//! Exposes Materialize data products to AI agents via JSON-RPC 2.0 over HTTP POST.
//!
//! ## Endpoints
//!
//! - `/api/mcp/agent` - User data products for customer AI agents
//! - `/api/mcp/developer` - System catalog (`mz_*`) for troubleshooting
//! - `/api/mcp` - The unified route that replaces both
//!
//! ## Tools
//!
//! **Agent:** `get_data_products`, `get_data_product_details`, `read_data_product`, `query`
//! **Developer:** `query_system_catalog`, `query`
//! **Unified:** `list_data_products`, `get_data_product_details`, `query`
//!
//! `read_data_product` and the agent and developer `query` tools are
//! dyncfg-gated. `list_data_products` and `get_data_products` are one tool, and
//! either name works on the agent route and on `/api/mcp`.
//!
//! The agent route discovers data products through `mz_internal.mz_mcp_data_products`,
//! and `/api/mcp` through `mz_internal.mz_mcp_data_product_reads`.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::anyhow;
use axum::Extension;
use axum::Json;
use axum::body::Bytes;
use axum::extract::rejection::{JsonRejection, MissingJsonContentType};
use axum::response::IntoResponse;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use http::{HeaderMap, HeaderValue, StatusCode, header};
use mz_adapter_types::dyncfgs::{
    ENABLE_MCP_AGENT, ENABLE_MCP_AGENT_QUERY_TOOL, ENABLE_MCP_AGENT_READ_DATA_PRODUCT_TOOL,
    ENABLE_MCP_DEVELOPER, ENABLE_MCP_DEVELOPER_QUERY_TOOL, ENABLE_MCP_UNIFIED,
    MCP_MAX_RESPONSE_SIZE, MCP_REQUEST_TIMEOUT,
};
use mz_repr::namespaces::{self, SYSTEM_SCHEMAS};
use mz_sql::names::ResolvedDatabaseSpecifier;
use mz_sql::parse::{parse_item_name_with_limit, parse_with_limit};
use mz_sql::plan::is_side_effecting_func_name;
use mz_sql::session::metadata::SessionMetadata;
use mz_sql::session::vars::{APPLICATION_NAME, Var, VarInput};
use mz_sql_parser::ast::display::{AstDisplay, escaped_string_literal};
use mz_sql_parser::ast::visit::{self, Visit};
use mz_sql_parser::ast::visit_mut::{self, VisitMut};
use mz_sql_parser::ast::{
    CteBlock, Function, Ident, Raw, RawItemName, ShowStatement, Statement, UnresolvedItemName,
    UnresolvedSchemaName,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use thiserror::Error;
use tracing::{debug, warn};

use crate::http::AuthedClient;
use crate::http::mcp_metrics::{McpCallStatus, McpMetrics, ToolCallGuard};
use crate::http::sql::{SqlError, SqlRequest, SqlResponse, SqlResult, execute_request};

// To add a tool: a `ToolsCallParams` variant and its `route_name` arm, an entry in
// `handle_tools_list`, a `handle_tools_call` arm, and a mention in each route's
// `endpoint_instructions`. Nothing checks the instructions at compile time.

/// JSON-RPC protocol version used in all MCP requests and responses.
const JSONRPC_VERSION: &str = "2.0";

/// MCP protocol version returned in the `initialize` response.
/// Spec: <https://modelcontextprotocol.io/specification/2025-11-25>
const MCP_PROTOCOL_VERSION: &str = ProtocolVersion::V2025_11_25.as_str();

/// The protocol revision a request is served on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProtocolVersion {
    /// `initialize` handshake. Also serves 2025-06-18 and earlier clients.
    V2025_11_25,
    /// Per-request `_meta`, no handshake.
    V2026_07_28,
}

impl ProtocolVersion {
    /// Picks the revision from the `MCP-Protocol-Version` header's value, not
    /// its presence: 2025-06-18 and 2025-11-25 clients send the header too.
    ///
    /// Anything else falls back to 2025-11-25 on purpose, never a 400. A 400
    /// with a 2026-07-28 error tells dual-era clients the server speaks that
    /// revision, so they stop falling back to `initialize`.
    ///
    /// Any copy naming 2026-07-28 selects it. Serving 2025-11-25 there would
    /// skip the header check while a proxy that reads that copy trusts
    /// `Mcp-Name`. `McpHeaders::check` then refuses the repetition.
    fn select(values: &[HeaderValue]) -> Self {
        if asks_for_2026_07_28(values) {
            Self::V2026_07_28
        } else {
            Self::V2025_11_25
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::V2025_11_25 => "2025-11-25",
            Self::V2026_07_28 => "2026-07-28",
        }
    }

    /// Whether this is a modern revision, the spec's term for 2026-07-28 and
    /// later: no handshake, and each request carries its version and client
    /// capabilities in `params._meta`, with the method and tool name mirrored in
    /// headers.
    fn is_modern(self) -> bool {
        matches!(self, Self::V2026_07_28)
    }
}

/// The body read as untyped JSON, for the 2026-07-28 checks on fields the typed
/// parse drops. Only 2026-07-28 requests pay for the second read.
#[derive(Debug, Default, Deserialize)]
struct RawRequest {
    jsonrpc: Option<serde_json::Value>,
    #[serde(default, deserialize_with = "present_id")]
    id: Option<serde_json::Value>,
    method: Option<serde_json::Value>,
    /// `Some(Null)` for `"params": null`, which the notification check refuses.
    #[serde(default, deserialize_with = "present_id")]
    params: Option<serde_json::Value>,
}

impl RawRequest {
    /// `None` when the body is not a JSON object.
    fn parse(body: &[u8]) -> Option<Self> {
        serde_json::from_slice(body).ok()
    }

    fn method(&self) -> Option<&str> {
        self.method.as_ref()?.as_str()
    }

    fn tool(&self) -> ToolName<'_> {
        if self.method() != Some("tools/call") {
            return ToolName::NotToolsCall;
        }
        match self.params.as_ref().and_then(|params| params.get("name")) {
            Some(serde_json::Value::String(name)) => ToolName::Name(name),
            _ => ToolName::Missing,
        }
    }
}

/// The tool name a request's `Mcp-Name` header must mirror.
#[derive(Debug, Clone, Copy)]
enum ToolName<'a> {
    /// Not a `tools/call`, so `Mcp-Name` is not checked.
    NotToolsCall,
    /// A `tools/call` that names no tool, which no header matches.
    Missing,
    Name(&'a str),
}

/// Runs the checks every 2026-07-28 request gets before dispatch: a JSON-RPC
/// 2.0 envelope, the mirrored headers, and `params._meta`.
fn check_modern_request(headers: &McpHeaders, raw: &RawRequest) -> Result<(), McpRequestError> {
    let method = raw
        .method()
        .filter(|_| raw.jsonrpc.as_ref().and_then(|v| v.as_str()) == Some(JSONRPC_VERSION))
        .ok_or_else(|| McpRequestError::InvalidRequest("not a JSON-RPC 2.0 request".into()))?;
    headers.check(method, raw.tool())?;
    check_request_meta(raw.params.as_ref())
}

/// Whether any `MCP-Protocol-Version` copy names 2026-07-28, also inside a
/// comma-joined list.
fn asks_for_2026_07_28<'a>(values: impl IntoIterator<Item = &'a HeaderValue>) -> bool {
    // Bytes, since a copy with a non-ASCII byte elsewhere still names it.
    let modern = ProtocolVersion::V2026_07_28.as_str().as_bytes();
    values
        .into_iter()
        .flat_map(|value| value.as_bytes().split(|byte| *byte == b','))
        .any(|version| version.trim_ascii() == modern)
}

/// Checks the `params._meta` fields every 2026-07-28 request must carry: the
/// protocol version, matching its header, and the client capabilities.
fn check_request_meta(params: Option<&serde_json::Value>) -> Result<(), McpRequestError> {
    let invalid = |message: String| McpRequestError::InvalidParams(message);
    let meta = match params.and_then(|params| params.get("_meta")) {
        None => return Err(invalid("missing params._meta".into())),
        Some(serde_json::Value::Object(meta)) => meta,
        Some(_) => return Err(invalid("params._meta must be an object".into())),
    };

    let version_key = "io.modelcontextprotocol/protocolVersion";
    let body_version = match meta.get(version_key) {
        None => return Err(invalid(format!("missing {version_key} in params._meta"))),
        Some(serde_json::Value::String(version)) => version,
        Some(_) => {
            return Err(invalid(format!(
                "{version_key} in params._meta must be a string"
            )));
        }
    };
    // The header check already pinned the header to this version.
    let header_version = ProtocolVersion::V2026_07_28.as_str();
    if body_version != header_version {
        return Err(McpRequestError::HeaderMismatch(format!(
            "MCP-Protocol-Version header value '{header_version}' does not match body value '{body_version}'"
        )));
    }

    let capabilities_key = "io.modelcontextprotocol/clientCapabilities";
    match meta.get(capabilities_key) {
        None => Err(invalid(format!(
            "missing {capabilities_key} in params._meta"
        ))),
        Some(serde_json::Value::Object(_)) => Ok(()),
        Some(_) => Err(invalid(format!(
            "{capabilities_key} in params._meta must be an object"
        ))),
    }
}

/// The request headers the Streamable HTTP transport defines, with every
/// occurrence kept: a repeated header is rejected rather than reduced to one.
struct McpHeaders {
    protocol_version: Vec<HeaderValue>,
    method: Vec<HeaderValue>,
    name: Vec<HeaderValue>,
}

impl McpHeaders {
    fn from_map(headers: &HeaderMap) -> Self {
        let all = |name| headers.get_all(name).iter().cloned().collect();
        Self {
            protocol_version: all("mcp-protocol-version"),
            method: all("mcp-method"),
            name: all("mcp-name"),
        }
    }

    /// Rejects a request whose mirrored headers are missing or disagree with
    /// the body, so a proxy routing on the headers sees what we execute.
    fn check(&self, method: &str, tool: ToolName<'_>) -> Result<(), McpRequestError> {
        let version = header_text(&self.protocol_version, "MCP-Protocol-Version")?;
        let modern = ProtocolVersion::V2026_07_28.as_str();
        if version != modern {
            return Err(McpRequestError::HeaderMismatch(format!(
                "MCP-Protocol-Version header value '{version}' is not '{modern}'"
            )));
        }
        let header_method = header_text(&self.method, "Mcp-Method")?;
        if header_method != method {
            return Err(McpRequestError::HeaderMismatch(format!(
                "Mcp-Method header value '{header_method}' does not match body value '{method}'"
            )));
        }
        let tool = match tool {
            ToolName::NotToolsCall => return Ok(()),
            ToolName::Missing => None,
            ToolName::Name(name) => Some(name),
        };
        let header_name = decode_mcp_name(header_text(&self.name, "Mcp-Name")?)?;
        if Some(header_name.as_ref()) != tool {
            return Err(McpRequestError::HeaderMismatch(format!(
                "Mcp-Name header value '{header_name}' does not match body value '{}'",
                tool.unwrap_or_default()
            )));
        }
        Ok(())
    }
}

fn header_text<'a>(values: &'a [HeaderValue], name: &str) -> Result<&'a str, McpRequestError> {
    let value = match values {
        [value] => value,
        [] => {
            return Err(McpRequestError::HeaderMismatch(format!(
                "missing {name} header"
            )));
        }
        _ => {
            return Err(McpRequestError::HeaderMismatch(format!(
                "repeated {name} header"
            )));
        }
    };
    value.to_str().map_err(|_| {
        McpRequestError::HeaderMismatch(format!("{name} header has invalid characters"))
    })
}

/// Decodes the `=?base64?...?=` form clients use for names that are not plain
/// ASCII. Any other value is the name as is.
fn decode_mcp_name(value: &str) -> Result<Cow<'_, str>, McpRequestError> {
    let Some(encoded) = value
        .strip_prefix("=?base64?")
        .and_then(|rest| rest.strip_suffix("?="))
    else {
        return Ok(Cow::Borrowed(value));
    };
    let invalid = || McpRequestError::HeaderMismatch("Mcp-Name header has invalid Base64".into());
    let bytes = BASE64.decode(encoded).map_err(|_| invalid())?;
    String::from_utf8(bytes)
        .map(Cow::Owned)
        .map_err(|_| invalid())
}

// Discovery uses the lightweight view (no JSON schema computation).
const DISCOVERY_QUERY: &str = "SELECT * FROM mz_internal.mz_mcp_data_products";
const DETAILS_QUERY_PREFIX: &str =
    "SELECT * FROM mz_internal.mz_mcp_data_product_details WHERE object_name = ";
const UNIFIED_DISCOVERY_QUERY: &str = "SELECT object_name, cluster, description \
     FROM mz_internal.mz_mcp_data_product_reads ORDER BY object_name";
/// Selects the columns of [`DataProductReadRow`], in its field order.
const UNIFIED_DETAILS_QUERY_PREFIX: &str = "SELECT object_name, object_type, description, \
     columns, cluster, uses_index, index_keys, hydration, faster_read_available \
     FROM mz_internal.mz_mcp_data_product_reads WHERE object_name = ";

/// MCP request errors, mapped to JSON-RPC error codes.
#[derive(Debug, Error)]
enum McpRequestError {
    #[error("Invalid JSON-RPC version: expected 2.0")]
    InvalidJsonRpcVersion,
    #[error("Method not found: {0}")]
    MethodNotFound(String),
    #[error("Tool not found: {0}")]
    ToolNotFound(String),
    #[error(
        "Data product not found: {0}. It may not exist, or your role may lack the privileges to read it."
    )]
    DataProductNotFound(String),
    #[error("Query validation failed: {0}")]
    QueryValidationFailed(String),
    #[error("Query execution failed: {0}")]
    QueryExecutionFailed(String),
    #[error("Internal error: {0}")]
    Internal(#[from] anyhow::Error),
    #[error("Header mismatch: {0}")]
    HeaderMismatch(String),
    #[error("Invalid params: {0}")]
    InvalidParams(String),
    #[error("Invalid request: {0}")]
    InvalidRequest(String),
    #[error("Parse error: {0}")]
    ParseError(String),
}

impl McpRequestError {
    fn error_code(&self) -> i32 {
        match self {
            Self::InvalidJsonRpcVersion => error_codes::INVALID_REQUEST,
            Self::MethodNotFound(_) => error_codes::METHOD_NOT_FOUND,
            Self::ToolNotFound(_) => error_codes::INVALID_PARAMS,
            Self::DataProductNotFound(_) => error_codes::INVALID_PARAMS,
            Self::QueryValidationFailed(_) => error_codes::INVALID_PARAMS,
            Self::QueryExecutionFailed(_) | Self::Internal(_) => error_codes::INTERNAL_ERROR,
            Self::HeaderMismatch(_) => error_codes::HEADER_MISMATCH,
            Self::InvalidParams(_) => error_codes::INVALID_PARAMS,
            Self::InvalidRequest(_) => error_codes::INVALID_REQUEST,
            Self::ParseError(_) => error_codes::PARSE_ERROR,
        }
    }

    /// Whether this is a failed tool run, which `tools/call` answers with an
    /// `isError` result so the model reads the message and can correct its
    /// call. The MCP spec keeps JSON-RPC errors for protocol problems, such as
    /// an unknown tool or malformed params.
    fn is_tool_error(&self) -> bool {
        matches!(
            self,
            Self::DataProductNotFound(_)
                | Self::QueryValidationFailed(_)
                | Self::QueryExecutionFailed(_)
        )
    }

    fn error_type(&self) -> &'static str {
        match self {
            Self::InvalidJsonRpcVersion => "InvalidRequest",
            Self::MethodNotFound(_) => "MethodNotFound",
            Self::ToolNotFound(_) => "ToolNotFound",
            Self::DataProductNotFound(_) => "DataProductNotFound",
            Self::QueryValidationFailed(_) => "ValidationError",
            Self::QueryExecutionFailed(_) => "ExecutionError",
            Self::Internal(_) => "InternalError",
            Self::HeaderMismatch(_) => "HeaderMismatch",
            Self::InvalidParams(_) => "InvalidParams",
            Self::InvalidRequest(_) => "InvalidRequest",
            Self::ParseError(_) => "ParseError",
        }
    }
}

/// JSON-RPC 2.0 request. Requests have `id`; notifications don't.
#[derive(Debug, Deserialize)]
pub(crate) struct McpRequest {
    jsonrpc: String,
    #[serde(default, deserialize_with = "present_id")]
    id: Option<serde_json::Value>,
    #[serde(flatten)]
    method: McpMethod,
}

/// Wraps a `null` id in `Some`, so it stays a request. A missing `id` is `None`
/// through `#[serde(default)]` on the field, and only that is a notification.
fn present_id<'de, D>(deserializer: D) -> Result<Option<serde_json::Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    serde_json::Value::deserialize(deserializer).map(Some)
}

/// MCP request ids are strings or integers. Any other id, `null` and fractions
/// included, gets `-32600` with no id in the reply.
fn is_valid_request_id(id: &serde_json::Value) -> bool {
    match id {
        serde_json::Value::String(_) => true,
        serde_json::Value::Number(n) => n.is_i64() || n.is_u64(),
        _ => false,
    }
}

fn invalid_id() -> McpRequestError {
    McpRequestError::InvalidRequest("id must be a string or an integer".into())
}

/// MCP method variants with their associated parameters.
#[derive(Debug, Deserialize)]
#[serde(tag = "method", content = "params")]
enum McpMethod {
    #[serde(rename = "initialize")]
    Initialize(#[allow(dead_code)] InitializeParams),
    /// Not a unit variant: clients attach `params`, and a unit variant would fail
    /// the whole request with a non-JSON-RPC 422.
    #[serde(rename = "tools/list")]
    ToolsList(Option<ToolsListParams>),
    #[serde(rename = "tools/call")]
    ToolsCall(#[serde(deserialize_with = "deserialize_tools_call")] ToolsCallParams),
    /// Keepalive, and the post-initialize acknowledgement. Named so their
    /// `params` deserialize and they keep their own metric label. Other methods
    /// with `params` reach `Unknown` through [`as_unknown_method`].
    #[serde(rename = "ping")]
    Ping(#[allow(dead_code)] Option<serde_json::Value>),
    #[serde(rename = "notifications/initialized")]
    NotificationsInitialized(#[allow(dead_code)] Option<serde_json::Value>),
    /// `params` is accepted and ignored, as on `tools/list`.
    #[serde(rename = "server/discover")]
    ServerDiscover(#[allow(dead_code)] Option<serde_json::Value>),
    /// Catch-all for unrecognized methods.
    #[serde(other)]
    Unknown,
}

impl std::fmt::Display for McpMethod {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            McpMethod::Initialize(_) => write!(f, "initialize"),
            McpMethod::ToolsList(_) => write!(f, "tools/list"),
            McpMethod::ToolsCall(_) => write!(f, "tools/call"),
            McpMethod::Ping(_) => write!(f, "ping"),
            McpMethod::NotificationsInitialized(_) => write!(f, "notifications/initialized"),
            McpMethod::ServerDiscover(_) => write!(f, "server/discover"),
            McpMethod::Unknown => write!(f, "unknown"),
        }
    }
}

/// The client's `tools/list` params. Unknown fields such as `_meta` are ignored.
#[derive(Debug, Deserialize)]
struct ToolsListParams {
    /// Any type is accepted, since the server never issues a cursor and so any
    /// non-null cursor is invalid. A `String` would make a numeric cursor fail
    /// the parse, which revisions before 2026-07-28 answer with a 422.
    cursor: Option<serde::de::IgnoredAny>,
}

/// The client's `initialize` params. Deserialized so a malformed request fails,
/// but no field is read.
#[derive(Debug, Deserialize)]
struct InitializeParams {
    #[serde(rename = "protocolVersion")]
    #[allow(dead_code)]
    protocol_version: String,
    #[serde(default)]
    #[allow(dead_code)]
    capabilities: serde_json::Value,
    #[serde(rename = "clientInfo")]
    #[allow(dead_code)]
    client_info: Option<ClientInfo>,
}

#[derive(Debug, Deserialize)]
struct ClientInfo {
    #[allow(dead_code)]
    name: String,
    #[allow(dead_code)]
    version: String,
}

/// Tool call parameters, deserialized via adjacently tagged enum.
/// Serde maps `name` to the variant and `arguments` to the variant's data.
#[derive(Debug, Deserialize)]
#[serde(tag = "name", content = "arguments")]
#[serde(rename_all = "snake_case")]
enum ToolsCallParams {
    // Agent endpoint tools
    GetDataProducts(NoArguments),
    GetDataProductDetails(GetDataProductDetailsParams),
    ReadDataProduct(ReadDataProductParams),
    Query(QueryParams),
    // Developer endpoint tools
    QuerySystemCatalog(QuerySystemCatalogParams),
}

/// Arguments of a tool that takes none. A struct rather than `()`: read from a
/// `serde_json::Value`, `()` accepts `{}` only if serde buffers `arguments`
/// ahead of `name`, which depends on key order (`preserve_order` keeps the
/// client's order).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct NoArguments {}

/// `arguments` is optional in the MCP spec, but adjacent tagging requires the
/// content key, so a call that omits it, or sends `null`, is given `{}`.
fn deserialize_tools_call<'de, D>(deserializer: D) -> Result<ToolsCallParams, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let mut params = serde_json::Value::deserialize(deserializer)?;
    if let serde_json::Value::Object(fields) = &mut params {
        let arguments = fields.entry("arguments").or_insert(serde_json::Value::Null);
        if arguments.is_null() {
            *arguments = json!({});
        }
        // Mapped here because `#[serde(alias)]` would add the new name to the
        // "expected one of" list in the unknown tool error the old routes
        // return, which they must keep unchanged.
        if fields.get("name").and_then(serde_json::Value::as_str) == Some(LIST_DATA_PRODUCTS) {
            fields.insert("name".to_string(), json!("get_data_products"));
        }
    }
    serde_json::from_value(params).map_err(serde::de::Error::custom)
}

/// The `/api/mcp` name of `get_data_products`.
const LIST_DATA_PRODUCTS: &str = "list_data_products";

impl ToolsCallParams {
    /// The name `endpoint_type` shows for this tool, also used as the
    /// `tool_name` metric label so a route's metric keeps its name whichever
    /// name the client sent.
    fn route_name(&self, endpoint_type: McpEndpointType) -> &'static str {
        match (self, endpoint_type) {
            (ToolsCallParams::GetDataProducts(_), McpEndpointType::Unified) => LIST_DATA_PRODUCTS,
            (ToolsCallParams::GetDataProducts(_), _) => "get_data_products",
            (ToolsCallParams::GetDataProductDetails(_), _) => "get_data_product_details",
            (ToolsCallParams::ReadDataProduct(_), _) => "read_data_product",
            (ToolsCallParams::Query(_), _) => "query",
            (ToolsCallParams::QuerySystemCatalog(_), _) => "query_system_catalog",
        }
    }
}

#[derive(Debug, Deserialize)]
struct GetDataProductDetailsParams {
    name: String,
}

#[derive(Debug, Deserialize)]
struct ReadDataProductParams {
    name: String,
    #[serde(default = "default_read_limit")]
    limit: u32,
    cluster: Option<String>,
}

/// Default row cap for `read_data_product` when the caller omits `limit`.
const DEFAULT_READ_LIMIT: u32 = 500;

fn default_read_limit() -> u32 {
    DEFAULT_READ_LIMIT
}

#[derive(Debug, Deserialize)]
struct QueryParams {
    /// Required on the developer endpoint. The agent and unified endpoints
    /// accept `None` (omitted or JSON null) so products whose cluster discovery
    /// hides stay readable (DEX-71).
    cluster: Option<String>,
    /// Honored on the developer and unified endpoints. The agent endpoint's
    /// dispatch arm drops it, since replica pinning is not part of the agent
    /// surface.
    cluster_replica: Option<String>,
    sql_query: String,
}

impl QueryParams {
    fn developer_placement(&self) -> Result<Placement<'_>, McpRequestError> {
        match (self.cluster.as_deref(), self.cluster_replica.as_deref()) {
            (None, _) => Err(McpRequestError::QueryValidationFailed(
                "cluster is required".to_string(),
            )),
            (Some(cluster), None) => Ok(Placement::Cluster(cluster)),
            (Some(cluster), Some(replica)) => Ok(Placement::Replica { cluster, replica }),
        }
    }

    fn unified_placement(&self) -> Result<Placement<'_>, McpRequestError> {
        match (self.cluster.as_deref(), self.cluster_replica.as_deref()) {
            (None, None) => Ok(Placement::SessionDefault),
            // A lone replica would pin a replica of the session's default
            // cluster.
            (None, Some(_)) => Err(McpRequestError::QueryValidationFailed(
                "cluster_replica requires cluster".to_string(),
            )),
            (Some(cluster), None) => Ok(Placement::Cluster(cluster)),
            (Some(cluster), Some(replica)) => Ok(Placement::Replica { cluster, replica }),
        }
    }
}

/// Where a read runs. Each endpoint builds it under its own rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Placement<'a> {
    SessionDefault,
    Cluster(&'a str),
    /// One replica of `cluster`, e.g. for `EXPLAIN ANALYZE` on a cluster with
    /// more than one replica.
    Replica {
        cluster: &'a str,
        replica: &'a str,
    },
}

impl<'a> Placement<'a> {
    fn cluster_or_default(cluster: Option<&'a str>) -> Self {
        cluster.map_or(Placement::SessionDefault, Placement::Cluster)
    }

    /// The `SET` clause scoping a read to this placement. Names are escaped,
    /// since they are interpolated into SQL string literals.
    fn set_clause(&self) -> Option<String> {
        match self {
            Placement::SessionDefault => None,
            Placement::Cluster(cluster) => {
                Some(format!("SET CLUSTER = {}", escaped_string_literal(cluster)))
            }
            Placement::Replica { cluster, replica } => Some(format!(
                "SET CLUSTER = {}; SET CLUSTER_REPLICA = {}",
                escaped_string_literal(cluster),
                escaped_string_literal(replica),
            )),
        }
    }

    /// Rejects an empty or whitespace-only name, which would otherwise reach
    /// the engine as `SET CLUSTER = ''` and fail there as an opaque execution
    /// error.
    fn validate(&self) -> Result<(), McpRequestError> {
        let names = match self {
            Placement::SessionDefault => [None, None],
            Placement::Cluster(cluster) => [Some(("cluster", *cluster)), None],
            Placement::Replica { cluster, replica } => [
                Some(("cluster", *cluster)),
                Some(("cluster_replica", *replica)),
            ],
        };
        for (field, value) in names.into_iter().flatten() {
            if value.trim().is_empty() {
                return Err(McpRequestError::QueryValidationFailed(format!(
                    "{field} must not be empty or whitespace-only"
                )));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
struct QuerySystemCatalogParams {
    sql_query: String,
}

#[derive(Debug, Serialize)]
struct McpResponse {
    jsonrpc: String,
    /// `None` when the request's id is unknown. MCP ids cannot be `null`.
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<McpResultBody>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<McpError>,
}

impl McpResponse {
    /// A successful JSON-RPC response carrying `result`.
    fn success(id: serde_json::Value, result: McpResultBody) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: Some(id),
            result: Some(result),
            error: None,
        }
    }

    /// A JSON-RPC error response carrying `error`.
    fn error(id: impl Into<Option<serde_json::Value>>, error: McpError) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: id.into(),
            result: None,
            error: Some(error),
        }
    }
}

/// Typed MCP response results.
#[derive(Debug, Serialize)]
#[serde(untagged)]
enum McpResult {
    Initialize(InitializeResult),
    Ping {},
    Discover(DiscoverResult),
    ToolsList(ToolsListResult),
    ToolContent(ToolContentResult),
}

impl McpResult {
    fn into_body(self, protocol: ProtocolVersion, endpoint_type: McpEndpointType) -> McpResultBody {
        let common = protocol.is_modern().then(|| CommonResultFields {
            result_type: "complete",
            cache: self.cache_hints(),
            meta: ResultMeta {
                server_info: server_info(endpoint_type),
            },
        });
        McpResultBody {
            result: self,
            common,
        }
    }

    fn cache_hints(&self) -> Option<CacheHints> {
        match self {
            // `private` so a shared cache never serves it to a caller who
            // cannot authenticate to this environment.
            McpResult::Discover(_) | McpResult::ToolsList(_) => Some(CacheHints {
                ttl_ms: CACHE_TTL_MS,
                cache_scope: "private",
            }),
            McpResult::Initialize(_) | McpResult::Ping {} | McpResult::ToolContent(_) => None,
        }
    }
}

/// How long a client may consider a cacheable result fresh, in milliseconds.
/// Kept short so flag changes reach clients soon.
const CACHE_TTL_MS: u64 = 60_000;

/// A result as sent. `common` is `None` on 2025-11-25, whose results carry
/// neither field.
#[derive(Debug, Serialize)]
struct McpResultBody {
    #[serde(flatten)]
    result: McpResult,
    #[serde(flatten)]
    common: Option<CommonResultFields>,
}

#[derive(Debug, Serialize)]
struct CommonResultFields {
    #[serde(rename = "resultType")]
    result_type: &'static str,
    #[serde(flatten)]
    cache: Option<CacheHints>,
    #[serde(rename = "_meta")]
    meta: ResultMeta,
}

/// Required on cacheable results, such as `tools/list`.
#[derive(Debug, Serialize)]
struct CacheHints {
    #[serde(rename = "ttlMs")]
    ttl_ms: u64,
    #[serde(rename = "cacheScope")]
    cache_scope: &'static str,
}

#[derive(Debug, Serialize)]
struct ResultMeta {
    #[serde(rename = "io.modelcontextprotocol/serverInfo")]
    server_info: ServerInfo,
}

#[derive(Debug, Serialize)]
struct InitializeResult {
    #[serde(rename = "protocolVersion")]
    protocol_version: String,
    capabilities: Capabilities,
    #[serde(rename = "serverInfo")]
    server_info: ServerInfo,
    #[serde(skip_serializing_if = "Option::is_none")]
    instructions: Option<String>,
}

#[derive(Debug, Serialize)]
struct DiscoverResult {
    #[serde(rename = "supportedVersions")]
    supported_versions: [&'static str; 2],
    capabilities: Capabilities,
    #[serde(skip_serializing_if = "Option::is_none")]
    instructions: Option<String>,
}

#[derive(Debug, Serialize)]
struct Capabilities {
    tools: serde_json::Value,
}

#[derive(Debug, Serialize)]
struct ServerInfo {
    name: String,
    version: String,
}

#[derive(Debug, Serialize)]
struct ToolsListResult {
    tools: Vec<ToolDefinition>,
}

#[derive(Debug, Serialize)]
struct ToolDefinition {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    title: Option<String>,
    description: String,
    #[serde(rename = "inputSchema")]
    input_schema: serde_json::Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    annotations: Option<ToolAnnotations>,
}

/// MCP 2025-11-25 tool annotations that describe tool behavior.
/// These hints help clients make trust and safety decisions.
#[derive(Debug, Serialize)]
struct ToolAnnotations {
    #[serde(rename = "readOnlyHint", skip_serializing_if = "Option::is_none")]
    read_only_hint: Option<bool>,
    #[serde(rename = "destructiveHint", skip_serializing_if = "Option::is_none")]
    destructive_hint: Option<bool>,
    #[serde(rename = "idempotentHint", skip_serializing_if = "Option::is_none")]
    idempotent_hint: Option<bool>,
    #[serde(rename = "openWorldHint", skip_serializing_if = "Option::is_none")]
    open_world_hint: Option<bool>,
}

/// Annotations for all MCP tools: read-only, non-destructive, idempotent.
const READ_ONLY_ANNOTATIONS: ToolAnnotations = ToolAnnotations {
    read_only_hint: Some(true),
    destructive_hint: Some(false),
    idempotent_hint: Some(true),
    open_world_hint: Some(false),
};

#[derive(Debug, Serialize)]
struct ToolContentResult {
    content: Vec<ContentBlock>,
    #[serde(rename = "isError")]
    is_error: bool,
}

impl ToolContentResult {
    fn error(err: McpRequestError) -> McpResult {
        McpResult::ToolContent(ToolContentResult {
            content: vec![ContentBlock {
                content_type: "text".to_string(),
                text: err.to_string(),
            }],
            is_error: true,
        })
    }
}

#[derive(Debug, Serialize)]
struct ContentBlock {
    #[serde(rename = "type")]
    content_type: String,
    text: String,
}

/// JSON-RPC 2.0 error codes.
mod error_codes {
    pub const PARSE_ERROR: i32 = -32700;
    pub const INVALID_REQUEST: i32 = -32600;
    pub const METHOD_NOT_FOUND: i32 = -32601;
    pub const INVALID_PARAMS: i32 = -32602;
    pub const INTERNAL_ERROR: i32 = -32603;
    pub const HEADER_MISMATCH: i32 = -32020;
}

#[derive(Debug, Serialize)]
struct McpError {
    code: i32,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<serde_json::Value>,
}

impl From<McpRequestError> for McpError {
    fn from(err: McpRequestError) -> Self {
        McpError {
            code: err.error_code(),
            message: err.to_string(),
            data: Some(json!({
                "error_type": err.error_type(),
            })),
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum McpEndpointType {
    Agent,
    Developer,
    Unified,
}

impl McpEndpointType {
    /// Static label for metrics. Avoids per-request allocation that would
    /// come from going through `Display`.
    fn as_label(self) -> &'static str {
        match self {
            McpEndpointType::Agent => "agent",
            McpEndpointType::Developer => "developer",
            McpEndpointType::Unified => "unified",
        }
    }
}

impl std::fmt::Display for McpEndpointType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_label())
    }
}

/// MCP 2025-11-25 requires servers to return 405 for GET requests
/// on endpoints that only support POST.
pub async fn handle_mcp_method_not_allowed() -> impl IntoResponse {
    StatusCode::METHOD_NOT_ALLOWED
}

/// Agent endpoint: exposes user data products.
pub async fn handle_mcp_agent(
    headers: HeaderMap,
    Extension(allowed_origins): Extension<Arc<Vec<HeaderValue>>>,
    Extension(metrics): Extension<McpMetrics>,
    client: AuthedClient,
    body: Bytes,
) -> axum::response::Response {
    if let Some(resp) = validate_origin(&headers, &allowed_origins) {
        return resp;
    }
    handle_mcp_request(
        client,
        parse_mcp_request(&headers, &body),
        McpHeaders::from_map(&headers),
        body,
        McpEndpointType::Agent,
        metrics,
    )
    .await
    .into_response()
}

/// Developer endpoint: exposes system catalog (mz_*) only.
pub async fn handle_mcp_developer(
    headers: HeaderMap,
    Extension(allowed_origins): Extension<Arc<Vec<HeaderValue>>>,
    Extension(metrics): Extension<McpMetrics>,
    client: AuthedClient,
    body: Bytes,
) -> axum::response::Response {
    if let Some(resp) = validate_origin(&headers, &allowed_origins) {
        return resp;
    }
    handle_mcp_request(
        client,
        parse_mcp_request(&headers, &body),
        McpHeaders::from_map(&headers),
        body,
        McpEndpointType::Developer,
        metrics,
    )
    .await
    .into_response()
}

/// Unified endpoint at `/api/mcp`.
pub async fn handle_mcp_unified(
    headers: HeaderMap,
    Extension(allowed_origins): Extension<Arc<Vec<HeaderValue>>>,
    Extension(metrics): Extension<McpMetrics>,
    client: AuthedClient,
    body: Bytes,
) -> axum::response::Response {
    if let Some(resp) = validate_origin(&headers, &allowed_origins) {
        return resp;
    }
    handle_mcp_request(
        client,
        parse_mcp_request(&headers, &body),
        McpHeaders::from_map(&headers),
        body,
        McpEndpointType::Unified,
        metrics,
    )
    .await
    .into_response()
}

/// Parses a request body the way axum's `Json` extractor does, so every
/// rejection keeps its status and text. The one exception: an unknown method
/// that carries `params` becomes `McpMethod::Unknown` instead of a 422 (see
/// [`as_unknown_method`]). The body arrives through `Bytes`, so the route's
/// `DefaultBodyLimit` still applies.
fn parse_mcp_request(headers: &HeaderMap, body: &[u8]) -> Result<McpRequest, JsonRejection> {
    if !is_json_content_type(headers) {
        return Err(MissingJsonContentType::default().into());
    }
    match Json::<McpRequest>::from_bytes(body) {
        Ok(Json(request)) => Ok(request),
        Err(JsonRejection::JsonDataError(rejection)) => {
            as_unknown_method(body).ok_or_else(|| rejection.into())
        }
        Err(rejection) => Err(rejection),
    }
}

/// The `Content-Type` check axum's `Json` extractor runs before parsing.
fn is_json_content_type(headers: &HeaderMap) -> bool {
    let Some(mime) = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<mime::Mime>().ok())
    else {
        return false;
    };
    mime.type_() == "application"
        && (mime.subtype() == "json" || mime.suffix().is_some_and(|name| name == "json"))
}

/// The request `body` would produce if `McpMethod::Unknown` accepted `params`,
/// or `None` when its method is one we know, whose parse error must stand.
///
/// `#[serde(other)]` only matches a unit variant, so an unknown method with
/// `params` fails the whole body. Every 2026-07-28 client sends `params`.
fn as_unknown_method(body: &[u8]) -> Option<McpRequest> {
    #[derive(Deserialize)]
    struct Envelope {
        jsonrpc: String,
        #[serde(default, deserialize_with = "present_id")]
        id: Option<serde_json::Value>,
        method: String,
    }
    let envelope: Envelope = serde_json::from_slice(body).ok()?;
    // Without `params`, a known method either parses to its own variant or
    // fails on its missing params. Only an unknown one parses to `Unknown`.
    let method: McpMethod = serde_json::from_value(json!({ "method": envelope.method })).ok()?;
    matches!(method, McpMethod::Unknown).then(|| McpRequest {
        jsonrpc: envelope.jsonrpc,
        id: envelope.id,
        method,
    })
}

/// Validates the Origin header against the CORS allowlist to prevent DNS
/// rebinding attacks (MCP spec 2025-11-25). Returns Some(403) if Origin is
/// present but not on the allowlist. Returns None if absent (non-browser
/// client) or allowed.
///
/// Note: this server-side check is required in addition to the CorsLayer.
/// CorsLayer only controls response headers and can be bypassed when the
/// attacker arranges same-origin DNS rebinding (no preflight fires).
fn validate_origin(
    headers: &HeaderMap,
    allowed: &[HeaderValue],
) -> Option<axum::response::Response> {
    let origin = headers.get(http::header::ORIGIN)?;
    if mz_http_util::origin_is_allowed(origin, allowed) {
        return None;
    }
    warn!(
        origin = ?origin,
        "MCP request rejected: origin not in allowlist",
    );
    Some(StatusCode::FORBIDDEN.into_response())
}

async fn handle_mcp_request(
    mut client: AuthedClient,
    request: Result<McpRequest, JsonRejection>,
    mcp_headers: McpHeaders,
    body: Bytes,
    endpoint_type: McpEndpointType,
    metrics: McpMetrics,
) -> impl IntoResponse {
    let protocol = ProtocolVersion::select(&mcp_headers.protocol_version);
    // Only a 2026-07-28 request gets a JSON-RPC answer for a body that is not
    // JSON or not a request. Every other request gets axum's rejection.
    let request =
        match request {
            Err(
                rejection @ (JsonRejection::JsonDataError(_) | JsonRejection::JsonSyntaxError(_)),
            ) if protocol.is_modern() => Err(rejection),
            Err(rejection) => return rejection.into_response(),
            Ok(request) => Ok(request),
        };
    let endpoint_label = endpoint_type.as_label();
    let method_label = match &request {
        Ok(request) => request.method.to_string(),
        Err(_) => "invalid".to_string(),
    };
    let record_request =
        |status: McpCallStatus| metrics.record_request(endpoint_label, &method_label, status);

    // Check the per-endpoint feature flag via a catalog snapshot, similar to peek_sequencing.rs.
    // The configured `MCP_REQUEST_TIMEOUT` lives in the snapshot we are about
    // to fetch, so bound this phase with the compiled-in default. Without it a
    // stalled snapshot would hang the request past any configured timeout.
    let catalog = match tokio::time::timeout(
        *MCP_REQUEST_TIMEOUT.default(),
        client.client.catalog_snapshot("mcp"),
    )
    .await
    {
        Ok(catalog) => catalog,
        Err(_elapsed) => {
            warn!(endpoint = %endpoint_type, "MCP catalog snapshot timed out");
            record_request(McpCallStatus::Timeout);
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
    };
    let dyncfgs = catalog.system_config().dyncfgs();
    let enabled = match endpoint_type {
        McpEndpointType::Agent => ENABLE_MCP_AGENT.get(dyncfgs),
        McpEndpointType::Developer => ENABLE_MCP_DEVELOPER.get(dyncfgs),
        McpEndpointType::Unified => ENABLE_MCP_UNIFIED.get(dyncfgs),
    };
    if !enabled {
        debug!(endpoint = %endpoint_type, "MCP endpoint disabled by feature flag");
        record_request(McpCallStatus::EndpointDisabled);
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }

    // Per-endpoint feature flag for the `query` tool. Agent and developer have
    // independent rollouts; collapsing to one bool keeps the downstream
    // signatures unchanged since each handler invocation is already bound to a
    // single endpoint.
    let query_tool_enabled = match endpoint_type {
        McpEndpointType::Agent => ENABLE_MCP_AGENT_QUERY_TOOL.get(dyncfgs),
        McpEndpointType::Developer => ENABLE_MCP_DEVELOPER_QUERY_TOOL.get(dyncfgs),
        // `query` is one of the route's three tools. `enable_mcp_unified`
        // gates the whole route.
        McpEndpointType::Unified => true,
    };
    // Only the agent route has `read_data_product`.
    let read_data_product_tool_enabled = match endpoint_type {
        McpEndpointType::Agent => ENABLE_MCP_AGENT_READ_DATA_PRODUCT_TOOL.get(dyncfgs),
        McpEndpointType::Developer | McpEndpointType::Unified => false,
    };
    let max_response_size = MCP_MAX_RESPONSE_SIZE.get(dyncfgs);
    let request_timeout = MCP_REQUEST_TIMEOUT.get(dyncfgs);

    let request = match request {
        Ok(request) => request,
        Err(rejection) => {
            return answer_parse_failure(rejection, &body, &mcp_headers, &record_request);
        }
    };

    // Tag MCP-originated sessions so they're distinguishable in
    // mz_session_history / mz_statement_execution_history. set_default lets a
    // caller still override via `?options={"application_name":"..."}`
    let app_name = match endpoint_type {
        McpEndpointType::Agent => "mz_mcp_agents",
        McpEndpointType::Developer => "mz_mcp_developer",
        McpEndpointType::Unified => "mz_mcp",
    };
    client
        .client
        .session()
        .vars_mut()
        .set_default(APPLICATION_NAME.name(), VarInput::Flat(app_name))
        .expect("application_name is a known session var");

    let user = client.client.session().user().name.clone();
    let is_notification = request.id.is_none();

    debug!(
        method = %request.method,
        endpoint = %endpoint_type,
        user = %user,
        is_notification = is_notification,
        ?protocol,
        "MCP request received"
    );

    // No `id` means no reply, which the transport answers 202. SDK clients take
    // any other status as a response to parse and close on the empty body.
    if is_notification {
        // 2026-07-28 refuses a notification it cannot accept with a 400.
        let refusal = if !protocol.is_modern() {
            None
        } else if request.jsonrpc != JSONRPC_VERSION {
            Some(McpRequestError::InvalidRequest(
                "not a JSON-RPC 2.0 request".into(),
            ))
        } else if RawRequest::parse(&body)
            .and_then(|raw| raw.params)
            .is_some_and(|params| !params.is_object())
        {
            Some(McpRequestError::InvalidParams(
                "params must be an object".into(),
            ))
        } else {
            None
        };
        if let Some(err) = refusal {
            record_request(McpCallStatus::Error(err.error_type()));
            let response = McpResponse::error(None, err.into());
            return (StatusCode::BAD_REQUEST, Json(response)).into_response();
        }
        debug!(method = %request.method, "Received notification (no response will be sent)");
        record_request(McpCallStatus::Ok);
        return StatusCode::ACCEPTED.into_response();
    }

    if !request.id.as_ref().is_some_and(is_valid_request_id) {
        let err = invalid_id();
        record_request(McpCallStatus::Error(err.error_type()));
        let status = if protocol.is_modern() {
            StatusCode::BAD_REQUEST
        } else {
            StatusCode::OK
        };
        return (status, Json(McpResponse::error(None, err.into()))).into_response();
    }

    let request_id = request.id.clone().unwrap_or(serde_json::Value::Null);
    let is_tools_call = matches!(request.method, McpMethod::ToolsCall(_));

    // The transport leaves header rules for notification POSTs undefined, so
    // only requests are checked. A failed check is transport validation, so it
    // gets a 400 even where its JSON-RPC code is -32602.
    if protocol.is_modern() {
        let raw = RawRequest::parse(&body).unwrap_or_default();
        if let Err(err) = check_modern_request(&mcp_headers, &raw) {
            record_request(McpCallStatus::Error(err.error_type()));
            let response = McpResponse::error(request_id, err.into());
            return (StatusCode::BAD_REQUEST, Json(response)).into_response();
        }
    }

    // Spawn task for fault isolation, with a timeout safety net.
    // `abort_on_drop` propagates the timeout to the task itself; without
    // it the task orphans and the SQL query keeps running in the
    // background after the client gives up (see database-issues#9947).
    let metrics_inner = metrics.clone();
    let result = tokio::time::timeout(
        request_timeout,
        mz_ore::task::spawn(|| "mcp_request", async move {
            handle_mcp_request_inner(
                &mut client,
                request,
                protocol,
                endpoint_type,
                query_tool_enabled,
                read_data_product_tool_enabled,
                max_response_size,
                metrics_inner,
            )
            .await
        })
        .abort_on_drop(),
    )
    .await;

    let (response, status_label): (McpResponse, McpCallStatus) = match result {
        Ok(inner) => inner,
        Err(_elapsed) => {
            warn!(
                endpoint = %endpoint_type,
                timeout = ?request_timeout,
                "MCP request timed out",
            );
            let err = McpRequestError::QueryExecutionFailed(format!(
                "Request timed out after {} seconds.",
                request_timeout.as_secs(),
            ));
            let response = if is_tools_call {
                McpResponse::success(
                    request_id,
                    ToolContentResult::error(err).into_body(protocol, endpoint_type),
                )
            } else {
                McpResponse::error(request_id, err.into())
            };
            (response, McpCallStatus::Timeout)
        }
    };

    record_request(status_label);
    // 2026-07-28 answers a method it does not define with 404.
    let status = match &response.error {
        Some(error) if protocol.is_modern() && error.code == error_codes::METHOD_NOT_FOUND => {
            StatusCode::NOT_FOUND
        }
        _ => StatusCode::OK,
    };
    // Always a single JSON object. The transport lets the server answer with
    // JSON or an SSE stream, and we never stream, so `Accept` is not checked.
    (status, Json(response)).into_response()
}

/// Answers a 2026-07-28 request whose body did not parse, in JSON-RPC. One that
/// passes [`check_modern_request`] gets 404 for a method 2026-07-28 does not
/// define, and `-32602` otherwise. Other rejections keep axum's response.
fn answer_parse_failure(
    rejection: JsonRejection,
    body: &[u8],
    headers: &McpHeaders,
    record_request: &dyn Fn(McpCallStatus),
) -> axum::response::Response {
    let raw = RawRequest::parse(body).unwrap_or_default();
    let (status, err) = match rejection {
        JsonRejection::JsonSyntaxError(rejection) => (
            StatusCode::BAD_REQUEST,
            McpRequestError::ParseError(rejection.body_text()),
        ),
        JsonRejection::JsonDataError(_)
            if raw.id.as_ref().is_some_and(|id| !is_valid_request_id(id)) =>
        {
            (StatusCode::BAD_REQUEST, invalid_id())
        }
        JsonRejection::JsonDataError(rejection) => {
            let message = rejection.body_text();
            match (raw.id.is_some(), check_modern_request(headers, &raw)) {
                (_, Err(err @ McpRequestError::InvalidRequest(_))) => {
                    (StatusCode::BAD_REQUEST, err)
                }
                // A notification has no reply, so one that cannot be accepted gets
                // a 400. Header rules do not apply to it.
                (false, _) => (
                    StatusCode::BAD_REQUEST,
                    McpRequestError::InvalidParams(message),
                ),
                (true, Err(err)) => (StatusCode::BAD_REQUEST, err),
                (true, Ok(())) if raw.method() == Some("initialize") => (
                    StatusCode::NOT_FOUND,
                    McpRequestError::MethodNotFound("unknown method".to_string()),
                ),
                (true, Ok(())) => (StatusCode::OK, McpRequestError::InvalidParams(message)),
            }
        }
        rejection => return rejection.into_response(),
    };
    record_request(McpCallStatus::Error(err.error_type()));
    let id = raw.id.filter(is_valid_request_id);
    (status, Json(McpResponse::error(id, err.into()))).into_response()
}

async fn handle_mcp_request_inner(
    client: &mut AuthedClient,
    request: McpRequest,
    protocol: ProtocolVersion,
    endpoint_type: McpEndpointType,
    query_tool_enabled: bool,
    read_data_product_tool_enabled: bool,
    max_response_size: usize,
    metrics: McpMetrics,
) -> (McpResponse, McpCallStatus) {
    // Extract request ID (guaranteed to be Some since notifications are filtered earlier)
    let request_id = request.id.clone().unwrap_or(serde_json::Value::Null);

    let result = handle_mcp_method(
        client,
        &request,
        protocol,
        endpoint_type,
        query_tool_enabled,
        read_data_product_tool_enabled,
        max_response_size,
        &metrics,
    )
    .await;

    let status_label = call_status(&result);

    let response = match result {
        Ok(result_value) => {
            McpResponse::success(request_id, result_value.into_body(protocol, endpoint_type))
        }
        Err(e) => {
            if !matches!(
                e,
                McpRequestError::MethodNotFound(_) | McpRequestError::InvalidJsonRpcVersion
            ) {
                warn!(error = %e, method = %request.method, "MCP method execution failed");
            }
            if matches!(request.method, McpMethod::ToolsCall(_)) && e.is_tool_error() {
                McpResponse::success(
                    request_id,
                    ToolContentResult::error(e).into_body(protocol, endpoint_type),
                )
            } else {
                McpResponse::error(request_id, e.into())
            }
        }
    };

    (response, status_label)
}

async fn handle_mcp_method(
    client: &mut AuthedClient,
    request: &McpRequest,
    protocol: ProtocolVersion,
    endpoint_type: McpEndpointType,
    query_tool_enabled: bool,
    read_data_product_tool_enabled: bool,
    max_response_size: usize,
    metrics: &McpMetrics,
) -> Result<McpResult, McpRequestError> {
    if request.jsonrpc != JSONRPC_VERSION {
        return Err(McpRequestError::InvalidJsonRpcVersion);
    }

    match &request.method {
        // 2026-07-28 removed the handshake.
        McpMethod::Initialize(_) if !protocol.is_modern() => {
            debug!(endpoint = %endpoint_type, "Processing initialize");
            handle_initialize(
                endpoint_type,
                query_tool_enabled,
                read_data_product_tool_enabled,
            )
        }
        McpMethod::Ping(_) if !protocol.is_modern() => Ok(McpResult::Ping {}),
        McpMethod::ToolsList(params) => {
            debug!(endpoint = %endpoint_type, "Processing tools/list");
            if protocol.is_modern()
                && params
                    .as_ref()
                    .is_some_and(|params| params.cursor.is_some())
            {
                return Err(McpRequestError::InvalidParams("invalid cursor".into()));
            }
            handle_tools_list(
                endpoint_type,
                query_tool_enabled,
                read_data_product_tool_enabled,
                max_response_size,
            )
        }
        McpMethod::ToolsCall(params) => {
            debug!(tool = params.route_name(endpoint_type), endpoint = %endpoint_type, "Processing tools/call");
            handle_tools_call(
                client,
                params,
                endpoint_type,
                query_tool_enabled,
                read_data_product_tool_enabled,
                max_response_size,
                metrics,
            )
            .await
        }
        // Dual-era clients probe with `server/discover` and fall back to
        // `initialize` when 2025-11-25 answers it with a not found error.
        McpMethod::ServerDiscover(_) if protocol.is_modern() => {
            debug!(endpoint = %endpoint_type, "Processing server/discover");
            handle_discover(
                endpoint_type,
                query_tool_enabled,
                read_data_product_tool_enabled,
            )
        }
        McpMethod::Initialize(_)
        | McpMethod::ServerDiscover(_)
        | McpMethod::Ping(_)
        | McpMethod::NotificationsInitialized(_)
        | McpMethod::Unknown => Err(McpRequestError::MethodNotFound(
            "unknown method".to_string(),
        )),
    }
}

/// Instructions returned by `initialize` and `server/discover` for each
/// endpoint type.
/// These guide the AI agent on how to use the server correctly.
fn endpoint_instructions(
    endpoint_type: McpEndpointType,
    query_tool_enabled: bool,
    read_data_product_tool_enabled: bool,
) -> Option<String> {
    match endpoint_type {
        // `/api/mcp` serves its three tools whatever the agent and developer
        // tool flags say, so its text names all three.
        McpEndpointType::Unified => Some(UNIFIED_INSTRUCTIONS.to_string()),
        McpEndpointType::Agent => {
            // Only reference tools that are actually exposed by tools/list.
            // Both flags off is a valid config where the agent can only
            // discover products, not read them. Say so instead of pointing at
            // a hidden tool.
            let read_paragraph = match (read_data_product_tool_enabled, query_tool_enabled) {
                (true, _) => {
                    "`read_data_product` automatically routes the \
                     read to the cluster recorded in the data product catalog so indexes are used; \
                     you only need to set the `cluster` parameter if you intentionally want the \
                     read to run on a different cluster (e.g. one with larger or more replicas). \
                     A null `cluster` in discovery means your role lacks USAGE on the object's \
                     index/compute cluster; `read_data_product` without an override then reads on \
                     your session's default cluster (safe: only materialized views appear this way, \
                     and they serve from persist). "
                }
                (false, true) => {
                    "Use the `query` tool to read data products, passing the cluster from \
                     `get_data_product_details` so indexed reads hit the arrangement. If \
                     `get_data_product_details` returns a null `cluster`, your role lacks USAGE on \
                     the object's index/compute cluster; omit `cluster` from the `query` call so it \
                     runs on your session's default cluster, and if that fails, pass any cluster \
                     your role can use (the read works without the index arrangement). "
                }
                (false, false) => {
                    "This server is configured for discovery only: no read tool is exposed. \
                     Use `get_data_products` and `get_data_product_details` to inspect what \
                     is available. "
                }
            };
            Some(format!(
                "You have access to Materialize data products via MCP. \
                 Prefer indexed objects (served from memory) over unindexed materialized views \
                 (read from persistent storage). {read_paragraph}\
                 `get_data_product_details` returns a `hydration` object with `hydrated`, \
                 `replica_count`, and `hydrated_replica_count` fields. Reads never return \
                 partial data: a read against a not-yet-hydrated product blocks until the \
                 dataflow catches up, and may hit the request timeout. Check `hydrated` \
                 before reading: if it is false and `replica_count` is greater than 0, the \
                 dataflow is still warming up, so wait and retry; if `replica_count` is 0 the \
                 cluster has no replicas and the read cannot make progress until one is added.",
            ))
        }
        McpEndpointType::Developer => {
            // Only advertise the `query` tool when it is actually exposed:
            // otherwise the instructions would point agents at a tool that
            // tools/list does not list.
            let query_tool_line = if query_tool_enabled {
                "- query: read-only SELECT/SHOW/EXPLAIN that can also reach user objects on a named cluster. Use this for EXPLAIN ANALYZE and for inspecting user objects directly.\n"
            } else {
                ""
            };
            // Same reasoning for the introspection rule: only route to the
            // `query` tool when it is exposed, otherwise say that
            // cluster-targeted introspection is unavailable here.
            let introspection_rule = if query_tool_enabled {
                "- mz_introspection relations (for example mz_dataflow_arrangement_sizes) are cluster-scoped and query_system_catalog answers about the session's default cluster: read them only through the query tool with its cluster argument (and cluster_replica on a multi-replica cluster), never through query_system_catalog"
            } else {
                "- mz_introspection relations (for example mz_dataflow_arrangement_sizes) are cluster-scoped and query_system_catalog answers about the session's default cluster only; cluster-targeted introspection is unavailable on this server (the query tool is disabled), so say so rather than reporting another cluster's numbers"
            };
            Some(format!(
                "You are connected to the Materialize developer MCP server for troubleshooting and observability.\n\n\
                 Tools:\n\
                 - query_system_catalog: read-only SELECT/SHOW/EXPLAIN restricted to system catalog tables (mz_*, pg_catalog, information_schema). No cluster argument; prefer this for most catalog lookups.\n\
                 {query_tool_line}\n\
                 IMPORTANT: Before writing queries, discover table schemas using the mz_ontology tables:\n\
                 - mz_internal.mz_ontology_entity_types: what catalog entities exist and which tables they map to\n\
                 - mz_internal.mz_ontology_link_types: relationships between entities (foreign keys, metrics, etc.)\n\
                 - mz_internal.mz_ontology_properties: column names, types, and descriptions for each entity\n\
                 - mz_internal.mz_ontology_semantic_types: typed ID domains (CatalogItemId, ReplicaId, etc.)\n\n\
                 Use these to find the correct tables, join paths, and column names instead of guessing.\n\n\
                 Key rules:\n\
                 - mz_source_statuses and mz_sink_statuses use `last_status_change_at` (NOT `updated_at`)\n\
                 - mz_cluster_replica_utilization only has `replica_id` — JOIN with mz_cluster_replicas and mz_clusters to get names\n\
                 {introspection_rule}\n\
                 - mz_dataflow_arrangement_sizes.id and mz_dataflows.id are dataflow ids (uint8), not catalog ids: do not JOIN them to mz_catalog.mz_objects.id (text); join through mz_introspection.mz_compute_exports (dataflow_id to export_id) instead, or match the name column, which reads Dataflow: <database>.<schema>.<object>\n\
                 - Use SHOW COLUMNS FROM <table> to verify column names if unsure",
            ))
        }
    }
}

const UNIFIED_INSTRUCTIONS: &str = "\
You are connected to the Materialize MCP server. It reads data products and the system catalog.

Tools:
- list_data_products: the data products your role can read. Start here.
- get_data_product_details: one data product's columns and how to read it.
- query: read-only SELECT, SHOW, or EXPLAIN against anything your role can read, data products and system catalog alike.

Reading data products:
- Pass `read.cluster` from get_data_product_details to query. It is the cluster where the read uses an index.
- A null `read.cluster` means the read uses a materialized view's stored results. Omit `cluster`.
- Check `read.hydration` before reading. Reads never return partial data: a read of a product that is not hydrated blocks until the dataflow catches up, and may hit the request timeout. If `hydrated` is false and `replica_count` is greater than 0, wait and retry. If `replica_count` is 0, the cluster has no replicas and the read cannot make progress until one is added.
- `read.faster_read_available` means an index on the product exists on a cluster your role cannot use. If reads are slow, an admin can grant access to it.

System catalog:
- Write system object names with their schema, for example mz_internal.mz_source_statuses. query does not add the system schemas to the search path.
- Before writing catalog queries, find tables, columns, and join paths in mz_internal.mz_ontology_entity_types, mz_internal.mz_ontology_link_types, mz_internal.mz_ontology_properties, and mz_internal.mz_ontology_semantic_types.
- mz_introspection relations (for example mz_introspection.mz_dataflow_arrangement_sizes) are cluster-scoped: query them with `cluster` set, and `cluster_replica` on a cluster with more than one replica.
- mz_internal.mz_source_statuses and mz_internal.mz_sink_statuses use `last_status_change_at`, not `updated_at`.
- mz_internal.mz_cluster_replica_utilization only has `replica_id`: join mz_catalog.mz_cluster_replicas and mz_catalog.mz_clusters for names.
- mz_introspection.mz_dataflow_arrangement_sizes.id and mz_introspection.mz_dataflows.id are dataflow ids (uint8), not catalog ids: join through mz_introspection.mz_compute_exports (dataflow_id to export_id), or match the name column, which reads Dataflow: <database>.<schema>.<object>.";

fn server_info(endpoint_type: McpEndpointType) -> ServerInfo {
    let name = match endpoint_type {
        McpEndpointType::Unified => "materialize-mcp".to_string(),
        other => format!("materialize-mcp-{other}"),
    };
    ServerInfo {
        name,
        version: env!("CARGO_PKG_VERSION").to_string(),
    }
}

fn handle_initialize(
    endpoint_type: McpEndpointType,
    query_tool_enabled: bool,
    read_data_product_tool_enabled: bool,
) -> Result<McpResult, McpRequestError> {
    Ok(McpResult::Initialize(InitializeResult {
        protocol_version: MCP_PROTOCOL_VERSION.to_string(),
        capabilities: Capabilities { tools: json!({}) },
        server_info: server_info(endpoint_type),
        instructions: endpoint_instructions(
            endpoint_type,
            query_tool_enabled,
            read_data_product_tool_enabled,
        ),
    }))
}

fn handle_discover(
    endpoint_type: McpEndpointType,
    query_tool_enabled: bool,
    read_data_product_tool_enabled: bool,
) -> Result<McpResult, McpRequestError> {
    Ok(McpResult::Discover(DiscoverResult {
        supported_versions: [
            ProtocolVersion::V2026_07_28.as_str(),
            ProtocolVersion::V2025_11_25.as_str(),
        ],
        capabilities: Capabilities { tools: json!({}) },
        instructions: endpoint_instructions(
            endpoint_type,
            query_tool_enabled,
            read_data_product_tool_enabled,
        ),
    }))
}

const DATA_PRODUCTS_DESCRIPTION: &str = "Discover all available real-time data views (data products) that represent business entities like customers, orders, products, etc. Each data product provides fresh, queryable data with defined schemas. Use this first to see what data is available before querying specific information.";

const UNIFIED_DATA_PRODUCT_DETAILS_DESCRIPTION: &str = "Get one data product's columns and how to read it. `read.cluster` is the cluster to pass to `query`, one your role can use with an index on the product. A null `read.cluster` means the read uses a materialized view's stored results: omit `cluster`. The server picks a hydrated read first, and at equal readiness an index over stored results. `read.uses_index` says whether the read is served from an index, and `read.index_keys` lists each index's key columns. `read.hydration` (`{hydrated, replica_count, hydrated_replica_count}`) describes that read. Reads never return partial data: if `hydrated` is false and `replica_count` is greater than 0, wait and retry. If `replica_count` is 0, the read cannot make progress until a replica is added. `read.faster_read_available` is true when an index on the product exists on a cluster your role cannot use.";

const DATA_PRODUCT_DETAILS_DESCRIPTION: &str = "Get the complete schema and structure of a specific data product, plus a `hydration` object reporting whether the dataflow is ready across the cluster's replicas (`{hydrated, replica_count, hydrated_replica_count}`). This shows you exactly what fields are available, their types, and what data you can query. Reads never return partial data, so check `hydration` before reading: if `hydrated` is false and `replica_count` is greater than 0 the dataflow is still warming up (a read would block until it catches up, possibly hitting the request timeout), so wait and retry; if `replica_count` is 0 the cluster has no replicas and the read cannot make progress until one is added.";

fn handle_tools_list(
    endpoint_type: McpEndpointType,
    query_tool_enabled: bool,
    read_data_product_tool_enabled: bool,
    max_response_size: usize,
) -> Result<McpResult, McpRequestError> {
    let size_hint = format!("Response limit: {max_response_size} bytes.");

    let tools = match endpoint_type {
        McpEndpointType::Agent => {
            let mut tools = vec![
                ToolDefinition {
                    name: "get_data_products".to_string(),
                    title: Some("List Data Products".to_string()),
                    description: DATA_PRODUCTS_DESCRIPTION.to_string(),
                    input_schema: json!({
                        "type": "object",
                        "properties": {},
                        "required": []
                    }),
                    annotations: Some(READ_ONLY_ANNOTATIONS),
                },
                ToolDefinition {
                    name: "get_data_product_details".to_string(),
                    title: Some("Get Data Product Details".to_string()),
                    description: DATA_PRODUCT_DETAILS_DESCRIPTION.to_string(),
                    input_schema: json!({
                        "type": "object",
                        "properties": {
                            "name": {
                                "type": "string",
                                "description": "Exact name of the data product from get_data_products() list"
                            }
                        },
                        "required": ["name"]
                    }),
                    annotations: Some(READ_ONLY_ANNOTATIONS),
                },
            ];
            if read_data_product_tool_enabled {
                tools.push(ToolDefinition {
                    name: "read_data_product".to_string(),
                    title: Some("Read Data Product".to_string()),
                    description: format!("Read rows from a specific data product. Returns up to `limit` rows (default {DEFAULT_READ_LIMIT}). The data product must exist in the catalog (use get_data_products() to discover available products). Use this to retrieve actual data from a known data product. {size_hint}"),
                    input_schema: json!({
                        "type": "object",
                        "properties": {
                            "name": {
                                "type": "string",
                                "description": "Exact fully-qualified name of the data product (e.g. '\"materialize\".\"schema\".\"view_name\"')"
                            },
                            "limit": {
                                "type": "integer",
                                "description": format!("Maximum number of rows to return (default {DEFAULT_READ_LIMIT})"),
                                "default": DEFAULT_READ_LIMIT
                            },
                            "cluster": {
                                "type": "string",
                                "description": "Optional override. By default, the read runs on the cluster recorded in the data product catalog (where the index or materialized view dataflow lives), so indexed reads actually hit their arrangement. A null `cluster` in discovery means your role lacks USAGE on the object's index/compute cluster; without an override, the read then runs on your session's default cluster (safe: only materialized views appear this way, and they serve from persist). Set this only to intentionally run the same read on a different cluster — e.g. one with more or larger replicas, or to compare cost/latency."
                            }
                        },
                        "required": ["name"]
                    }),
                    annotations: Some(READ_ONLY_ANNOTATIONS),
                });
            }
            if query_tool_enabled {
                tools.push(ToolDefinition {
                    name: "query".to_string(),
                    title: Some("Query Data Products".to_string()),
                    description: format!("Execute SQL queries against real-time data products to retrieve current business information. Use standard PostgreSQL syntax. You can JOIN multiple data products together, but ONLY if they are all hosted on the same cluster. Pass the cluster from the data product details so indexed reads hit the arrangement. If the data product's cluster is null, omit it. This provides fresh, up-to-date results from materialized views. {size_hint}"),
                    input_schema: json!({
                        "type": "object",
                        "properties": {
                            "cluster": {
                                "type": "string",
                                "description": "Exact cluster name from the data product details. Omit it when the data product's cluster is null, which means your role lacks USAGE on that cluster: the query then runs on your session's default cluster, without the index arrangement. If that fails, pass any cluster your role can use."
                            },
                            "sql_query": {
                                "type": "string",
                                "description": "PostgreSQL-compatible SELECT statement to retrieve data. Use the fully qualified data product name exactly as provided (with double quotes). You can JOIN multiple data products, but only those on the same cluster."
                            }
                        },
                        "required": ["sql_query"]
                    }),
                    annotations: Some(READ_ONLY_ANNOTATIONS),
                });
            }
            tools
        }
        McpEndpointType::Unified => vec![
            ToolDefinition {
                name: LIST_DATA_PRODUCTS.to_string(),
                title: Some("List Data Products".to_string()),
                description: DATA_PRODUCTS_DESCRIPTION.to_string(),
                input_schema: json!({
                    "type": "object",
                    "properties": {},
                    "required": []
                }),
                annotations: Some(READ_ONLY_ANNOTATIONS),
            },
            ToolDefinition {
                name: "get_data_product_details".to_string(),
                title: Some("Get Data Product Details".to_string()),
                description: UNIFIED_DATA_PRODUCT_DETAILS_DESCRIPTION.to_string(),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "name": {
                            "type": "string",
                            "description": "Exact name of the data product from list_data_products() list"
                        }
                    },
                    "required": ["name"]
                }),
                annotations: Some(READ_ONLY_ANNOTATIONS),
            },
            ToolDefinition {
                name: "query".to_string(),
                title: Some("Query".to_string()),
                description: format!(
                    "Execute a read-only SQL query (SELECT, SHOW, or EXPLAIN) against any object the role can access, including data products and the system catalog. Pass the cluster from the data product details so indexed reads hit the arrangement. Omit `cluster` to run on your session's default cluster, for example when the data product's cluster is null. Write system object names in full, such as `mz_catalog.mz_clusters`. {size_hint}",
                ),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "cluster": {
                            "type": "string",
                            "description": "Exact cluster name the query should run on, such as the cluster from the data product details. Omit it to run on your session's default cluster. EXPLAIN ANALYZE needs a cluster."
                        },
                        "cluster_replica": {
                            "type": "string",
                            "description": "Optional replica name (e.g. 'r1') to target one replica of `cluster`. Requires `cluster`. Required for EXPLAIN ANALYZE on clusters with more than one replica. Find replica names in mz_catalog.mz_cluster_replicas."
                        },
                        "sql_query": {
                            "type": "string",
                            "description": "PostgreSQL-compatible SELECT, SHOW, or EXPLAIN statement. Use the fully qualified data product name exactly as provided (with double quotes). Multi-statement queries are rejected."
                        }
                    },
                    "required": ["sql_query"]
                }),
                annotations: Some(READ_ONLY_ANNOTATIONS),
            },
        ],
        McpEndpointType::Developer => {
            let mut tools = vec![ToolDefinition {
                name: "query_system_catalog".to_string(),
                title: Some("Query System Catalog".to_string()),
                description: concat!(
                    "Query Materialize system catalog tables for troubleshooting and observability. ",
                    "Only mz_*, pg_catalog, and information_schema tables are accessible. ",
                    "Use the mz_internal.mz_ontology_* tables to discover tables, columns, and join paths before writing queries.",
                ).to_owned() + &format!(" {size_hint}"),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "sql_query": {
                            "type": "string",
                            "description": "PostgreSQL-compatible SELECT, SHOW, or EXPLAIN query referencing mz_*, pg_catalog, or information_schema tables"
                        }
                    },
                    "required": ["sql_query"]
                }),
                annotations: Some(READ_ONLY_ANNOTATIONS),
            }];
            if query_tool_enabled {
                tools.push(ToolDefinition {
                    name: "query".to_string(),
                    title: Some("Query".to_string()),
                    description: format!(
                        "Execute a read-only SQL query (SELECT, SHOW, or EXPLAIN) against any object the role can access, including system catalog and user objects. Requires a cluster, which is what enables EXPLAIN ANALYZE and queries against indexed user objects. For pure system catalog lookups that do not need a cluster, prefer `query_system_catalog`. {size_hint}",
                    ),
                    input_schema: json!({
                        "type": "object",
                        "properties": {
                            "cluster": {
                                "type": "string",
                                "description": "Exact cluster name the query should run on. Required: EXPLAIN ANALYZE and queries against indexed user objects need a specific cluster to execute on."
                            },
                            "cluster_replica": {
                                "type": "string",
                                "description": "Optional replica name (e.g. 'r1') to target one replica of the cluster. Required for EXPLAIN ANALYZE on clusters with more than one replica. Find replica names in mz_catalog.mz_cluster_replicas."
                            },
                            "sql_query": {
                                "type": "string",
                                "description": "PostgreSQL-compatible SELECT, SHOW, or EXPLAIN statement. Multi-statement queries are rejected."
                            }
                        },
                        "required": ["cluster", "sql_query"]
                    }),
                    annotations: Some(READ_ONLY_ANNOTATIONS),
                });
            }
            tools
        }
    };

    Ok(McpResult::ToolsList(ToolsListResult { tools }))
}

async fn handle_tools_call(
    client: &mut AuthedClient,
    params: &ToolsCallParams,
    endpoint_type: McpEndpointType,
    query_tool_enabled: bool,
    read_data_product_tool_enabled: bool,
    max_response_size: usize,
    metrics: &McpMetrics,
) -> Result<McpResult, McpRequestError> {
    // Drop-recording so metrics survive task cancellation.
    let tool_name = params.route_name(endpoint_type);
    let mut guard = ToolCallGuard::new(metrics, endpoint_type.as_label(), tool_name.to_string());

    let result = match (endpoint_type, params) {
        (McpEndpointType::Agent, ToolsCallParams::GetDataProducts(_)) => {
            get_data_products(client, max_response_size).await
        }
        (McpEndpointType::Agent, ToolsCallParams::GetDataProductDetails(p)) => {
            get_data_product_details(client, &p.name, max_response_size).await
        }
        (McpEndpointType::Unified, ToolsCallParams::GetDataProducts(_)) => {
            list_data_products(client, max_response_size).await
        }
        (McpEndpointType::Unified, ToolsCallParams::GetDataProductDetails(p)) => {
            get_data_product_read_details(client, &p.name, max_response_size).await
        }
        (
            McpEndpointType::Agent,
            ToolsCallParams::ReadDataProduct(_) | ToolsCallParams::Query(_),
        ) if !read_data_product_tool_enabled && !query_tool_enabled => {
            Err(McpRequestError::ToolNotFound(format!(
                "{tool_name} tool is not available. Only get_data_products and get_data_product_details are enabled."
            )))
        }
        (McpEndpointType::Agent, ToolsCallParams::ReadDataProduct(_))
            if !read_data_product_tool_enabled =>
        {
            Err(McpRequestError::ToolNotFound(
                "read_data_product tool is not available. Use the query tool to read data products."
                    .to_string(),
            ))
        }
        (McpEndpointType::Agent, ToolsCallParams::ReadDataProduct(p)) => {
            read_data_product(
                client,
                &p.name,
                p.limit,
                p.cluster.as_deref(),
                max_response_size,
            )
            .await
        }
        (McpEndpointType::Agent, ToolsCallParams::Query(_)) if !query_tool_enabled => {
            Err(McpRequestError::ToolNotFound(
                "query tool is not available. Use get_data_products, get_data_product_details, and read_data_product instead.".to_string(),
            ))
        }
        (McpEndpointType::Agent, ToolsCallParams::Query(p)) => {
            execute_query(
                client,
                Placement::cluster_or_default(p.cluster.as_deref()),
                &p.sql_query,
                max_response_size,
            )
            .await
        }
        (McpEndpointType::Developer, ToolsCallParams::QuerySystemCatalog(p)) => {
            query_system_catalog(client, &p.sql_query, max_response_size).await
        }
        (McpEndpointType::Developer, ToolsCallParams::Query(_)) if !query_tool_enabled => {
            Err(McpRequestError::ToolNotFound(
                "query tool is not available. Use query_system_catalog instead.".to_string(),
            ))
        }
        // NOTE: a `?` here would skip `guard.set_status` below and record the
        // call as cancelled.
        (McpEndpointType::Developer, ToolsCallParams::Query(p)) => match p.developer_placement() {
            Ok(placement) => {
                execute_query(client, placement, &p.sql_query, max_response_size).await
            }
            Err(e) => Err(e),
        },
        (McpEndpointType::Unified, ToolsCallParams::Query(p)) => match p.unified_placement() {
            Ok(placement) => {
                execute_query(client, placement, &p.sql_query, max_response_size).await
            }
            Err(e) => Err(e),
        },
        // Tool called on wrong endpoint
        (_, _) => Err(McpRequestError::ToolNotFound(format!(
            "{tool_name} is not available on {endpoint_type} endpoint"
        ))),
    };

    guard.set_status(call_status(&result));

    result
}

/// Maps a handler result to its metric [`McpCallStatus`]. Errors carry the
/// closed `error_type()` label; anything else is `Ok`.
fn call_status<T>(result: &Result<T, McpRequestError>) -> McpCallStatus {
    match result {
        Ok(_) => McpCallStatus::Ok,
        Err(e) => McpCallStatus::Error(e.error_type()),
    }
}

/// Execute SQL via `execute_request` from sql.rs.
async fn execute_sql(
    client: &mut AuthedClient,
    query: &str,
) -> Result<Vec<Box<serde_json::value::RawValue>>, McpRequestError> {
    let mut response = SqlResponse::new();

    execute_request(
        client,
        SqlRequest::Simple {
            query: mz_ore::sql::Sql::trusted_external_request(query.to_string()),
        },
        &mut response,
    )
    .await
    .map_err(|e| McpRequestError::QueryExecutionFailed(e.to_string()))?;

    select_single_rows(response.results)
}

/// Returns the rows of the single row-returning statement in a response.
///
/// A read's framing statements (`BEGIN`, `SET`, `COMMIT`) report `Ok`, so only
/// the user's statement returns rows. Surfaces the first error, and a second
/// row-returning statement is an error rather than a dropped result.
fn select_single_rows(
    results: Vec<SqlResult>,
) -> Result<Vec<Box<serde_json::value::RawValue>>, McpRequestError> {
    let mut rows = None;
    for result in results {
        match result {
            SqlResult::Rows { rows: r, .. } => {
                if rows.is_some() {
                    return Err(McpRequestError::Internal(anyhow!(
                        "MCP query returned multiple row-producing statements"
                    )));
                }
                rows = Some(r);
            }
            SqlResult::Err { error, .. } => {
                return Err(McpRequestError::QueryExecutionFailed(sql_error_text(error)));
            }
            SqlResult::Ok { .. } => continue,
        }
    }

    rows.ok_or_else(|| {
        McpRequestError::QueryExecutionFailed("Query did not return any results".to_string())
    })
}

/// The error's message with its DETAIL line, as psql prints it. The detail often
/// names what to fix, such as the privilege a role lacks.
// NOTE: The HINT is left out. Hints are written for pgwire sessions, for example
// "Use `SET cluster_replica = ...`", which the MCP tools refuse to run.
fn sql_error_text(error: SqlError) -> String {
    let mut text = error.message;
    if let Some(detail) = error.detail {
        text.push_str("\nDETAIL: ");
        text.push_str(&detail);
    }
    text
}

/// Serialize rows to JSON and enforce the response size cap.
///
/// If the serialized response exceeds `max_size` bytes, returns an error
/// telling the agent to narrow its query, rather than truncating. The HTTP
/// SQL endpoint handles `max_result_size` the same way in sql.rs.
fn format_rows_response(
    rows: Vec<Box<serde_json::value::RawValue>>,
    max_size: usize,
) -> Result<McpResult, McpRequestError> {
    // Each row is already-serialized compact JSON. `RawValue` re-serializes
    // verbatim, so the outer array is pretty-printed while rows stay compact.
    let text =
        serde_json::to_string_pretty(&rows).map_err(|e| McpRequestError::Internal(anyhow!(e)))?;
    text_response(text, max_size)
}

/// Wraps `text` as tool content, failing when it exceeds `max_size` bytes.
fn text_response(text: String, max_size: usize) -> Result<McpResult, McpRequestError> {
    if text.len() > max_size {
        return Err(McpRequestError::QueryExecutionFailed(format!(
            "Response size ({} bytes) exceeds the {} byte limit. \
             Use LIMIT or WHERE to narrow your query.",
            text.len(),
            max_size,
        )));
    }

    Ok(McpResult::ToolContent(ToolContentResult {
        content: vec![ContentBlock {
            content_type: "text".to_string(),
            text,
        }],
        is_error: false,
    }))
}

async fn get_data_products(
    client: &mut AuthedClient,
    max_response_size: usize,
) -> Result<McpResult, McpRequestError> {
    debug!("Executing get_data_products");
    let rows = execute_sql(client, DISCOVERY_QUERY).await?;
    debug!("get_data_products returned {} rows", rows.len());

    format_rows_response(rows, max_response_size)
}

async fn get_data_product_details(
    client: &mut AuthedClient,
    name: &str,
    max_response_size: usize,
) -> Result<McpResult, McpRequestError> {
    debug!(name = %name, "Executing get_data_product_details");

    let query = format!("{}{}", DETAILS_QUERY_PREFIX, escaped_string_literal(name));

    let rows = execute_sql(client, &query).await?;

    if rows.is_empty() {
        return Err(McpRequestError::DataProductNotFound(name.to_string()));
    }

    format_rows_response(rows, max_response_size)
}

async fn list_data_products(
    client: &mut AuthedClient,
    max_response_size: usize,
) -> Result<McpResult, McpRequestError> {
    let rows = execute_sql(client, UNIFIED_DISCOVERY_QUERY).await?;
    format_rows_response(rows, max_response_size)
}

/// A row of [`UNIFIED_DETAILS_QUERY_PREFIX`].
#[derive(Deserialize)]
struct DataProductReadRow(
    String,
    String,
    Option<String>,
    serde_json::Value,
    Option<String>,
    bool,
    Vec<Vec<String>>,
    serde_json::Value,
    bool,
);

/// The `/api/mcp` shape of `get_data_product_details`.
#[derive(Serialize)]
struct DataProductReadDetails {
    name: String,
    #[serde(rename = "type")]
    object_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    columns: serde_json::Value,
    read: DataProductRead,
}

#[derive(Serialize)]
struct DataProductRead {
    cluster: Option<String>,
    uses_index: bool,
    index_keys: Vec<Vec<String>>,
    hydration: serde_json::Value,
    faster_read_available: bool,
}

impl From<DataProductReadRow> for DataProductReadDetails {
    fn from(row: DataProductReadRow) -> Self {
        let DataProductReadRow(
            name,
            object_type,
            description,
            columns,
            cluster,
            uses_index,
            index_keys,
            hydration,
            faster_read_available,
        ) = row;
        DataProductReadDetails {
            name,
            object_type,
            description,
            columns,
            read: DataProductRead {
                cluster,
                uses_index,
                index_keys,
                hydration,
                faster_read_available,
            },
        }
    }
}

async fn get_data_product_read_details(
    client: &mut AuthedClient,
    name: &str,
    max_response_size: usize,
) -> Result<McpResult, McpRequestError> {
    let query = format!(
        "{}{}",
        UNIFIED_DETAILS_QUERY_PREFIX,
        escaped_string_literal(name)
    );
    let rows = execute_sql(client, &query).await?;
    let row = match rows.as_slice() {
        [] => return Err(McpRequestError::DataProductNotFound(name.to_string())),
        [row] => row,
        _ => {
            return Err(McpRequestError::Internal(anyhow!(
                "mz_mcp_data_product_reads returned {} rows for {name}",
                rows.len()
            )));
        }
    };
    let row: DataProductReadRow =
        serde_json::from_str(row.get()).map_err(|e| McpRequestError::Internal(anyhow!(e)))?;
    let text = serde_json::to_string_pretty(&DataProductReadDetails::from(row))
        .map_err(|e| McpRequestError::Internal(anyhow!(e)))?;
    text_response(text, max_response_size)
}

/// Parses a data product name and returns it safely quoted for SQL interpolation.
///
/// Uses the SQL parser to validate the name as an `UnresolvedItemName`, then
/// formats it with `FormatMode::Stable` so every identifier part is
/// double-quoted with proper escaping. This prevents SQL injection regardless
/// of the input.
fn safe_data_product_name(name: &str) -> Result<String, McpRequestError> {
    let name = name.trim();
    if name.is_empty() {
        return Err(McpRequestError::QueryValidationFailed(
            "Data product name cannot be empty".to_string(),
        ));
    }

    // `parse_item_name_with_limit` enforces the 1 MB guard on the raw input
    // (DEX-64) before lexing.
    let parsed = parse_item_name_with_limit(name)
        .map_err(McpRequestError::QueryValidationFailed)?
        .map_err(|_| {
            McpRequestError::QueryValidationFailed(format!(
                "Invalid data product name: {}. Expected a valid object name, \
                 e.g. '\"database\".\"schema\".\"name\"' or 'my_view'",
                name
            ))
        })?;

    // Stable formatting forces all identifiers to be double-quoted,
    // so SQL keywords and special characters cannot escape.
    Ok(parsed.to_ast_string_stable())
}

/// Read rows from a data product. Issues a single read-only query.
///
/// The read routes to the cluster recorded in `mz_mcp_data_products.cluster`
/// when the role has USAGE on it, so reads of indexed objects hit the index's
/// in-memory arrangement. That column is null when the role lacks USAGE on the
/// object's cluster (DEX-66); in that case, and absent an override, the read
/// runs on the session's default (serving) cluster instead. Only materialized
/// views can appear this way, since plain views without at least one usable
/// index cluster are excluded from `mz_mcp_data_products` entirely; the
/// fallback is therefore safe (materialized views serve from persist without
/// recompute).
///
/// `cluster_override` forces the read onto a named cluster instead, for example
/// one with more or larger replicas.
///
/// The name is expected to come from `get_data_products()` /
/// `get_data_product_details()`. The query runs inside a READ ONLY
/// transaction, preventing mutations.
async fn read_data_product(
    client: &mut AuthedClient,
    name: &str,
    limit: u32,
    cluster_override: Option<&str>,
    max_response_size: usize,
) -> Result<McpResult, McpRequestError> {
    debug!(name = %name, limit = limit, cluster_override = ?cluster_override, "Executing read_data_product");

    // Parse and safely quote the name for SQL interpolation.
    let safe_name = safe_data_product_name(name)?;
    Placement::cluster_or_default(cluster_override).validate()?;

    // Existence check and cluster routing. `mz_mcp_data_products.cluster` is
    // non-null only when the role has USAGE on that cluster, so any value here
    // is safe to route to. `NULLS LAST` prefers such a usable cluster when an
    // object appears both with a usable cluster and as null (an object indexed
    // on several clusters, some of which the role cannot use).
    let lookup_query = format!(
        "SELECT dp.cluster FROM mz_internal.mz_mcp_data_products dp \
         WHERE dp.object_name = {} \
         ORDER BY dp.cluster NULLS LAST \
         LIMIT 1",
        escaped_string_literal(name)
    );
    let lookup_rows = execute_sql(client, &lookup_query).await?;
    if lookup_rows.is_empty() {
        return Err(McpRequestError::DataProductNotFound(name.to_string()));
    }
    // Rows are stored as pre-serialized JSON arrays, so parse the single-cell
    // lookup row to read `dp.cluster`.
    let catalog_cluster: Option<String> = lookup_rows
        .first()
        .and_then(|row| serde_json::from_str::<Vec<serde_json::Value>>(row.get()).ok())
        .and_then(|row| row.into_iter().next())
        .and_then(|v| v.as_str().map(|s| s.to_string()));

    // An override wins. Otherwise use the catalog cluster when the role can use
    // it (non-null), else the session's default cluster. The doc comment says
    // why that fallback is safe.
    let target_cluster: Option<&str> = cluster_override.or(catalog_cluster.as_deref());

    // The caller's `limit` is not clamped. The response is bounded by the size
    // cap in format_rows_response (MCP_MAX_RESPONSE_SIZE), and by
    // max_result_size at the adapter layer.
    let read_query = build_read_query(
        &safe_name,
        limit,
        Placement::cluster_or_default(target_cluster),
    );

    let rows = execute_sql(client, &read_query).await?;

    format_rows_response(rows, max_response_size)
}

/// Builds the SQL the agent runs for `read_data_product`.
///
/// `safe_name` must already be the validated, quoted form produced by
/// [`safe_data_product_name`].
fn build_read_query(safe_name: &str, limit: u32, placement: Placement<'_>) -> String {
    let body = format!("SELECT * FROM {safe_name} LIMIT {limit}");
    read_only_txn(placement.set_clause().as_deref(), &body)
}

/// Wraps `body` in a `BEGIN READ ONLY; <set_clause>; <body>; COMMIT;` frame so
/// `set_clause` is scoped to this read and does not leak into the session.
/// Without a `set_clause` the read runs on the session's default cluster.
///
/// NOTE: the newline before `; COMMIT;` stops a trailing `--` comment in `body`
/// from swallowing the `COMMIT`.
fn read_only_txn(set_clause: Option<&str>, body: &str) -> String {
    match set_clause {
        Some(set_clause) => format!("BEGIN READ ONLY; {set_clause}; {body}\n; COMMIT;"),
        None => format!("BEGIN READ ONLY; {body}\n; COMMIT;"),
    }
}

/// Validates query is a single SELECT, SHOW, or EXPLAIN statement.
fn validate_readonly_query(sql: &str) -> Result<(), McpRequestError> {
    let sql = sql.trim();
    if sql.is_empty() {
        return Err(McpRequestError::QueryValidationFailed(
            "Empty query".to_string(),
        ));
    }

    // Parse the SQL to get AST. `parse_with_limit` rejects inputs larger
    // than `MAX_STATEMENT_BATCH_SIZE` before lexing so the MCP endpoint
    // enforces the same 1 MB guard as the SQL HTTP path (DEX-64).
    let stmts = parse_with_limit(sql)
        .map_err(McpRequestError::QueryValidationFailed)?
        .map_err(|e| {
            McpRequestError::QueryValidationFailed(format!("Failed to parse SQL: {}", e))
        })?;

    if stmts.len() != 1 {
        return Err(McpRequestError::QueryValidationFailed(format!(
            "Only one query allowed at a time. Found {} statements.",
            stmts.len()
        )));
    }

    // Allowlist: SELECT, SHOW, and every read-only EXPLAIN variant. EXPLAIN
    // expands to six distinct Statement variants in the parser (ExplainPlan
    // covers only the most common one). Listing them out exhaustively beats
    // matching by string prefix, so a new write-capable EXPLAIN variant would
    // have to be considered here.
    let stmt = &stmts[0];
    use mz_sql_parser::ast::Statement;

    match &stmt.ast {
        Statement::Select(_)
        | Statement::Show(_)
        | Statement::ExplainPlan(_)
        | Statement::ExplainPushdown(_)
        | Statement::ExplainTimestamp(_)
        | Statement::ExplainSinkSchema(_)
        | Statement::ExplainAnalyzeObject(_)
        | Statement::ExplainAnalyzeCluster(_) => {}
        _ => {
            return Err(McpRequestError::QueryValidationFailed(
                "Only SELECT, SHOW, and EXPLAIN statements are allowed".to_string(),
            ));
        }
    }

    // A SELECT of a side-effecting function such as `pg_cancel_backend` plans
    // to `Plan::SideEffectingFunc`, which `BEGIN READ ONLY` does not block.
    let mut finder = SideEffectingCallFinder::default();
    finder.visit_statement(&stmt.ast);
    if !finder.rejected.is_empty() {
        return Err(McpRequestError::QueryValidationFailed(format!(
            "Query calls functions with side effects or by ID: {}. Only read-only queries are allowed.",
            finder.rejected.join(", ")
        )));
    }
    Ok(())
}

/// Collects calls to side-effecting functions, and calls that name a function
/// by ID.
///
/// NOTE: Materialize has no user-defined functions, so a function name always
/// refers to a builtin and its last part identifies it. Revisit this check if
/// `CREATE FUNCTION` is ever added.
#[derive(Default)]
struct SideEffectingCallFinder {
    rejected: Vec<String>,
}

impl<'ast> Visit<'ast, Raw> for SideEffectingCallFinder {
    fn visit_function(&mut self, function: &'ast Function<Raw>) {
        let rejected = match &function.name {
            // The name in `[<id> AS <name>]` need not be the function's name.
            RawItemName::Id(..) => true,
            RawItemName::Name(name) => name
                .0
                .last()
                .is_some_and(|ident| is_side_effecting_func_name(ident.as_str())),
        };
        if rejected {
            self.rejected.push(function.name.to_ast_string_simple());
        }
        visit::visit_function(self, function);
    }
}

async fn execute_query(
    client: &mut AuthedClient,
    placement: Placement<'_>,
    sql_query: &str,
    max_response_size: usize,
) -> Result<McpResult, McpRequestError> {
    debug!(?placement, "Executing user query");

    validate_readonly_query(sql_query)?;
    placement.validate()?;

    // READ ONLY prevents mutations, and the SET clause scopes any placement to
    // this read.
    let combined_query = read_only_txn(placement.set_clause().as_deref(), sql_query);

    let rows = execute_sql(client, &combined_query).await?;

    format_rows_response(rows, max_response_size)
}

/// The `search_path` of `query_system_catalog`, and the schemas an unqualified
/// name binds to, in order. No database-local schema can take these names,
/// since user schema names cannot start with `mz_` or `pg_`
/// (`is_reserved_name`).
const SYSTEM_CATALOG_SEARCH_PATH: [&str; 3] = [
    namespaces::MZ_CATALOG_SCHEMA,
    namespaces::MZ_INTERNAL_SCHEMA,
    namespaces::PG_CATALOG_SCHEMA,
];

async fn query_system_catalog(
    client: &mut AuthedClient,
    sql_query: &str,
    max_response_size: usize,
) -> Result<McpResult, McpRequestError> {
    debug!("Executing query_system_catalog");

    validate_readonly_query(sql_query)?;

    let catalog = client
        .client
        .catalog_snapshot("mcp_query_system_catalog")
        .await;
    let conn_id = client.client.session().conn_id().clone();
    let bound_query = bind_system_catalog_query(sql_query, |schema, item| {
        catalog
            .resolve_schema_in_database(&ResolvedDatabaseSpecifier::Ambient, schema, &conn_id)
            .ok()?
            .items
            .get(item)
            .filter(|id| id.is_system())
            .map(|id| id.to_string())
    })?;

    // An unqualified name matching a CTE stays unbound and resolves at
    // execution: first in the session's temporary schema, which is empty
    // because each request opens a new session, then through this search_path.
    let set_search_path = format!(
        "SET search_path = {}",
        SYSTEM_CATALOG_SEARCH_PATH.join(", ")
    );
    let combined_query = read_only_txn(Some(&set_search_path), &bound_query);

    let rows = execute_sql(client, &combined_query).await?;

    format_rows_response(rows, max_response_size)
}

/// Rewrites each object name in the query to its system catalog ID, as
/// `[<id> AS <name>]`, and rejects the query if one is not a system object,
/// if a schema name is not a system schema, or if a SELECT reads no relation.
/// This covers the names SHOW and EXPLAIN take, not only the relations a
/// query reads. Function, type and cluster names stay as written.
///
/// Names match by exact spelling, in the system schemas (`SYSTEM_SCHEMAS`
/// without `mz_unsafe`). An unqualified name binds through
/// [`SYSTEM_CATALOG_SEARCH_PATH`], except one matching a CTE, which stays
/// unbound.
///
/// `sql` must hold exactly one statement, which `validate_readonly_query`
/// checks. `resolve(schema, item)` returns the ID of the system object `item`
/// in `schema`.
fn bind_system_catalog_query(
    sql: &str,
    resolve: impl Fn(&str, &str) -> Option<String>,
) -> Result<String, McpRequestError> {
    // `parse_with_limit` enforces the 1 MB guard shared with the SQL HTTP path
    // (DEX-64).
    let mut stmts = parse_with_limit(sql)
        .map_err(McpRequestError::QueryValidationFailed)?
        .map_err(|e| {
            McpRequestError::QueryValidationFailed(format!("Failed to parse SQL: {}", e))
        })?;
    let stmt = &mut stmts[0].ast;

    // The binder does not visit type names, so a user type would pass. The
    // planner refuses this statement for system types.
    if matches!(stmt, Statement::Show(ShowStatement::ShowCreateType(_))) {
        return Err(McpRequestError::QueryValidationFailed(
            "SHOW CREATE TYPE is not supported: system types have no definition to show."
                .to_string(),
        ));
    }

    let mut binder = SystemRelationBinder {
        resolve: &resolve,
        cte_names: BTreeSet::new(),
        id_references: Vec::new(),
        rejected: Vec::new(),
        unknown: Vec::new(),
        bound: 0,
    };
    binder.visit_statement_mut(stmt);

    if !binder.id_references.is_empty() {
        return Err(McpRequestError::QueryValidationFailed(format!(
            "Query references objects by ID: {}. Reference system catalog objects by name.",
            binder.id_references.join(", ")
        )));
    }
    if !binder.rejected.is_empty() {
        return Err(McpRequestError::QueryValidationFailed(format!(
            "Query references non-system objects: {}. Only system catalog objects (mz_*, pg_catalog, information_schema) are allowed.",
            binder.rejected.join(", ")
        )));
    }
    if !binder.unknown.is_empty() {
        return Err(McpRequestError::QueryValidationFailed(format!(
            "Query references unknown system catalog objects: {}. Check the name and its schema.",
            binder.unknown.join(", ")
        )));
    }
    if matches!(stmt, Statement::Select(_)) && binder.bound == 0 {
        return Err(McpRequestError::QueryValidationFailed(
            "Query must reference at least one system catalog table".to_string(),
        ));
    }

    Ok(stmt.to_ast_string_stable())
}

struct SystemRelationBinder<'a, F> {
    resolve: &'a F,
    cte_names: BTreeSet<String>,
    /// Names the caller wrote as `[<id> AS <name>]`, which resolve by ID.
    id_references: Vec<String>,
    /// Names outside the system schemas.
    rejected: Vec<String>,
    /// Names in a system schema, or with its `mz_`/`pg_` prefix, that match no
    /// system relation.
    unknown: Vec<String>,
    bound: usize,
}

impl<F: Fn(&str, &str) -> Option<String>> SystemRelationBinder<'_, F> {
    fn bind(&mut self, name: &mut RawItemName) {
        let RawItemName::Name(unresolved) = name else {
            return;
        };
        let parts: Vec<&str> = unresolved.0.iter().map(|ident| ident.as_str()).collect();
        let (item, schemas): (&str, &[&str]) = match parts.as_slice() {
            [item] if self.cte_names.contains(*item) => return,
            [item] => (item, &SYSTEM_CATALOG_SEARCH_PATH),
            // System schemas are in no database, so a database part does not
            // change what the name refers to.
            [schema, item] | [_, schema, item] if is_system_schema(schema) => {
                (item, std::slice::from_ref(schema))
            }
            _ => {
                self.rejected.push(unresolved.to_ast_string_simple());
                return;
            }
        };
        let Some((schema, id)) = schemas
            .iter()
            .find_map(|schema| Some((*schema, (self.resolve)(schema, item)?)))
        else {
            if parts.len() > 1 || item.starts_with("mz_") || item.starts_with("pg_") {
                self.unknown.push(unresolved.to_ast_string_simple());
            } else {
                self.rejected.push(unresolved.to_ast_string_simple());
            }
            return;
        };
        // The parser requires the name in `[<id> AS <name>]` to be qualified.
        let qualified = UnresolvedItemName::qualified(&[
            Ident::new_unchecked(schema),
            Ident::new_unchecked(item),
        ]);
        *name = RawItemName::Id(id, qualified, None);
        self.bound += 1;
    }
}

impl<'ast, F: Fn(&str, &str) -> Option<String>> VisitMut<'ast, Raw>
    for SystemRelationBinder<'_, F>
{
    fn visit_cte_block_mut(&mut self, block: &'ast mut CteBlock<Raw>) {
        // Bindings are registered before any body is visited, because a
        // WITH MUTUALLY RECURSIVE body can reference any binding in its block.
        self.cte_names.extend(
            block
                .bound_identifiers()
                .map(|ident| ident.as_str().to_owned()),
        );
        visit_mut::visit_cte_block_mut(self, block);
    }

    fn visit_item_name_mut(&mut self, name: &'ast mut RawItemName) {
        match name {
            RawItemName::Id(..) => self.id_references.push(name.to_ast_string_simple()),
            RawItemName::Name(_) => self.bind(name),
        }
    }

    // Function names resolve among functions, not relations, so they stay
    // unbound. The exhaustive pattern makes a new `Function` field a compile error.
    fn visit_function_mut(&mut self, function: &'ast mut Function<Raw>) {
        let Function {
            name,
            args,
            filter,
            over,
            distinct: _,
        } = function;
        if let RawItemName::Id(..) = name {
            self.id_references.push(name.to_ast_string_simple());
        }
        self.visit_function_args_mut(args);
        if let Some(filter) = filter {
            self.visit_expr_mut(filter);
        }
        if let Some(over) = over {
            self.visit_window_spec_mut(over);
        }
    }

    // A user can create a schema named `information_schema`, which has no
    // reserved prefix, and it wins over the system one in name resolution
    // (`CatalogState::resolve_schema`). Item names in it bind by ID, but a
    // schema name has no ID form, so it is rejected here.
    fn visit_schema_name_mut(&mut self, name: &'ast mut UnresolvedSchemaName) {
        let parts: Vec<&str> = name.0.iter().map(|ident| ident.as_str()).collect();
        let allowed = matches!(
            parts.as_slice(),
            [schema] | [_, schema]
                if is_system_schema(schema) && *schema != namespaces::INFORMATION_SCHEMA
        );
        if !allowed {
            self.rejected.push(name.to_ast_string_simple());
        }
    }
}

fn is_system_schema(schema: &str) -> bool {
    SYSTEM_SCHEMAS.contains(&schema) && schema != namespaces::MZ_UNSAFE_SCHEMA
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::sql::{Description, SqlError};

    /// Binds against a stand-in catalog where every system relation has ID
    /// `s1`: `mz_`-prefixed names other than `mz_missing` in the `mz_` schemas,
    /// `pg_`-prefixed names in `pg_catalog`, and `tables` and `columns` in
    /// `information_schema`.
    fn bind_with_stub_catalog(sql: &str) -> Result<String, McpRequestError> {
        bind_system_catalog_query(sql, |schema, item| {
            let exists = match schema {
                namespaces::PG_CATALOG_SCHEMA => item.starts_with("pg_"),
                namespaces::INFORMATION_SCHEMA => matches!(item, "tables" | "columns"),
                _ => schema.starts_with("mz_") && item.starts_with("mz_") && item != "mz_missing",
            };
            exists.then(|| "s1".to_string())
        })
    }

    /// Serializes each row to a compact JSON array, matching how the HTTP SQL
    /// layer stores rows.
    fn raw_rows(rows: Vec<Vec<serde_json::Value>>) -> Vec<Box<serde_json::value::RawValue>> {
        rows.iter()
            .map(|r| serde_json::value::to_raw_value(r).unwrap())
            .collect()
    }

    fn rows_result(rows: Vec<Vec<serde_json::Value>>) -> SqlResult {
        SqlResult::Rows {
            tag: String::new(),
            rows: raw_rows(rows),
            desc: Description { columns: vec![] },
            notices: vec![],
        }
    }

    fn ok_result() -> SqlResult {
        SqlResult::Ok {
            ok: String::new(),
            notices: vec![],
            parameters: vec![],
            execution_time: None,
        }
    }

    fn err_result(message: &str) -> SqlResult {
        SqlResult::Err {
            error: SqlError {
                message: message.to_string(),
                code: String::new(),
                detail: None,
                hint: None,
                position: None,
            },
            notices: vec![],
        }
    }

    /// The row-returning statement's rows are returned, ignoring the `Ok`
    /// framing statements around it.
    #[mz_ore::test]
    fn test_select_single_rows_extracts_rows() {
        let rows = vec![vec![serde_json::json!(1)]];
        let results = vec![
            ok_result(),
            ok_result(),
            rows_result(rows.clone()),
            ok_result(),
        ];
        let got = select_single_rows(results).unwrap();
        let got: Vec<&str> = got.iter().map(|r| r.get()).collect();
        assert_eq!(got, vec!["[1]"]);
    }

    /// A response with no row-returning statement is an error.
    #[mz_ore::test]
    fn test_select_single_rows_requires_rows() {
        let err = select_single_rows(vec![ok_result(), ok_result()]).unwrap_err();
        assert!(
            matches!(err, McpRequestError::QueryExecutionFailed(_)),
            "{err:?}"
        );
    }

    /// The invariant is enforced: a second row-returning statement is an
    /// internal error rather than a silently dropped result.
    #[mz_ore::test]
    fn test_select_single_rows_rejects_multiple() {
        let results = vec![rows_result(vec![]), rows_result(vec![])];
        let err = select_single_rows(results).unwrap_err();
        assert!(matches!(err, McpRequestError::Internal(_)), "{err:?}");
    }

    /// A statement error is surfaced.
    #[mz_ore::test]
    fn test_select_single_rows_surfaces_error() {
        let err = select_single_rows(vec![ok_result(), err_result("boom")]).unwrap_err();
        match err {
            McpRequestError::QueryExecutionFailed(msg) => assert_eq!(msg, "boom"),
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[mz_ore::test]
    fn test_select_single_rows_keeps_detail_drops_hint() {
        let error = SqlResult::Err {
            error: SqlError {
                message: "permission denied for TABLE \"t\"".to_string(),
                code: "42501".to_string(),
                detail: Some("The 'r' role needs SELECT privileges on TABLE \"t\"".to_string()),
                hint: Some("Ask an administrator.".to_string()),
                position: None,
            },
            notices: vec![],
        };
        let err = select_single_rows(vec![error]).unwrap_err();
        match err {
            McpRequestError::QueryExecutionFailed(msg) => assert_eq!(
                msg,
                "permission denied for TABLE \"t\"\n\
                 DETAIL: The 'r' role needs SELECT privileges on TABLE \"t\""
            ),
            other => panic!("unexpected error: {other:?}"),
        }
    }

    /// The DNS-rebinding defense: a disallowed `Origin` is rejected with 403,
    /// an allowed one passes, and a missing one passes (non-browser clients).
    #[mz_ore::test]
    fn test_validate_origin() {
        let allowed = [HeaderValue::from_static("https://good.example")];

        assert!(validate_origin(&HeaderMap::new(), &allowed).is_none());

        let mut ok = HeaderMap::new();
        ok.insert(http::header::ORIGIN, allowed[0].clone());
        assert!(validate_origin(&ok, &allowed).is_none());

        let mut bad = HeaderMap::new();
        bad.insert(
            http::header::ORIGIN,
            HeaderValue::from_static("https://evil.example"),
        );
        let rejected = validate_origin(&bad, &allowed);
        assert_eq!(
            rejected
                .expect("disallowed origin must be rejected")
                .status(),
            StatusCode::FORBIDDEN,
        );
    }

    /// The two constructors set the JSON-RPC version and put the payload in
    /// the right one of the mutually-exclusive `result` / `error` fields.
    #[mz_ore::test]
    fn test_mcp_response_constructors() {
        let id = serde_json::json!(1);

        let ok = McpResponse::success(
            id.clone(),
            McpResult::ToolContent(ToolContentResult {
                content: vec![],
                is_error: false,
            })
            .into_body(ProtocolVersion::V2025_11_25, McpEndpointType::Developer),
        );
        assert_eq!(ok.jsonrpc, JSONRPC_VERSION);
        assert!(ok.result.is_some());
        assert!(ok.error.is_none());

        let err = McpResponse::error(id, McpRequestError::ToolNotFound("t".to_string()).into());
        assert_eq!(err.jsonrpc, JSONRPC_VERSION);
        assert!(err.result.is_none());
        assert!(err.error.is_some());
    }

    #[mz_ore::test]
    fn test_validate_readonly_query_select() {
        assert!(validate_readonly_query("SELECT * FROM mz_tables").is_ok());
        assert!(validate_readonly_query("SELECT 1 + 2").is_ok());
        assert!(validate_readonly_query("  SELECT 1  ").is_ok());
    }

    #[mz_ore::test]
    fn test_validate_readonly_query_subqueries() {
        // Simple subquery in WHERE clause
        assert!(
            validate_readonly_query(
                "SELECT * FROM mz_tables WHERE id IN (SELECT id FROM mz_columns)"
            )
            .is_ok()
        );

        // Subquery in FROM clause
        assert!(
            validate_readonly_query(
                "SELECT * FROM (SELECT * FROM mz_tables WHERE name LIKE 'test%') AS t"
            )
            .is_ok()
        );

        // Correlated subquery
        assert!(validate_readonly_query(
            "SELECT * FROM mz_tables t WHERE EXISTS (SELECT 1 FROM mz_columns c WHERE c.id = t.id)"
        )
        .is_ok());

        // Nested subqueries
        assert!(validate_readonly_query(
            "SELECT * FROM mz_tables WHERE id IN (SELECT id FROM mz_columns WHERE type IN (SELECT name FROM mz_types))"
        )
        .is_ok());

        // Subquery with aggregation
        assert!(
            validate_readonly_query(
                "SELECT * FROM mz_tables WHERE id = (SELECT MAX(id) FROM mz_columns)"
            )
            .is_ok()
        );
    }

    #[mz_ore::test]
    fn test_validate_readonly_query_show() {
        assert!(validate_readonly_query("SHOW CLUSTERS").is_ok());
        assert!(validate_readonly_query("SHOW TABLES").is_ok());
    }

    #[mz_ore::test]
    fn test_validate_readonly_query_explain() {
        // Every read-only EXPLAIN variant must be accepted. Each line
        // corresponds to a distinct Statement::Explain* arm of the parser; if
        // one of them is dropped from the validator the test that lost its
        // arm will fail, naming the variant.
        assert!(validate_readonly_query("EXPLAIN SELECT 1").is_ok());
        assert!(
            validate_readonly_query("EXPLAIN FILTER PUSHDOWN FOR SELECT * FROM mz_tables").is_ok()
        );
        assert!(validate_readonly_query("EXPLAIN TIMESTAMP FOR SELECT 1").is_ok());
        assert!(validate_readonly_query("EXPLAIN ANALYZE MEMORY FOR INDEX foo").is_ok());
        assert!(validate_readonly_query("EXPLAIN ANALYZE MEMORY FOR MATERIALIZED VIEW mv").is_ok());
        assert!(validate_readonly_query("EXPLAIN ANALYZE CLUSTER MEMORY").is_ok());
        assert!(
            validate_readonly_query(
                "EXPLAIN VALUE SCHEMA FOR CREATE SINK FROM t INTO KAFKA CONNECTION k \
                 (TOPIC 't') FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION c"
            )
            .is_ok()
        );
    }

    #[mz_ore::test]
    fn test_validate_readonly_query_rejects_writes() {
        assert!(validate_readonly_query("INSERT INTO t VALUES (1)").is_err());
        assert!(validate_readonly_query("UPDATE t SET a = 1").is_err());
        assert!(validate_readonly_query("DELETE FROM t").is_err());
        assert!(validate_readonly_query("CREATE TABLE t (a INT)").is_err());
        assert!(validate_readonly_query("DROP TABLE t").is_err());
    }

    #[mz_ore::test]
    fn test_validate_readonly_query_rejects_side_effecting_functions() {
        for sql in [
            "SELECT pg_cancel_backend(1)",
            "SELECT pg_catalog.pg_cancel_backend(1)",
            "SELECT materialize.pg_catalog.pg_cancel_backend(1)",
            r#"SELECT "pg_cancel_backend"(1)"#,
            "SELECT [s1 AS pg_catalog.abs](1)",
            "SELECT * FROM mz_tables WHERE pg_cancel_backend(1)",
            "SELECT (SELECT pg_cancel_backend(1))",
            "EXPLAIN SELECT pg_cancel_backend(1)",
        ] {
            let err = validate_readonly_query(sql).expect_err(sql).to_string();
            assert!(err.contains("side effects"), "{sql}: {err}");
        }
        assert!(validate_readonly_query("SELECT abs(-1), pg_backend_pid()").is_ok());
    }

    #[mz_ore::test]
    fn test_validate_readonly_query_rejects_multiple() {
        assert!(validate_readonly_query("SELECT 1; SELECT 2").is_err());
    }

    #[mz_ore::test]
    fn test_validate_readonly_query_rejects_empty() {
        assert!(validate_readonly_query("").is_err());
        assert!(validate_readonly_query("   ").is_err());
    }

    /// Regression test for DEX-64: without the 1 MB parser guard, the MCP
    /// validators would lex and parse multi-megabyte input. Both
    /// `validate_readonly_query` and `bind_system_catalog_query` go through
    /// `parse_with_limit`, so an oversized batch is rejected with the same
    /// "statement batch size cannot exceed" message the SQL HTTP path emits.
    #[mz_ore::test]
    fn test_validate_readonly_query_enforces_size_limit() {
        use mz_sql_parser::parser::MAX_STATEMENT_BATCH_SIZE;
        // Just over the limit so the guard is the *only* thing that rejects.
        let oversized: String =
            "SELECT 1;".repeat((MAX_STATEMENT_BATCH_SIZE / "SELECT 1;".len()) + 1);
        let err = validate_readonly_query(&oversized).expect_err("should be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("statement batch size cannot exceed"),
            "expected size-guard error, got: {msg}"
        );
    }

    #[mz_ore::test]
    fn test_validate_system_catalog_query_enforces_size_limit() {
        use mz_sql_parser::parser::MAX_STATEMENT_BATCH_SIZE;
        let stmt = "SELECT * FROM mz_tables;";
        let oversized: String = stmt.repeat((MAX_STATEMENT_BATCH_SIZE / stmt.len()) + 1);
        let err = bind_with_stub_catalog(&oversized).expect_err("should be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("statement batch size cannot exceed"),
            "expected size-guard error, got: {msg}"
        );
    }

    #[mz_ore::test]
    fn test_validate_system_catalog_query_accepts_mz_tables() {
        assert!(bind_with_stub_catalog("SELECT * FROM mz_tables").is_ok());
        assert!(bind_with_stub_catalog("SELECT * FROM mz_internal.mz_comments").is_ok());
        assert!(
            bind_with_stub_catalog("SELECT * FROM mz_tables t JOIN mz_columns c ON t.id = c.id")
                .is_ok()
        );
    }

    #[mz_ore::test]
    fn test_validate_system_catalog_query_subqueries() {
        // Subquery with mz_* tables
        assert!(
            bind_with_stub_catalog(
                "SELECT * FROM mz_tables WHERE id IN (SELECT id FROM mz_columns)"
            )
            .is_ok()
        );

        // Nested subqueries with mz_* tables
        assert!(bind_with_stub_catalog(
            "SELECT * FROM mz_tables WHERE id IN (SELECT table_id FROM mz_columns WHERE type IN (SELECT id FROM mz_types))"
        )
        .is_ok());

        // Subquery in FROM clause
        assert!(
            bind_with_stub_catalog(
                "SELECT * FROM (SELECT * FROM mz_tables WHERE name LIKE 'test%') AS t"
            )
            .is_ok()
        );

        // Reject subqueries that reference non-mz_* tables
        assert!(
            bind_with_stub_catalog(
                "SELECT * FROM mz_tables WHERE id IN (SELECT table_id FROM user_data)"
            )
            .is_err()
        );

        // Reject mixed references in nested subqueries
        assert!(bind_with_stub_catalog(
            "SELECT * FROM mz_tables WHERE id IN (SELECT id FROM (SELECT id FROM user_table) AS t)"
        )
        .is_err());
    }

    #[mz_ore::test]
    fn test_validate_system_catalog_query_rejects_user_tables() {
        assert!(bind_with_stub_catalog("SELECT * FROM user_data").is_err());
        assert!(bind_with_stub_catalog("SELECT * FROM my_table").is_err());
        // Security: reject queries that mention mz_ in a non-table context
        assert!(bind_with_stub_catalog("SELECT * FROM user_data WHERE 'mz_' IS NOT NULL").is_err());
    }

    #[mz_ore::test]
    fn test_validate_system_catalog_query_allows_functions() {
        // Function names should not be treated as table references
        assert!(
            bind_with_stub_catalog(
                "SELECT date_part('year', now())::int4 AS y FROM mz_tables LIMIT 1"
            )
            .is_ok()
        );
        assert!(bind_with_stub_catalog("SELECT length(name) FROM mz_tables").is_ok());
        assert!(
            bind_with_stub_catalog("SELECT count(*) FROM mz_sources WHERE now() > created_at")
                .is_ok()
        );
    }

    #[mz_ore::test]
    fn test_validate_system_catalog_query_unqualified_pg_catalog() {
        // Unqualified `pg_`-prefixed names are as unambiguously system as `mz_`
        // ones, and resolve safely under the pinned search_path.
        assert!(bind_with_stub_catalog("SELECT * FROM pg_class").is_ok());
        assert!(bind_with_stub_catalog("SELECT nspname FROM pg_namespace").is_ok());
    }

    #[mz_ore::test]
    fn test_validate_system_catalog_query_schema_qualified() {
        // Qualified with allowed schemas should work
        assert!(bind_with_stub_catalog("SELECT * FROM mz_catalog.mz_tables").is_ok());
        assert!(bind_with_stub_catalog("SELECT * FROM mz_internal.mz_sessions").is_ok());
        assert!(bind_with_stub_catalog("SELECT * FROM pg_catalog.pg_type").is_ok());
        assert!(bind_with_stub_catalog("SELECT * FROM information_schema.tables").is_ok());

        // Qualified with disallowed schema should fail
        assert!(bind_with_stub_catalog("SELECT * FROM public.user_table").is_err());
        assert!(bind_with_stub_catalog("SELECT * FROM myschema.mytable").is_err());

        // mz_unsafe is a system schema but explicitly blocked for MCP
        assert!(
            bind_with_stub_catalog("SELECT * FROM mz_unsafe.mz_some_table").is_err(),
            "mz_unsafe schema should be blocked even though it is a system schema"
        );

        // Mixed: system and user schemas should fail
        assert!(
            bind_with_stub_catalog(
                "SELECT * FROM mz_catalog.mz_tables JOIN public.user_data ON true"
            )
            .is_err()
        );
    }

    #[mz_ore::test]
    fn test_validate_system_catalog_query_rejects_hidden_user_references() {
        for sql in [
            "SELECT * FROM mz_catalog.mz_tables UNION ALL TABLE public.user_data",
            "WITH user_data AS (SELECT 1) \
             SELECT * FROM public.user_data, mz_catalog.mz_tables",
            "SELECT * FROM [u1 AS mz_catalog.mz_tables]",
        ] {
            assert!(bind_with_stub_catalog(sql).is_err(), "should reject {sql}");
        }
    }

    #[mz_ore::test]
    fn test_validate_system_catalog_query_accepts_table_and_mutual_recursion() {
        for sql in [
            "TABLE mz_catalog.mz_tables",
            "WITH MUTUALLY RECURSIVE \
               t (id text) AS (TABLE u), \
               u (id text) AS (SELECT id FROM mz_catalog.mz_tables) \
             SELECT * FROM t",
        ] {
            assert!(bind_with_stub_catalog(sql).is_ok(), "should accept {sql}");
        }
    }

    #[mz_ore::test]
    fn test_validate_system_catalog_query_adversarial_cases() {
        // Try to sneak in user table via CTE
        assert!(
            bind_with_stub_catalog(
                "WITH user_cte AS (SELECT * FROM user_data) \
                 SELECT * FROM mz_tables, user_cte"
            )
            .is_err(),
            "Should reject CTE referencing user table"
        );

        // Complex multi-level CTE with user table buried deep
        assert!(
            bind_with_stub_catalog(
                "WITH \
                   cte1 AS (SELECT * FROM mz_tables), \
                   cte2 AS (SELECT * FROM cte1), \
                   cte3 AS (SELECT * FROM user_data) \
                 SELECT * FROM cte2"
            )
            .is_err(),
            "Should reject CTE chain with user table"
        );

        // Multiple joins - user table in the middle
        assert!(
            bind_with_stub_catalog(
                "SELECT * FROM mz_tables t1 \
                 JOIN user_data u ON t1.id = u.id \
                 JOIN mz_sources s ON t1.id = s.id"
            )
            .is_err(),
            "Should reject multi-join with user table"
        );

        // LEFT JOIN trying to hide user table
        assert!(
            bind_with_stub_catalog(
                "SELECT * FROM mz_tables t \
                 LEFT JOIN user_data u ON t.id = u.table_id \
                 WHERE u.id IS NULL"
            )
            .is_err(),
            "Should reject LEFT JOIN with user table"
        );

        // Nested subquery with user table in FROM
        assert!(
            bind_with_stub_catalog(
                "SELECT * FROM mz_tables WHERE id IN \
                 (SELECT table_id FROM (SELECT * FROM user_data) AS u)"
            )
            .is_err(),
            "Should reject nested subquery with user table"
        );

        // UNION trying to mix system and user data
        assert!(
            bind_with_stub_catalog(
                "SELECT name FROM mz_tables \
                 UNION \
                 SELECT name FROM user_data"
            )
            .is_err(),
            "Should reject UNION with user table"
        );

        // UNION ALL variation
        assert!(
            bind_with_stub_catalog(
                "SELECT id FROM mz_sources \
                 UNION ALL \
                 SELECT id FROM products"
            )
            .is_err(),
            "Should reject UNION ALL with user table"
        );

        // Cross join with user table
        assert!(
            bind_with_stub_catalog("SELECT * FROM mz_tables CROSS JOIN user_data").is_err(),
            "Should reject CROSS JOIN with user table"
        );

        // Subquery in SELECT clause referencing user table
        assert!(
            bind_with_stub_catalog(
                "SELECT t.*, (SELECT COUNT(*) FROM user_data) AS cnt FROM mz_tables t"
            )
            .is_err(),
            "Should reject subquery in SELECT with user table"
        );

        // Try to use a schema name that looks similar to allowed ones
        assert!(
            bind_with_stub_catalog("SELECT * FROM mz_catalogg.fake_table").is_err(),
            "Should reject typo-squatting schema name"
        );
        assert!(
            bind_with_stub_catalog("SELECT * FROM mz_catalog_hack.fake_table").is_err(),
            "Should reject fake schema with mz_catalog prefix"
        );

        // Lateral join with user table
        assert!(
            bind_with_stub_catalog(
                "SELECT * FROM mz_tables t, LATERAL (SELECT * FROM user_data WHERE id = t.id) u"
            )
            .is_err(),
            "Should reject LATERAL join with user table"
        );

        // Valid complex query - all system tables
        assert!(
            bind_with_stub_catalog(
                "WITH \
                   tables AS (SELECT * FROM mz_tables), \
                   sources AS (SELECT * FROM mz_sources) \
                 SELECT t.name, s.name \
                 FROM tables t \
                 JOIN sources s ON t.id = s.id \
                 WHERE t.id IN (SELECT id FROM mz_columns)"
            )
            .is_ok(),
            "Should allow complex query with only system tables"
        );

        // Valid UNION of system tables
        assert!(
            bind_with_stub_catalog(
                "SELECT name FROM mz_tables \
                 UNION \
                 SELECT name FROM mz_sources"
            )
            .is_ok(),
            "Should allow UNION of system tables"
        );
    }

    #[mz_ore::test]
    fn test_validate_system_catalog_query_rejects_constant_queries() {
        // SELECT without any table reference is rejected. The developer
        // endpoint is for system catalog queries, not arbitrary computation.
        assert!(
            bind_with_stub_catalog("SELECT 1").is_err(),
            "Should reject constant SELECT with no table references"
        );
        assert!(
            bind_with_stub_catalog("SELECT 1 + 2, 'hello'").is_err(),
            "Should reject constant expression SELECT"
        );
        assert!(
            bind_with_stub_catalog("SELECT now()").is_err(),
            "Should reject function-only SELECT with no table references"
        );
    }

    #[mz_ore::test]
    fn test_validate_system_catalog_query_rejects_mixed_tables() {
        assert!(
            bind_with_stub_catalog(
                "SELECT * FROM mz_tables t JOIN user_data u ON t.id = u.table_id"
            )
            .is_err()
        );
    }

    #[mz_ore::test]
    fn test_validate_system_catalog_query_allows_show() {
        assert!(
            bind_with_stub_catalog("SHOW TABLES FROM mz_internal").is_ok(),
            "SHOW TABLES FROM mz_internal should be allowed"
        );
        assert!(
            bind_with_stub_catalog("SHOW TABLES FROM mz_catalog").is_ok(),
            "SHOW TABLES FROM mz_catalog should be allowed"
        );
        assert!(
            bind_with_stub_catalog("SHOW CLUSTERS").is_ok(),
            "SHOW CLUSTERS should be allowed"
        );
        assert!(
            bind_with_stub_catalog("SHOW SOURCES").is_ok(),
            "SHOW SOURCES should be allowed"
        );
        assert!(
            bind_with_stub_catalog("SHOW TABLES").is_ok(),
            "SHOW TABLES should be allowed"
        );
    }

    #[mz_ore::test]
    fn test_validate_system_catalog_query_allows_explain() {
        assert!(
            bind_with_stub_catalog("EXPLAIN SELECT * FROM mz_tables").is_ok(),
            "EXPLAIN of system table query should be allowed"
        );
        assert!(
            bind_with_stub_catalog("EXPLAIN SELECT 1").is_ok(),
            "EXPLAIN SELECT 1 should be allowed"
        );
    }

    #[mz_ore::test]
    fn test_bind_system_catalog_query_binds_show_and_explain_names() {
        for (sql, bound) in [
            (
                "SHOW CREATE VIEW mz_catalog.mz_tables",
                r#"SHOW CREATE VIEW [s1 AS "mz_catalog"."mz_tables"]"#,
            ),
            (
                "SHOW COLUMNS FROM mz_tables",
                r#"SHOW COLUMNS FROM [s1 AS "mz_catalog"."mz_tables"]"#,
            ),
            (
                "SHOW INDEXES ON mz_internal.mz_comments",
                r#"SHOW INDEXES ON [s1 AS "mz_internal"."mz_comments"]"#,
            ),
            (
                "EXPLAIN OPTIMIZED PLAN FOR INDEX mz_internal.mz_show_databases_ind",
                r#"EXPLAIN OPTIMIZED PLAN FOR INDEX [s1 AS "mz_internal"."mz_show_databases_ind"]"#,
            ),
            (
                "SELECT count(*), now() FROM mz_tables",
                r#"SELECT "count"(*), "now"() FROM [s1 AS "mz_catalog"."mz_tables"]"#,
            ),
        ] {
            assert_eq!(bind_with_stub_catalog(sql).unwrap(), bound, "{sql}");
        }

        for sql in [
            "SHOW CREATE TABLE materialize.public.t",
            r#"SHOW CREATE VIEW "MZ_CATALOG".leak"#,
            "SHOW CREATE MATERIALIZED VIEW mv",
            "SHOW COLUMNS FROM public.t",
            "SHOW INDEXES ON t",
            "SHOW TABLES FROM public",
            r#"SHOW TABLES FROM "MZ_CATALOG""#,
            "SHOW TABLES FROM mz_unsafe",
            "EXPLAIN OPTIMIZED PLAN FOR VIEW public.v",
            "EXPLAIN OPTIMIZED PLAN FOR MATERIALIZED VIEW mv",
            "EXPLAIN OPTIMIZED PLAN FOR INDEX public.i",
            "EXPLAIN FILTER PUSHDOWN FOR MATERIALIZED VIEW mv",
            "EXPLAIN OPTIMIZED PLAN FOR CREATE INDEX ON public.t (a)",
            "EXPLAIN OPTIMIZED PLAN FOR SUBSCRIBE TO public.t",
            "EXPLAIN SELECT * FROM public.t",
            "EXPLAIN TIMESTAMP FOR SELECT * FROM public.t",
        ] {
            assert!(
                bind_with_stub_catalog(sql).is_err(),
                "{sql} must be rejected"
            );
        }
    }

    #[mz_ore::test]
    fn test_bind_system_catalog_query_binds_relations_by_id() {
        for (sql, bound) in [
            (
                "SELECT name FROM mz_catalog.mz_tables",
                r#"SELECT "name" FROM [s1 AS "mz_catalog"."mz_tables"]"#,
            ),
            (
                "SELECT * FROM mz_tables",
                r#"SELECT * FROM [s1 AS "mz_catalog"."mz_tables"]"#,
            ),
            (
                "SELECT * FROM information_schema.tables t",
                r#"SELECT * FROM [s1 AS "information_schema"."tables"] AS "t""#,
            ),
            (
                "WITH mz_x AS (SELECT 1) SELECT * FROM mz_x, mz_tables",
                r#"WITH "mz_x" AS (SELECT 1) SELECT * FROM "mz_x", [s1 AS "mz_catalog"."mz_tables"]"#,
            ),
            (
                "EXPLAIN SELECT * FROM mz_tables",
                r#"EXPLAIN SELECT * FROM [s1 AS "mz_catalog"."mz_tables"]"#,
            ),
            (
                "SELECT * FROM materialize.mz_catalog.mz_tables",
                r#"SELECT * FROM [s1 AS "mz_catalog"."mz_tables"]"#,
            ),
            (
                "TABLE mz_tables",
                r#"TABLE [s1 AS "mz_catalog"."mz_tables"]"#,
            ),
            (
                "SELECT * FROM mz_introspection.mz_dataflows",
                r#"SELECT * FROM [s1 AS "mz_introspection"."mz_dataflows"]"#,
            ),
        ] {
            let bound_sql = bind_with_stub_catalog(sql).expect(sql);
            assert_eq!(bound_sql, bound, "binding {sql}");
            assert!(
                matches!(parse_with_limit(&bound_sql), Ok(Ok(_))),
                "{bound_sql} should parse"
            );
        }
    }

    #[mz_ore::test]
    fn test_bind_system_catalog_query_matches_exact_spelling() {
        // Quoted names keep their case, and user schemas such as "MZ_CATALOG"
        // or "INFORMATION_SCHEMA" may exist.
        for sql in [
            r#"SELECT * FROM "MZ_CATALOG".mz_tables"#,
            r#"SELECT * FROM "INFORMATION_SCHEMA".tables"#,
            r#"SELECT * FROM "MZ_TABLES""#,
            "SHOW TABLES WHERE name IN (SELECT name FROM public.t)",
            "SELECT * FROM [u1 AS mz_catalog.mz_tables]",
            // A user schema can take this name.
            "SHOW VIEWS FROM information_schema",
            "SHOW OBJECTS FROM materialize.information_schema",
        ] {
            assert!(
                bind_with_stub_catalog(sql).is_err(),
                "{sql} should be rejected"
            );
        }
    }

    #[mz_ore::test]
    fn test_bind_system_catalog_query_reports_unknown_names() {
        for (sql, message) in [
            (
                "SELECT * FROM mz_catalog.mz_missing",
                "unknown system catalog objects",
            ),
            ("SELECT * FROM mz_missing", "unknown system catalog objects"),
            ("SELECT * FROM user_table", "non-system objects"),
        ] {
            let err = bind_with_stub_catalog(sql).expect_err(sql).to_string();
            assert!(err.contains(message), "{sql}: {err}");
        }
    }

    #[mz_ore::test]
    fn test_bind_system_catalog_query_checks_function_fields() {
        for sql in [
            "SELECT max((SELECT a FROM materialize.public.t)) FROM mz_tables",
            "SELECT count(*) FILTER (WHERE EXISTS (SELECT 1 FROM materialize.public.t)) \
             FROM mz_tables",
            "SELECT count(*) OVER (ORDER BY (SELECT a FROM materialize.public.t)) FROM mz_tables",
        ] {
            let err = bind_with_stub_catalog(sql).expect_err(sql).to_string();
            assert!(err.contains("materialize.public.t"), "{sql}: {err}");
        }
    }

    #[mz_ore::test]
    fn test_bind_system_catalog_query_rejects_show_create_type() {
        for sql in [
            "SHOW CREATE TYPE public.mytype",
            "SHOW CREATE TYPE [u6 AS materialize.public.mytype]",
        ] {
            assert!(
                bind_with_stub_catalog(sql).is_err(),
                "{sql} should be rejected"
            );
        }
    }

    #[mz_ore::test]
    fn test_tools_list_exact_response_limit() {
        for limit in [1024, 1_960_000] {
            let result = handle_tools_list(McpEndpointType::Developer, true, false, limit).unwrap();
            let McpResult::ToolsList(list) = result else {
                panic!("Expected ToolsList result");
            };
            assert_eq!(list.tools.len(), 2);
            let hint = format!("Response limit: {limit} bytes.");
            for tool in list.tools {
                assert!(tool.description.contains(&hint), "expected {hint}");
            }
        }
    }

    #[mz_ore::test(tokio::test)]
    async fn test_tools_list_agent_query_tool_disabled() {
        let result = handle_tools_list(McpEndpointType::Agent, false, true, 1_000_000).unwrap();
        let McpResult::ToolsList(list) = result else {
            panic!("Expected ToolsList result");
        };
        let tool_names: Vec<&str> = list.tools.iter().map(|t| t.name.as_str()).collect();
        assert!(
            tool_names.contains(&"get_data_products"),
            "get_data_products should always be present"
        );
        assert!(
            tool_names.contains(&"get_data_product_details"),
            "get_data_product_details should always be present"
        );
        assert!(
            tool_names.contains(&"read_data_product"),
            "read_data_product should be present when its flag is on"
        );
        assert!(
            !tool_names.contains(&"query"),
            "query tool should be hidden when disabled"
        );
    }

    #[mz_ore::test(tokio::test)]
    async fn test_tools_list_agent_query_tool_enabled() {
        let result = handle_tools_list(McpEndpointType::Agent, true, true, 1_000_000).unwrap();
        let McpResult::ToolsList(list) = result else {
            panic!("Expected ToolsList result");
        };
        let tool_names: Vec<&str> = list.tools.iter().map(|t| t.name.as_str()).collect();
        assert!(
            tool_names.contains(&"get_data_products"),
            "get_data_products should always be present"
        );
        assert!(
            tool_names.contains(&"get_data_product_details"),
            "get_data_product_details should always be present"
        );
        assert!(
            tool_names.contains(&"read_data_product"),
            "read_data_product should be present when its flag is on"
        );
        assert!(
            tool_names.contains(&"query"),
            "query tool should be present when enabled"
        );
    }

    #[mz_ore::test(tokio::test)]
    async fn test_tools_list_agent_read_data_product_tool_disabled() {
        let result = handle_tools_list(McpEndpointType::Agent, true, false, 1_000_000).unwrap();
        let McpResult::ToolsList(list) = result else {
            panic!("Expected ToolsList result");
        };
        let tool_names: Vec<&str> = list.tools.iter().map(|t| t.name.as_str()).collect();
        assert!(
            tool_names.contains(&"get_data_products"),
            "get_data_products should always be present"
        );
        assert!(
            tool_names.contains(&"get_data_product_details"),
            "get_data_product_details should always be present"
        );
        assert!(
            !tool_names.contains(&"read_data_product"),
            "read_data_product should be hidden when disabled"
        );
        assert!(
            tool_names.contains(&"query"),
            "query tool should remain present when enabled"
        );
    }

    /// Both read tools off is a valid (if unusual) config where the agent
    /// is discovery-only. Pin the behavior: only get_data_products and
    /// get_data_product_details are advertised, and the initialize
    /// instructions do not tell the agent to use a tool that isn't listed.
    #[mz_ore::test(tokio::test)]
    async fn test_tools_list_agent_both_read_tools_disabled() {
        let result = handle_tools_list(McpEndpointType::Agent, false, false, 1_000_000).unwrap();
        let McpResult::ToolsList(list) = result else {
            panic!("Expected ToolsList result");
        };
        let tool_names: Vec<&str> = list.tools.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(
            tool_names
                .iter()
                .copied()
                .collect::<std::collections::BTreeSet<_>>(),
            ["get_data_product_details", "get_data_products"]
                .into_iter()
                .collect(),
            "only discovery tools should be advertised when both read flags are off",
        );

        let instructions = endpoint_instructions(McpEndpointType::Agent, false, false)
            .expect("agent instructions must be present");
        assert!(
            !instructions.contains("Use the `query` tool"),
            "instructions must not point at query when it is hidden: {instructions}",
        );
        assert!(
            !instructions.contains("`read_data_product` automatically"),
            "instructions must not point at read_data_product when it is hidden: {instructions}",
        );
        assert!(
            instructions.contains("discovery only"),
            "instructions must tell the agent it is discovery-only: {instructions}",
        );
    }

    #[mz_ore::test(tokio::test)]
    async fn test_tools_list_developer_query_tool_disabled() {
        // Developer endpoint doesn't expose read_data_product; the flag is
        // orthogonal, so pass whichever value.
        let result = handle_tools_list(McpEndpointType::Developer, false, true, 1_000_000).unwrap();
        let McpResult::ToolsList(list) = result else {
            panic!("Expected ToolsList result");
        };
        let tool_names: Vec<&str> = list.tools.iter().map(|t| t.name.as_str()).collect();
        assert!(
            tool_names.contains(&"query_system_catalog"),
            "query_system_catalog should always be present on developer"
        );
        assert!(
            !tool_names.contains(&"query"),
            "query tool should be hidden when disabled"
        );
    }

    #[mz_ore::test(tokio::test)]
    async fn test_tools_list_developer_query_tool_enabled() {
        let result = handle_tools_list(McpEndpointType::Developer, true, true, 1_000_000).unwrap();
        let McpResult::ToolsList(list) = result else {
            panic!("Expected ToolsList result");
        };
        let tool_names: Vec<&str> = list.tools.iter().map(|t| t.name.as_str()).collect();
        assert!(
            tool_names.contains(&"query_system_catalog"),
            "query_system_catalog should always be present on developer"
        );
        assert!(
            tool_names.contains(&"query"),
            "query tool should be present on developer when enabled"
        );

        let instructions = endpoint_instructions(McpEndpointType::Developer, true, true)
            .expect("developer instructions must be present");
        assert!(
            instructions.contains("through the query tool with its cluster argument"),
            "instructions must route mz_introspection through query: {instructions}",
        );
    }

    #[mz_ore::test]
    fn test_developer_instructions_query_tool_disabled() {
        let instructions = endpoint_instructions(McpEndpointType::Developer, false, true)
            .expect("developer instructions must be present");
        assert!(
            instructions.contains("cluster-targeted introspection is unavailable")
                && !instructions.contains("through the query tool"),
            "instructions must not route to the hidden query tool: {instructions}",
        );
    }

    /// Clients attach `_meta` to `tools/list`. Rejecting it fails the whole
    /// request with a 422, which the client reads as the server being down.
    #[mz_ore::test]
    fn test_tools_list_accepts_optional_params() {
        for body in [
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#,
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":null}"#,
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}"#,
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":{"progressToken":0}}}"#,
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"cursor":1}}"#,
        ] {
            let req: McpRequest = serde_json::from_str(body)
                .unwrap_or_else(|e| panic!("tools/list must deserialize: {body}: {e}"));
            assert!(
                matches!(req.method, McpMethod::ToolsList(_)),
                "expected ToolsList for {body}"
            );
        }
    }

    #[mz_ore::test]
    fn test_protocol_version_select() {
        use ProtocolVersion::*;
        for (header, want) in [
            (&[][..], V2025_11_25),
            (&["2025-11-25"], V2025_11_25),
            (&["2025-06-18"], V2025_11_25),
            (&["2026-07-28"], V2026_07_28),
            (&["not-a-version"], V2025_11_25),
            (&["2026-07-28X"], V2025_11_25),
            (&["2025-11-25", "2026-07-28"], V2026_07_28),
            (&["2025-11-25, 2026-07-28"], V2026_07_28),
        ] {
            let values: Vec<_> = header.iter().map(|v| HeaderValue::from_static(v)).collect();
            assert_eq!(ProtocolVersion::select(&values), want, "for {header:?}");
        }
        let non_ascii = HeaderValue::from_bytes(b"2026-07-28\xff").expect("valid header bytes");
        assert_eq!(ProtocolVersion::select(&[non_ascii]), V2025_11_25);
        let non_ascii_list =
            HeaderValue::from_bytes(b"\xff, 2026-07-28").expect("valid header bytes");
        assert_eq!(ProtocolVersion::select(&[non_ascii_list]), V2026_07_28);
    }

    fn json_headers() -> HeaderMap {
        HeaderMap::from_iter([(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )])
    }

    #[mz_ore::test]
    fn test_parse_mcp_request_unknown_method_with_params() {
        let req = parse_mcp_request(
            &json_headers(),
            br#"{"jsonrpc":"2.0","id":7,"method":"server/other","params":{"_meta":{}}}"#,
        )
        .expect("unknown method with params must parse");
        assert!(matches!(req.method, McpMethod::Unknown));
        assert_eq!(req.id, Some(json!(7)));

        let req = parse_mcp_request(
            &json_headers(),
            br#"{"jsonrpc":"2.0","method":"notifications/other","params":{}}"#,
        )
        .expect("unknown notification with params must parse");
        assert!(matches!(req.method, McpMethod::Unknown));
        assert_eq!(req.id, None);
    }

    #[mz_ore::test]
    fn test_parse_mcp_request_content_types() {
        let body = br#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#;
        let parse = |content_type: &'static str| {
            let headers = HeaderMap::from_iter([(
                header::CONTENT_TYPE,
                HeaderValue::from_static(content_type),
            )]);
            parse_mcp_request(&headers, body)
        };

        for mime in ["application/json; charset=utf-8", "application/rpc+json"] {
            assert!(parse(mime).is_ok(), "expected to accept {mime}");
        }
        for mime in ["text/json", "application/xml", "not a mime type"] {
            assert_eq!(
                parse(mime).unwrap_err().status(),
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "for {mime}"
            );
        }
    }

    #[mz_ore::test]
    fn test_parse_mcp_request_keeps_other_rejections() {
        for (headers, body, want) in [
            (
                json_headers(),
                &br#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"nonexistent_tool","arguments":{}}}"#[..],
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
            (
                json_headers(),
                br#"{"id":1,"method":"server/other","params":{}}"#,
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
            (json_headers(), b"{not json", StatusCode::BAD_REQUEST),
            (
                HeaderMap::new(),
                br#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#,
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
            ),
        ] {
            let rejection = parse_mcp_request(&headers, body).expect_err("must be rejected");
            let body = String::from_utf8_lossy(body);
            assert_eq!(rejection.status(), want, "for {body}");
        }
    }

    fn headers(method: &'static str, name: Option<&'static str>) -> McpHeaders {
        McpHeaders {
            protocol_version: vec![HeaderValue::from_static(
                ProtocolVersion::V2026_07_28.as_str(),
            )],
            method: vec![HeaderValue::from_static(method)],
            name: name.into_iter().map(HeaderValue::from_static).collect(),
        }
    }

    #[mz_ore::test]
    fn test_header_check_tool_names() {
        let call = headers("tools/call", Some("query"));
        assert!(call.check("tools/call", ToolName::Name("query")).is_ok());
        assert!(call.check("tools/call", ToolName::Missing).is_err());
        assert!(call.check("tools/list", ToolName::NotToolsCall).is_err());
        assert!(
            headers("server/other", None)
                .check("server/other", ToolName::NotToolsCall)
                .is_ok()
        );
    }

    /// Bodies the datadriven harness cannot send: not a JSON object, not JSON,
    /// or an object without a `method`.
    #[mz_ore::test(tokio::test)]
    async fn test_answer_parse_failure() {
        let no_method = r#"{"jsonrpc":"2.0","id":4,"params":{}}"#;
        for (body, want_code, want_id) in [
            ("[]", error_codes::INVALID_REQUEST, None),
            ("null", error_codes::INVALID_REQUEST, None),
            ("{not json", error_codes::PARSE_ERROR, None),
            (no_method, error_codes::INVALID_REQUEST, Some(json!(4))),
        ] {
            let failure = parse_mcp_request(&json_headers(), body.as_bytes())
                .expect_err("not a request we parse");
            let headers = headers("tools/list", None);
            let resp = answer_parse_failure(failure, body.as_bytes(), &headers, &|_| {});
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "status for {body}");
            let resp: serde_json::Value = serde_json::from_slice(
                &axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .expect("body"),
            )
            .expect("JSON body");
            assert_eq!(resp["error"]["code"], json!(want_code), "code for {body}");
            assert_eq!(resp.get("id").cloned(), want_id, "id for {body}");
        }
    }

    /// `ping` and `notifications/initialized` are named variants so their
    /// `params` deserialize. A `_meta` on the acknowledgement would otherwise
    /// fail the body with a 422 in the middle of the handshake.
    #[mz_ore::test]
    fn test_named_methods_accept_optional_params() {
        for (body, want_ping) in [
            (r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#, true),
            (
                r#"{"jsonrpc":"2.0","id":1,"method":"ping","params":{}}"#,
                true,
            ),
            (
                r#"{"jsonrpc":"2.0","id":1,"method":"ping","params":{"_meta":{"progressToken":0}}}"#,
                true,
            ),
            (
                r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
                false,
            ),
            (
                r#"{"jsonrpc":"2.0","method":"notifications/initialized","params":{"_meta":{"x":1}}}"#,
                false,
            ),
        ] {
            let req: McpRequest = serde_json::from_str(body)
                .unwrap_or_else(|e| panic!("must deserialize: {body}: {e}"));
            if want_ping {
                assert!(matches!(req.method, McpMethod::Ping(_)), "for {body}");
            } else {
                assert!(
                    matches!(req.method, McpMethod::NotificationsInitialized(_)),
                    "for {body}"
                );
            }
        }
    }

    #[mz_ore::test]
    fn test_tools_call_arguments_optional() {
        for body in [
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"get_data_products"}}"#,
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"get_data_products","arguments":{}}}"#,
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"get_data_products","arguments":null}}"#,
        ] {
            let req: McpRequest = serde_json::from_str(body)
                .unwrap_or_else(|e| panic!("must deserialize: {body}: {e}"));
            assert!(
                matches!(
                    req.method,
                    McpMethod::ToolsCall(ToolsCallParams::GetDataProducts(NoArguments {}))
                ),
                "for {body}"
            );
        }

        // A tool that needs arguments still fails, on the missing field itself.
        let err = serde_json::from_str::<McpRequest>(
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"query_system_catalog"}}"#,
        )
        .expect_err("query_system_catalog requires sql_query");
        assert!(err.to_string().contains("sql_query"), "{err}");
    }

    #[mz_ore::test]
    fn test_text_response_byte_limit() {
        for text in ["abc", "aé"] {
            let McpResult::ToolContent(result) = text_response(text.to_string(), 3).unwrap() else {
                panic!("Expected ToolContent");
            };
            assert_eq!(result.content[0].text, text);
            assert!(matches!(
                text_response(text.to_string(), 2),
                Err(McpRequestError::QueryExecutionFailed(_))
            ));
        }
    }

    #[mz_ore::test]
    fn test_format_rows_response_within_limit() {
        let rows = vec![vec![json!("a"), json!(1)], vec![json!("b"), json!(2)]];
        let result = format_rows_response(raw_rows(rows), 1_000_000).unwrap();
        let McpResult::ToolContent(content) = result else {
            panic!("Expected ToolContent");
        };
        assert_eq!(content.content.len(), 1);
        assert!(content.content[0].text.contains("\"a\""));
        assert!(content.content[0].text.contains("\"b\""));
    }

    #[mz_ore::test]
    fn test_format_rows_response_errors_when_over_limit() {
        let rows: Vec<Vec<serde_json::Value>> = (0..100)
            .map(|i| vec![json!(format!("row_{}", i)), json!(i)])
            .collect();
        let err = format_rows_response(raw_rows(rows), 500).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("exceeds the 500 byte limit"),
            "Error should mention the size limit, got: {msg}"
        );
        assert!(
            msg.contains("Use LIMIT or WHERE"),
            "Error should suggest narrowing the query, got: {msg}"
        );
    }

    #[mz_ore::test]
    fn test_format_rows_response_empty_rows() {
        let rows: Vec<Vec<serde_json::Value>> = vec![];
        let result = format_rows_response(raw_rows(rows), 1000).unwrap();
        let McpResult::ToolContent(content) = result else {
            panic!("Expected ToolContent");
        };
        assert_eq!(content.content.len(), 1);
        assert_eq!(content.content[0].text, "[]");
    }

    #[mz_ore::test]
    fn test_safe_data_product_name_valid() {
        // Fully qualified quoted identifiers
        assert_eq!(
            safe_data_product_name(r#""materialize"."public"."my_view""#).unwrap(),
            r#""materialize"."public"."my_view""#
        );
        // Two-part name
        assert_eq!(
            safe_data_product_name(r#""public"."my_view""#).unwrap(),
            r#""public"."my_view""#
        );
        // Unquoted name gets quoted in stable mode
        assert_eq!(safe_data_product_name("my_view").unwrap(), r#""my_view""#);
    }

    #[mz_ore::test]
    fn test_safe_data_product_name_rejects_empty() {
        assert!(safe_data_product_name("").is_err());
        assert!(safe_data_product_name("   ").is_err());
    }

    /// DEX-64: `parse_item_name` is unbounded on its own; the MCP path
    /// switches to `parse_item_name_with_limit` so a pathological name (e.g.
    /// millions of `(` characters) is rejected before lexing.
    #[mz_ore::test]
    fn test_safe_data_product_name_enforces_size_limit() {
        use mz_sql_parser::parser::MAX_STATEMENT_BATCH_SIZE;
        let oversized: String = "(".repeat(MAX_STATEMENT_BATCH_SIZE + 1);
        let err = safe_data_product_name(&oversized).expect_err("should be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("statement batch size cannot exceed"),
            "expected size-guard error, got: {msg}"
        );
    }

    #[mz_ore::test]
    fn test_safe_data_product_name_rejects_sql_injection() {
        // Attempted injection via semicolon
        assert!(safe_data_product_name("my_view; DROP TABLE users").is_err());
        // Attempted injection via subquery
        assert!(safe_data_product_name("my_view UNION SELECT * FROM secrets").is_err());
        // Multiple table references via comma
        assert!(safe_data_product_name("my_view, secrets").is_err());
        // SQL keywords after name are rejected by the parser
        assert!(safe_data_product_name("my_view WHERE 1=1 --").is_err());
    }

    /// A trailing `--` comment in the body must not swallow the `; COMMIT;`.
    #[mz_ore::test]
    fn test_read_only_txn_comment_cannot_swallow_commit() {
        let sql = read_only_txn(Some("SET CLUSTER = 'c'"), "SELECT 1 --");
        assert!(
            sql.contains("\n; COMMIT;"),
            "COMMIT must sit on its own line: {sql}",
        );
    }

    #[mz_ore::test]
    fn test_placement_set_clause() {
        assert_eq!(Placement::SessionDefault.set_clause(), None);
        assert_eq!(
            Placement::Cluster("prod_cluster").set_clause().as_deref(),
            Some("SET CLUSTER = 'prod_cluster'")
        );
        assert_eq!(
            Placement::Replica {
                cluster: "prod_cluster",
                replica: "r1"
            }
            .set_clause()
            .as_deref(),
            Some("SET CLUSTER = 'prod_cluster'; SET CLUSTER_REPLICA = 'r1'")
        );
    }

    #[mz_ore::test]
    fn test_placement_set_clause_escapes_replica_name() {
        let clause = Placement::Replica {
            cluster: "c",
            replica: "evil'; DROP TABLE secrets; --",
        }
        .set_clause();
        assert_eq!(
            clause.as_deref(),
            Some("SET CLUSTER = 'c'; SET CLUSTER_REPLICA = 'evil''; DROP TABLE secrets; --'")
        );
    }

    #[mz_ore::test]
    fn test_placement_validate() {
        assert!(Placement::SessionDefault.validate().is_ok());
        assert!(Placement::Cluster("c").validate().is_ok());
        let replica = |cluster, replica| Placement::Replica { cluster, replica };
        assert!(replica("c", "r1").validate().is_ok());
        for bad in [
            Placement::Cluster(""),
            Placement::Cluster("   "),
            replica("", "r1"),
            replica("c", ""),
            replica("c", "\t\n"),
        ] {
            assert!(
                matches!(
                    bad.validate(),
                    Err(McpRequestError::QueryValidationFailed(_))
                ),
                "expected validation error for {bad:?}",
            );
        }
    }

    #[mz_ore::test]
    fn test_unified_placement() {
        let params = |cluster: Option<&str>, replica: Option<&str>| QueryParams {
            cluster: cluster.map(str::to_string),
            cluster_replica: replica.map(str::to_string),
            sql_query: "SELECT 1".to_string(),
        };
        assert_eq!(
            params(None, None).unified_placement().unwrap(),
            Placement::SessionDefault
        );
        assert!(matches!(
            params(None, Some("r1")).unified_placement(),
            Err(McpRequestError::QueryValidationFailed(_))
        ));
        assert_eq!(
            params(Some("c"), Some("r1")).unified_placement().unwrap(),
            Placement::Replica {
                cluster: "c",
                replica: "r1"
            }
        );
    }

    #[mz_ore::test]
    fn test_list_data_products_is_get_data_products() {
        for name in ["list_data_products", "get_data_products"] {
            let req: McpRequest = serde_json::from_value(json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": name},
            }))
            .unwrap();
            let McpMethod::ToolsCall(params) = req.method else {
                panic!("expected tools/call for {name}");
            };
            assert_eq!(
                params.route_name(McpEndpointType::Agent),
                "get_data_products",
                "agent metric label for {name}"
            );
            assert_eq!(
                params.route_name(McpEndpointType::Unified),
                "list_data_products",
                "unified metric label for {name}"
            );
        }
    }

    #[mz_ore::test]
    fn test_developer_placement() {
        let params = |cluster: Option<&str>, replica: Option<&str>| QueryParams {
            cluster: cluster.map(str::to_string),
            cluster_replica: replica.map(str::to_string),
            sql_query: "SELECT 1".to_string(),
        };
        assert!(matches!(
            params(None, Some("r1")).developer_placement(),
            Err(McpRequestError::QueryValidationFailed(_))
        ));
        assert_eq!(
            params(Some("c"), None).developer_placement().unwrap(),
            Placement::Cluster("c")
        );
        assert_eq!(
            params(Some("c"), Some("r1")).developer_placement().unwrap(),
            Placement::Replica {
                cluster: "c",
                replica: "r1"
            }
        );
    }

    /// The read is wrapped in a `BEGIN READ ONLY` transaction so the
    /// `SET CLUSTER` scope is bounded to this read and does not leak
    /// into the rest of the session.
    #[mz_ore::test]
    fn test_build_read_query_with_cluster() {
        let sql = build_read_query(
            "\"db\".\"sch\".\"v\"",
            50,
            Placement::Cluster("prod_cluster"),
        );
        assert!(sql.contains("BEGIN READ ONLY"), "{sql}");
        assert!(sql.contains("SET CLUSTER = 'prod_cluster'"), "{sql}");
        assert!(
            sql.contains("SELECT * FROM \"db\".\"sch\".\"v\" LIMIT 50"),
            "{sql}",
        );
        assert!(sql.contains("COMMIT"), "{sql}");
    }

    /// With no cluster (the role lacks USAGE on the object's cluster, DEX-66),
    /// the read omits `SET CLUSTER` and runs on the session's serving cluster.
    #[mz_ore::test]
    fn test_build_read_query_without_cluster() {
        let sql = build_read_query("\"db\".\"sch\".\"v\"", 50, Placement::SessionDefault);
        assert!(sql.contains("BEGIN READ ONLY"), "{sql}");
        assert!(!sql.contains("SET CLUSTER"), "{sql}");
        assert!(
            sql.contains("SELECT * FROM \"db\".\"sch\".\"v\" LIMIT 50"),
            "{sql}",
        );
        assert!(sql.contains("COMMIT"), "{sql}");
    }

    /// Cluster names with single quotes and backslashes must be escaped
    /// the same way as the `name` argument, since they end up interpolated
    /// into a SQL string literal. Defends against catalog-injection or
    /// adversarial cluster names.
    #[mz_ore::test]
    fn test_build_read_query_escapes_cluster_name() {
        let sql = build_read_query(
            "\"db\".\"sch\".\"v\"",
            10,
            Placement::Cluster("evil'; DROP TABLE secrets; --"),
        );
        // The single quote in `evil'` must be doubled inside the literal.
        assert!(
            sql.contains("SET CLUSTER = 'evil''; DROP TABLE secrets; --'"),
            "single quote should be doubled inside the literal: {sql}",
        );
        // The injected `DROP TABLE` must remain inside the literal, so there is
        // no second statement that escapes the SET CLUSTER call.
        assert_eq!(
            sql.matches("SET CLUSTER").count(),
            1,
            "exactly one SET CLUSTER statement: {sql}",
        );
        assert_eq!(
            sql.matches("DROP TABLE").count(),
            1,
            "DROP TABLE should appear once, inside the quoted literal: {sql}",
        );
    }

    #[mz_ore::test]
    fn test_mcp_error_codes() {
        assert_eq!(
            McpRequestError::InvalidJsonRpcVersion.error_code(),
            error_codes::INVALID_REQUEST
        );
        assert_eq!(
            McpRequestError::MethodNotFound("test".to_string()).error_code(),
            error_codes::METHOD_NOT_FOUND
        );
        assert_eq!(
            McpRequestError::QueryExecutionFailed("test".to_string()).error_code(),
            error_codes::INTERNAL_ERROR
        );
        assert_eq!(
            McpRequestError::HeaderMismatch("test".to_string()).error_code(),
            error_codes::HEADER_MISMATCH
        );
    }

    #[mz_ore::test]
    fn test_request_meta_check() {
        let params = |body: &str| {
            RawRequest::parse(body.as_bytes())
                .expect("an object")
                .params
        };
        let check =
            |body: &str| check_request_meta(params(body).as_ref()).map_err(|e| e.error_code());
        let with_meta = |meta: &str| {
            format!(
                r#"{{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{{"_meta":{meta}}}}}"#
            )
        };
        assert_eq!(
            check(&with_meta(
                r#"{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}}"#
            )),
            Ok(())
        );
        for (meta, want) in [
            (
                r#"{"io.modelcontextprotocol/clientCapabilities":{}}"#,
                error_codes::INVALID_PARAMS,
            ),
            (
                r#"{"io.modelcontextprotocol/protocolVersion":7,"io.modelcontextprotocol/clientCapabilities":{}}"#,
                error_codes::INVALID_PARAMS,
            ),
            (
                r#"{"io.modelcontextprotocol/protocolVersion":"2025-11-25","io.modelcontextprotocol/clientCapabilities":{}}"#,
                error_codes::HEADER_MISMATCH,
            ),
            (
                r#"{"io.modelcontextprotocol/protocolVersion":"2026-07-28"}"#,
                error_codes::INVALID_PARAMS,
            ),
            (
                r#"{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":[]}"#,
                error_codes::INVALID_PARAMS,
            ),
        ] {
            assert_eq!(check(&with_meta(meta)), Err(want), "for {meta}");
        }
        let message = |body: &str| {
            check_request_meta(params(body).as_ref())
                .expect_err("must be rejected")
                .to_string()
        };
        assert!(
            message(&with_meta(
                r#"{"io.modelcontextprotocol/protocolVersion":7}"#
            ))
            .ends_with("must be a string")
        );
        assert!(message(&with_meta("[]")).ends_with("params._meta must be an object"));
        assert_eq!(
            check(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#),
            Err(error_codes::INVALID_PARAMS)
        );
    }

    #[mz_ore::test]
    fn test_header_check_rejects_non_ascii() {
        let headers = McpHeaders {
            protocol_version: vec![HeaderValue::from_static(
                ProtocolVersion::V2026_07_28.as_str(),
            )],
            method: vec![HeaderValue::from_bytes(b"tools/list\xff").expect("valid header bytes")],
            name: vec![],
        };
        let err = headers
            .check("tools/list", ToolName::NotToolsCall)
            .expect_err("non-ASCII Mcp-Method");
        assert_eq!(err.error_code(), error_codes::HEADER_MISMATCH);
    }

    #[mz_ore::test]
    fn request_ids_are_strings_or_integers() {
        let parse = |id: &str| serde_json::from_str::<serde_json::Value>(id).expect("valid JSON");
        for id in ["1", "0", "-7", "18446744073709551615", r#""abc""#, r#""""#] {
            assert!(is_valid_request_id(&parse(id)), "{id} is a valid id");
        }
        for id in ["1.5", "1e3", "1.0", "null", "true", "[]", "{}"] {
            assert!(!is_valid_request_id(&parse(id)), "{id} is not a valid id");
        }
    }
}
