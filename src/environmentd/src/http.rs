// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Embedded HTTP server.
//!
//! environmentd embeds an HTTP server for introspection into the running
//! process. At the moment, its primary exports are Prometheus metrics, heap
//! profiles, and catalog dumps.
//!
//! ## Authentication/Authorization flow
//!
//! The server supports several authentication modes, controlled by the
//! configured [`listeners::AuthenticatorKind`]. The general flow is:
//!
//! 1. **Authentication.** An authentication middleware runs on every
//!    protected request and resolves the caller's identity via one of:
//!    - **Credentials in headers.** The caller supplies a username/password or
//!      token in the request headers. Supported by all [`listeners::AuthenticatorKind`]s.
//!    - **Session reuse.** If the caller has an active authenticated session
//!      (established via `POST /api/login`) and has not supplied credentials
//!      in the request headers, the session is reused. Only available for
//!      [`listeners::AuthenticatorKind::Password`] and [`listeners::AuthenticatorKind::Oidc`].
//!    - **Trusted header injection.** A trusted upstream proxy (e.g. Teleport)
//!      may inject the caller's identity into the request headers. Only available
//!      for [`listeners::AuthenticatorKind::None`].
//!
//! 2. **Authorization.** The authentication middleware is followed by an authorization
//!    middleware that checks if the caller's identity is allowed to access the route based on
//!    its [`listeners::AllowedRoles`].
//!
//! 3. **Session initialization.** Once the caller's identity is known, an
//!    adapter session is opened on their behalf. This happens as part of
//!    request processing, after all middleware has run.
//!
//! 4. **Request handling.** The handler executes the request (e.g. runs SQL)
//!    using the initialized adapter session.
//!
//! ### WebSocket
//!
//! The WebSocket flow is identical to the HTTP flow with two differences:
//!
//! - Credentials are not read from request headers. Instead, the first
//!   message sent by the client is treated as the authentication message.
//! - Authorization and session initialization (step 2 and 3) happen inside
//!   the WebSocket handler itself, rather than as separate middleware steps.

// Axum handlers must use async, but often don't actually use `await`.
#![allow(clippy::unused_async)]

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use anyhow::Context;
use axum::error_handling::HandleErrorLayer;
use axum::extract::ws::{Message, WebSocket};
use axum::extract::{ConnectInfo, DefaultBodyLimit, FromRequestParts, Query, Request, State};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Redirect, Response};
use axum::{Extension, Json, Router, routing};
use futures::future::{Shared, TryFutureExt};
use headers::authorization::{Authorization, Basic, Bearer};
use headers::{HeaderMapExt, HeaderName};
use http::header::{AUTHORIZATION, CONTENT_TYPE};
use http::uri::Scheme;
use http::{HeaderMap, HeaderValue, Method, StatusCode, Uri};
use hyper_openssl::SslStream;
use hyper_openssl::client::legacy::MaybeHttpsStream;
use hyper_util::rt::TokioIo;
use mz_adapter::session::{Session as AdapterSession, SessionConfig as AdapterSessionConfig};
use mz_adapter::{
    AdapterError, AdapterNotice, Client, LoginRole, SessionClient, WebhookAppenderCache,
};
use mz_adapter_types::dyncfgs::OIDC_GROUP_CLAIM;
use mz_auth::Authenticated;
use mz_auth::password::Password;
use mz_auth::user::ExternalUserMetadata;
use mz_authenticator::Authenticator;
use mz_controller::ReplicaHttpLocator;
use mz_dyncfg::ConfigSet;
use mz_frontegg_auth::{AuthSessionHandle, Error as FronteggError};
use mz_http_util::DynamicFilterTarget;
use mz_ore::cast::u64_to_usize;
use mz_ore::metrics::MetricsRegistry;
use mz_ore::now::{NowFn, SYSTEM_TIME, epoch_to_uuid_v7};
use mz_ore::str::StrExt;
use mz_pgwire_common::{ConnectionCounter, ConnectionHandle};
use mz_server_core::listeners::{self, AllowedRoles, HttpRoutesEnabled, RouteGroup};
use mz_server_core::{Connection, ConnectionHandler, ReloadingSslContext, Server};
use mz_sql::session::metadata::SessionMetadata;
use mz_sql::session::user::{
    HTTP_DEFAULT_USER, INTERNAL_USER_NAMES, SUPPORT_USER_NAME, SYSTEM_USER_NAME,
};
use mz_sql::session::vars::{Value, Var, VarInput, WELCOME_MESSAGE};
use openssl::ssl::Ssl;
use prometheus::{
    COMPUTE_METRIC_QUERIES, FRONTIER_METRIC_QUERIES, STORAGE_METRIC_QUERIES, USAGE_METRIC_QUERIES,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use thiserror::Error;
use tokio::io::AsyncWriteExt;
use tokio::sync::oneshot::Receiver;
use tokio::sync::{oneshot, watch};
use tokio_metrics::TaskMetrics;
use tower::limit::GlobalConcurrencyLimitLayer;
use tower::{Service, ServiceBuilder};
use tower_http::cors::{AllowOrigin, Any, CorsLayer};
use tower_sessions::{
    MemoryStore as TowerSessionMemoryStore, Session as TowerSession,
    SessionManagerLayer as TowerSessionManagerLayer,
};
use tracing::warn;

use crate::BUILD_INFO;
use crate::deployment::state::DeploymentStateHandle;
use crate::http::sql::{ExistingUser, SqlError};

mod catalog;
mod cluster;
mod console;
mod mcp;
pub mod mcp_metrics;
mod memory;
mod metrics;
mod metrics_public;
mod metrics_viz;
pub(crate) mod oauth_metadata;
mod probe;
mod prometheus;
mod root;
mod sql;
mod webhook;

pub use metrics::Metrics;
pub use sql::{SqlResponse, WebSocketAuth, WebSocketResponse};

/// Maximum allowed size for a request.
pub const MAX_REQUEST_SIZE: usize = u64_to_usize(5 * bytesize::MIB);

/// How long a login session may go unused before it ends.
const SESSION_INACTIVITY_LIMIT: Duration = Duration::from_secs(8 * 3600); // 8 hours

/// How long after login a session ends, however active it is. 24 hours is the
/// overall reauthentication timeout that NIST SP 800-63B-4 recommends for AAL2.
const SESSION_MAX_LIFETIME: Duration = Duration::from_secs(24 * 3600); // 24 hours

const PROFILING_API_ENDPOINTS: &[&str] = &["/memory", "/hierarchical-memory", "/prof/"];

#[derive(Debug)]
pub struct HttpConfig {
    pub source: &'static str,
    pub tls: Option<ReloadingSslContext>,
    pub authenticator_kind: listeners::AuthenticatorKind,
    pub frontegg: Option<mz_frontegg_auth::Authenticator>,
    pub oidc_rx: Delayed<mz_authenticator::GenericOidcAuthenticator>,
    pub adapter_client_rx: Shared<Receiver<Client>>,
    pub allowed_origin: AllowOrigin,
    /// Raw list of allowed CORS origins, used by the MCP endpoints for
    /// server-side Origin validation to defend against DNS rebinding.
    pub allowed_origin_list: Vec<HeaderValue>,
    pub active_connection_counter: ConnectionCounter,
    pub helm_chart_version: Option<String>,
    /// Externally-visible host name for this environment (without scheme).
    ///
    /// Used as the canonical host when constructing absolute URLs that the
    /// server needs to publish (e.g. the OAuth Protected Resource Metadata
    /// `resource` field, RFC 9728). When `None`, callers fall back to the
    /// request's `Host` header, which is correct for unproxied dev setups
    /// but loses fidelity behind a load balancer that rewrites Host.
    /// `X-Forwarded-*` headers are never consulted, see the
    /// `oauth_metadata` module docs.
    pub http_host_name: Option<String>,
    pub frontegg_oauth_issuer_url: Option<String>,
    pub concurrent_webhook_req: Arc<tokio::sync::Semaphore>,
    pub dyncfgs: Arc<ConfigSet>,
    pub metrics: Metrics,
    pub metrics_registry: MetricsRegistry,
    pub mcp_metrics: mcp_metrics::McpMetrics,
    pub oauth_metadata_metrics: oauth_metadata::OauthMetadataMetrics,
    pub internal_route_config: Arc<InternalRouteConfig>,
    pub routes_enabled: HttpRoutesEnabled,
    /// Locator for cluster replica HTTP addresses, used for proxying requests.
    pub replica_http_locator: Arc<ReplicaHttpLocator>,
}

#[derive(Debug, Clone)]
pub struct InternalRouteConfig {
    pub deployment_state_handle: DeploymentStateHandle,
    pub internal_console_redirect_url: Option<String>,
}

#[derive(Clone)]
pub struct WsState {
    frontegg: Option<mz_frontegg_auth::Authenticator>,
    oidc_rx: Delayed<mz_authenticator::GenericOidcAuthenticator>,
    authenticator_kind: listeners::AuthenticatorKind,
    adapter_client_rx: Delayed<mz_adapter::Client>,
    active_connection_counter: ConnectionCounter,
    helm_chart_version: Option<String>,
    allowed_roles: AllowedRoles,
}

#[derive(Clone)]
pub struct WebhookState {
    adapter_client_rx: Delayed<mz_adapter::Client>,
    webhook_cache: WebhookAppenderCache,
    dyncfgs: Arc<ConfigSet>,
}

#[derive(Clone, Debug)]
struct HelmChartVersion(Option<String>);

#[derive(Debug)]
pub struct HttpServer {
    tls: Option<ReloadingSslContext>,
    router: Router,
}

impl HttpServer {
    pub fn new(
        HttpConfig {
            source,
            tls,
            authenticator_kind,
            frontegg,
            oidc_rx,
            adapter_client_rx,
            allowed_origin,
            allowed_origin_list,
            active_connection_counter,
            helm_chart_version,
            http_host_name,
            frontegg_oauth_issuer_url,
            concurrent_webhook_req,
            dyncfgs,
            metrics,
            metrics_registry,
            mcp_metrics,
            oauth_metadata_metrics,
            internal_route_config,
            routes_enabled,
            replica_http_locator,
        }: HttpConfig,
    ) -> HttpServer {
        let tls_enabled = tls.is_some();
        let webhook_cache = WebhookAppenderCache::new();

        // Compute OAuth discovery once per listener so the Bearer challenge
        // and the discovery handler always agree, and the middleware doesn't
        // re-derive (and re-allocate the Frontegg issuer) on each request.
        let oauth_discovery = Arc::new(oauth_metadata::McpOAuthDiscovery::for_authenticator(
            authenticator_kind,
            frontegg_oauth_issuer_url.as_deref(),
        ));

        // Create secure session store and manager
        let session_store = TowerSessionMemoryStore::default();
        let session_layer = TowerSessionManagerLayer::new(session_store)
            .with_secure(tls_enabled) // Enforce HTTPS
            .with_same_site(tower_sessions::cookie::SameSite::Strict) // Prevent CSRF
            .with_http_only(true) // Prevent XSS
            .with_name("mz_session") // Custom cookie name
            .with_path("/"); // Set cookie path

        let frontegg_middleware = frontegg.clone();
        let oidc_middleware_rx = oidc_rx.clone();
        let adapter_client_middleware_rx = adapter_client_rx.clone();
        let auth_middleware = middleware::from_fn(move |req, next| {
            let frontegg = frontegg_middleware.clone();
            let oidc_rx = oidc_middleware_rx.clone();
            let adapter_client_rx = adapter_client_middleware_rx.clone();
            async move {
                http_auth(
                    req,
                    next,
                    tls_enabled,
                    authenticator_kind,
                    frontegg,
                    oidc_rx,
                    adapter_client_rx,
                )
                .await
            }
        });
        let mut router = Router::new();
        let mut base_router = Router::new();
        let cluster_proxy_config = Arc::new(cluster::ClusterProxyConfig::new(Arc::clone(
            &replica_http_locator,
        )));
        if let RouteGroup::Enabled(base_roles) = routes_enabled.base {
            let base_group = Router::new()
                .route(
                    "/",
                    routing::get(move || async move { root::handle_home(routes_enabled).await }),
                )
                .route("/api/sql", routing::post(sql::handle_sql))
                .route("/memory", routing::get(memory::handle_memory))
                .route(
                    "/hierarchical-memory",
                    routing::get(memory::handle_hierarchical_memory),
                )
                .route(
                    "/metrics-viz",
                    routing::get(metrics_viz::handle_metrics_viz),
                )
                .route("/static/{*path}", routing::get(root::handle_static))
                .route(
                    "/metrics/public",
                    routing::get(metrics_public::handle_public_metrics),
                )
                .layer(Extension(metrics_registry.clone()))
                .layer(Extension(Arc::clone(&cluster_proxy_config)))
                .authorize(base_roles);
            base_router = base_router.merge(base_group);

            let mut ws_router = Router::new()
                .route("/api/experimental/sql", routing::get(sql::handle_sql_ws))
                .with_state(WsState {
                    frontegg,
                    oidc_rx: oidc_rx.clone(),
                    authenticator_kind,
                    adapter_client_rx: adapter_client_rx.clone(),
                    active_connection_counter: active_connection_counter.clone(),
                    helm_chart_version: helm_chart_version.clone(),
                    // WS is gated by the base route group, so it enforces the
                    // base group's roles
                    allowed_roles: base_roles,
                });
            if let listeners::AuthenticatorKind::None = authenticator_kind {
                ws_router = ws_router.layer(middleware::from_fn(x_materialize_user_header_auth));
            }
            router = router.merge(ws_router);
        }
        if let RouteGroup::Enabled(profiling_roles) = routes_enabled.profiling {
            let profiling_group = Router::new()
                .nest("/prof/", mz_prof_http::router(&BUILD_INFO))
                .authorize(profiling_roles);
            base_router = base_router.merge(profiling_group);
        }

        if routes_enabled.webhook.is_enabled() {
            let webhook_router = Router::new()
                .route(
                    "/api/webhook/{:database}/{:schema}/{:id}",
                    routing::post(webhook::handle_webhook),
                )
                .with_state(WebhookState {
                    adapter_client_rx: adapter_client_rx.clone(),
                    webhook_cache,
                    dyncfgs,
                })
                .layer(
                    tower_http::decompression::RequestDecompressionLayer::new()
                        .gzip(true)
                        .deflate(true)
                        .br(true)
                        .zstd(true),
                )
                // The webhook handler enforces WEBHOOK_MAX_REQUEST_SIZE_BYTES
                // itself via to_bytes on a raw Body. This disable is defense-in-depth:
                // it only matters if the handler ever returns to a Bytes extractor,
                // which would otherwise inherit the global 5 MiB limit.
                .layer(DefaultBodyLimit::disable())
                .layer(
                    CorsLayer::new()
                        .allow_methods(Method::POST)
                        .allow_origin(AllowOrigin::mirror_request())
                        .allow_headers(Any),
                )
                .layer(
                    ServiceBuilder::new()
                        .layer(HandleErrorLayer::new(handle_load_error))
                        .load_shed()
                        .layer(GlobalConcurrencyLimitLayer::with_semaphore(
                            concurrent_webhook_req,
                        )),
                );
            router = router.merge(webhook_router);
        }

        if let RouteGroup::Enabled(internal_roles) = routes_enabled.internal {
            let console_config = Arc::new(console::ConsoleProxyConfig::new(
                internal_route_config.internal_console_redirect_url.clone(),
                "/internal-console".to_string(),
            ));
            let internal_group = Router::new()
                .route(
                    "/api/opentelemetry/config",
                    routing::put({
                        move |_: axum::Json<DynamicFilterTarget>| async {
                            (
                                StatusCode::BAD_REQUEST,
                                "This endpoint has been replaced. \
                            Use the `opentelemetry_filter` system variable."
                                    .to_string(),
                            )
                        }
                    }),
                )
                .route(
                    "/api/stderr/config",
                    routing::put({
                        move |_: axum::Json<DynamicFilterTarget>| async {
                            (
                                StatusCode::BAD_REQUEST,
                                "This endpoint has been replaced. \
                            Use the `log_filter` system variable."
                                    .to_string(),
                            )
                        }
                    }),
                )
                .route("/api/tracing", routing::get(mz_http_util::handle_tracing))
                .route(
                    "/api/catalog/dump",
                    routing::get(catalog::handle_catalog_dump),
                )
                .route(
                    "/api/catalog/check",
                    routing::get(catalog::handle_catalog_check),
                )
                .route(
                    "/api/catalog/inject-audit-events",
                    routing::post(catalog::handle_inject_audit_events),
                )
                .route(
                    "/api/coordinator/check",
                    routing::get(catalog::handle_coordinator_check),
                )
                .route(
                    "/api/coordinator/dump",
                    routing::get(catalog::handle_coordinator_dump),
                )
                .route(
                    "/internal-console",
                    routing::get(|| async { Redirect::temporary("/internal-console/") }),
                )
                .route(
                    "/internal-console/{*path}",
                    routing::get(console::handle_internal_console)
                        .post(console::handle_internal_console),
                )
                .route(
                    "/internal-console/",
                    routing::get(console::handle_internal_console)
                        .post(console::handle_internal_console),
                )
                // Cluster HTTP proxy routes.
                .route("/clusters", routing::get(cluster::handle_clusters))
                .route(
                    "/api/cluster/{:cluster_id}/replica/{:replica_id}/process/{:process}/",
                    routing::any(cluster::handle_cluster_proxy_root),
                )
                .route(
                    "/api/cluster/{:cluster_id}/replica/{:replica_id}/process/{:process}/{*path}",
                    routing::any(cluster::handle_cluster_proxy),
                )
                .layer(Extension(console_config))
                .layer(Extension(Arc::clone(&cluster_proxy_config)))
                .authorize(internal_roles);
            base_router = base_router.merge(internal_group);

            let leader_router = Router::new()
                .route("/api/leader/status", routing::get(handle_leader_status))
                .route("/api/leader/promote", routing::post(handle_leader_promote))
                .route(
                    "/api/leader/skip-catchup",
                    routing::post(handle_leader_skip_catchup),
                )
                .authorize(internal_roles)
                .layer(auth_middleware.clone())
                .with_state(internal_route_config.deployment_state_handle.clone());
            router = router.merge(leader_router);
        }

        if let RouteGroup::Enabled(metrics_roles) = routes_enabled.metrics {
            // Clone into the closure so the outer `metrics_registry` binding
            // stays available for other route blocks below (e.g. MCP metric
            // registration).
            let metrics_registry_for_handler = metrics_registry.clone();
            let metrics_router = Router::new()
                .route(
                    "/metrics",
                    routing::get(move |headers: HeaderMap| async move {
                        mz_http_util::handle_prometheus(&metrics_registry_for_handler, headers)
                            .await
                    }),
                )
                .route(
                    "/metrics/mz_usage",
                    routing::get(|client: AuthedClient, headers: HeaderMap| async move {
                        let registry = sql::handle_promsql(client, USAGE_METRIC_QUERIES).await;
                        mz_http_util::handle_prometheus(&registry, headers).await
                    }),
                )
                .route(
                    "/metrics/mz_frontier",
                    routing::get(|client: AuthedClient, headers: HeaderMap| async move {
                        let registry = sql::handle_promsql(client, FRONTIER_METRIC_QUERIES).await;
                        mz_http_util::handle_prometheus(&registry, headers).await
                    }),
                )
                .route(
                    "/metrics/mz_compute",
                    routing::get(|client: AuthedClient, headers: HeaderMap| async move {
                        let registry = sql::handle_promsql(client, COMPUTE_METRIC_QUERIES).await;
                        mz_http_util::handle_prometheus(&registry, headers).await
                    }),
                )
                .route(
                    "/metrics/mz_storage",
                    routing::get(|client: AuthedClient, headers: HeaderMap| async move {
                        let registry = sql::handle_promsql(client, STORAGE_METRIC_QUERIES).await;
                        mz_http_util::handle_prometheus(&registry, headers).await
                    }),
                )
                .route(
                    "/api/livez",
                    routing::get(mz_http_util::handle_liveness_check),
                )
                .route("/api/readyz", routing::get(probe::handle_ready))
                .authorize(metrics_roles)
                .layer(auth_middleware.clone())
                .layer(Extension(adapter_client_rx.clone()))
                .layer(Extension(active_connection_counter.clone()))
                .layer(Extension(HelmChartVersion(helm_chart_version.clone())));
            router = router.merge(metrics_router);
        }

        if routes_enabled.console_config.is_enabled() {
            let console_config_router = Router::new()
                .route(
                    "/api/console/config",
                    routing::get(console::handle_console_config),
                )
                .layer(Extension(adapter_client_rx.clone()))
                .layer(Extension(active_connection_counter.clone()));
            router = router.merge(console_config_router);
        }

        // MCP (Model Context Protocol) endpoints
        if routes_enabled.mcp_agent.is_enabled()
            || routes_enabled.mcp_developer.is_enabled()
            || routes_enabled.mcp.is_enabled()
        {
            use tracing::info;

            // RFC 9728 Protected Resource Metadata. Public route: MCP
            // clients fetch it before they have a token. Sits on its own
            // router so the auth middleware never runs on it. The handler
            // 404s when the listener does not advertise OAuth (see
            // `McpOAuthDiscovery`) or `oidc_issuer` is unset, so it is safe
            // to enable unconditionally whenever MCP is enabled.
            // RFC 9728 §3.1 lets clients look up per-resource metadata
            // via a path-suffixed well-known URI before falling back to
            // the bare one. The MCP endpoints share an identical
            // metadata view, so we serve the same handler at every path.
            let oauth_metadata_router = Router::new()
                .route(
                    oauth_metadata::PROTECTED_RESOURCE_METADATA_PATH,
                    routing::get(oauth_metadata::handle_protected_resource_metadata),
                )
                .route(
                    oauth_metadata::PROTECTED_RESOURCE_METADATA_PATH_UNIFIED,
                    routing::get(oauth_metadata::handle_protected_resource_metadata),
                )
                .route(
                    oauth_metadata::PROTECTED_RESOURCE_METADATA_PATH_AGENT,
                    routing::get(oauth_metadata::handle_protected_resource_metadata),
                )
                .route(
                    oauth_metadata::PROTECTED_RESOURCE_METADATA_PATH_DEVELOPER,
                    routing::get(oauth_metadata::handle_protected_resource_metadata),
                )
                .layer(Extension(adapter_client_rx.clone()))
                .layer(Extension(oauth_metadata::McpOAuthConfig {
                    http_host_name: http_host_name.clone(),
                    discovery: Arc::clone(&oauth_discovery),
                }))
                .layer(Extension(oauth_metadata_metrics.clone()));
            router = router.merge(oauth_metadata_router);

            let mut mcp_router = Router::new();

            if let RouteGroup::Enabled(mcp_agent_roles) = routes_enabled.mcp_agent {
                info!("Enabling MCP agent endpoint: /api/mcp/agent");
                let agent_router = Router::new()
                    .route(
                        "/api/mcp/agent",
                        routing::post(mcp::handle_mcp_agent)
                            .get(mcp::handle_mcp_method_not_allowed),
                    )
                    .authorize(mcp_agent_roles);
                mcp_router = mcp_router.merge(agent_router);
            }

            if let RouteGroup::Enabled(mcp_developer_roles) = routes_enabled.mcp_developer {
                info!("Enabling MCP developer endpoint: /api/mcp/developer");
                let developer_router = Router::new()
                    .route(
                        "/api/mcp/developer",
                        routing::post(mcp::handle_mcp_developer)
                            .get(mcp::handle_mcp_method_not_allowed),
                    )
                    .authorize(mcp_developer_roles);
                mcp_router = mcp_router.merge(developer_router);
            }

            if let RouteGroup::Enabled(mcp_roles) = routes_enabled.mcp {
                info!("Enabling MCP endpoint: /api/mcp");
                let unified_router = Router::new()
                    .route(
                        "/api/mcp",
                        routing::post(mcp::handle_mcp_unified)
                            .get(mcp::handle_mcp_method_not_allowed),
                    )
                    .authorize(mcp_roles);
                mcp_router = mcp_router.merge(unified_router);
            }

            // The MCP handlers perform a server-side Origin check against this
            // allowlist to defend against DNS rebinding attacks (see
            // database-issues#11311). The CorsLayer alone is not enough: in a
            // DNS rebinding attack the browser considers the request
            // same-origin, so no preflight fires and CORS enforcement is
            // bypassed.
            let mcp_allowed_origins = Arc::new(allowed_origin_list.clone());
            mcp_router = mcp_router
                .layer(auth_middleware.clone())
                .layer(Extension(oauth_metadata::McpOAuthConfig {
                    http_host_name: http_host_name.clone(),
                    discovery: Arc::clone(&oauth_discovery),
                }))
                .layer(Extension(adapter_client_rx.clone()))
                .layer(Extension(active_connection_counter.clone()))
                .layer(Extension(HelmChartVersion(helm_chart_version.clone())))
                .layer(Extension(mcp_allowed_origins))
                .layer(Extension(mcp_metrics))
                .layer(
                    CorsLayer::new()
                        .allow_methods(Method::POST)
                        .allow_origin(allowed_origin.clone())
                        // The transport's own request headers, which a browser
                        // client on an allowed origin must be able to send.
                        .allow_headers([
                            AUTHORIZATION,
                            CONTENT_TYPE,
                            HeaderName::from_static("mcp-protocol-version"),
                            HeaderName::from_static("mcp-method"),
                            HeaderName::from_static("mcp-name"),
                        ]),
                );
            // Trust `x-materialize-user` injected by an upstream proxy on
            // listeners without HTTP auth, matching `base_router` and
            // `ws_router` (CLO-158).
            if let listeners::AuthenticatorKind::None = authenticator_kind {
                mcp_router = mcp_router.layer(middleware::from_fn(x_materialize_user_header_auth));
            }
            router = router.merge(mcp_router);
        }

        base_router = base_router
            .layer(auth_middleware.clone())
            .layer(Extension(adapter_client_rx.clone()))
            .layer(Extension(active_connection_counter.clone()))
            .layer(Extension(HelmChartVersion(helm_chart_version)))
            .layer(
                CorsLayer::new()
                    .allow_credentials(false)
                    .allow_headers([
                        AUTHORIZATION,
                        CONTENT_TYPE,
                        HeaderName::from_static("x-materialize-version"),
                    ])
                    .allow_methods(Any)
                    .allow_origin(allowed_origin)
                    .expose_headers(Any)
                    .max_age(Duration::from_secs(60) * 60),
            );

        match authenticator_kind {
            listeners::AuthenticatorKind::Password | listeners::AuthenticatorKind::Oidc => {
                base_router = base_router.layer(session_layer.clone());

                let login_router = Router::new()
                    .route("/api/login", routing::post(handle_login))
                    .route("/api/logout", routing::post(handle_logout))
                    .layer(Extension(adapter_client_rx));
                router = router.merge(login_router).layer(session_layer);
            }
            listeners::AuthenticatorKind::None => {
                base_router =
                    base_router.layer(middleware::from_fn(x_materialize_user_header_auth));
            }
            _ => {}
        }

        router = router
            .merge(base_router)
            .apply_default_layers(source, metrics);

        HttpServer { tls, router }
    }
}

impl Server for HttpServer {
    const NAME: &'static str = "http";

    fn handle_connection(
        &self,
        conn: Connection,
        _tokio_metrics_intervals: impl Iterator<Item = TaskMetrics> + Send + 'static,
    ) -> ConnectionHandler {
        let router = self.router.clone();
        let tls_context = self.tls.clone();
        let mut conn = TokioIo::new(conn);

        Box::pin(async {
            let direct_peer_addr = conn.inner().peer_addr().context("fetching peer addr")?;
            let peer_addr = conn
                .inner_mut()
                .take_proxy_header_address()
                .await
                .map(|a| a.source)
                .unwrap_or(direct_peer_addr);

            let (conn, conn_protocol) = match tls_context {
                Some(tls_context) => {
                    let mut ssl_stream = SslStream::new(Ssl::new(&tls_context.get())?, conn)?;
                    if let Err(e) = Pin::new(&mut ssl_stream).accept().await {
                        let _ = ssl_stream.get_mut().inner_mut().shutdown().await;
                        return Err(e.into());
                    }
                    (MaybeHttpsStream::Https(ssl_stream), ConnProtocol::Https)
                }
                _ => (MaybeHttpsStream::Http(conn), ConnProtocol::Http),
            };
            let mut make_tower_svc = router
                .layer(Extension(conn_protocol))
                .into_make_service_with_connect_info::<SocketAddr>();
            let tower_svc = make_tower_svc.call(peer_addr).await.unwrap();
            let hyper_svc = hyper::service::service_fn(|req| tower_svc.clone().call(req));
            let http = hyper::server::conn::http1::Builder::new();
            http.serve_connection(conn, hyper_svc)
                .with_upgrades()
                .err_into()
                .await
        })
    }
}

pub async fn handle_leader_status(
    State(deployment_state_handle): State<DeploymentStateHandle>,
) -> impl IntoResponse {
    let status = deployment_state_handle.status();
    (StatusCode::OK, Json(json!({ "status": status })))
}

pub async fn handle_leader_promote(
    State(deployment_state_handle): State<DeploymentStateHandle>,
) -> impl IntoResponse {
    match deployment_state_handle.try_promote() {
        Ok(()) => {
            // TODO(benesch): the body here is redundant. Should just return
            // 204.
            let status = StatusCode::OK;
            let body = Json(json!({
                "result": "Success",
            }));
            (status, body)
        }
        Err(()) => {
            // TODO(benesch): the nesting here is redundant given the error
            // code. Should just return the `{"message": "..."}` object.
            let status = StatusCode::BAD_REQUEST;
            let body = Json(json!({
                "result": {"Failure": {"message": "cannot promote leader while initializing"}},
            }));
            (status, body)
        }
    }
}

pub async fn handle_leader_skip_catchup(
    State(deployment_state_handle): State<DeploymentStateHandle>,
) -> impl IntoResponse {
    match deployment_state_handle.try_skip_catchup() {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(()) => {
            let status = StatusCode::BAD_REQUEST;
            let body = Json(json!({
                "message": "cannot skip catchup in this phase of initialization; try again later",
            }));
            (status, body).into_response()
        }
    }
}

async fn x_materialize_user_header_auth(mut req: Request, next: Next) -> impl IntoResponse {
    // TODO migrate teleport to basic auth and remove this.
    if let Some(username) = req.headers().get("x-materialize-user").map(|h| h.to_str()) {
        let username = match username {
            Ok(name @ (SUPPORT_USER_NAME | SYSTEM_USER_NAME)) => name.to_string(),
            _ => {
                return Err(AuthError::MismatchedUser(format!(
                    "user specified in x-materialize-user must be {SUPPORT_USER_NAME} or {SYSTEM_USER_NAME}"
                )));
            }
        };
        // Authorization runs later: for HTTP routes
        // in the `http_authz` middleware, and for WebSocket connections inside
        // `init_ws`. This middleware only resolves the injected identity.
        req.extensions_mut().insert(AuthedUser {
            name: username,
            external_metadata_rx: None,
            authenticated: Authenticated,
            authenticator_kind: mz_auth::AuthenticatorKind::None,
            groups: None,
            frontegg_session: None,
        });
    }
    Ok(next.run(req).await)
}

pub(crate) type Delayed<T> = Shared<oneshot::Receiver<T>>;

/// Resolve the dyncfg-configured group claim path from a delayed adapter
/// client. Callers must already have driven `adapter_client_rx` to readiness
/// (e.g. via `get_authenticator`), so the await here is non-blocking.
async fn group_claim_for(adapter_client_rx: &Delayed<Client>) -> String {
    let client = adapter_client_rx
        .clone()
        .await
        .expect("adapter client receiver dropped");
    OIDC_GROUP_CLAIM.get(client.get_system_vars().await.dyncfgs())
}

#[derive(Clone)]
enum ConnProtocol {
    Http,
    Https,
}

/// The `allowed_roles` policy for a route group, attached as a request
/// extension on each authenticated route group and read by [`http_authz`].
#[derive(Clone, Copy)]
struct RouteAllowedRoles(AllowedRoles);

/// Router extension for attaching the authorization middleware.
trait AuthzRouterExt {
    fn authorize(self, roles: AllowedRoles) -> Self;
}

impl<S> AuthzRouterExt for Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    fn authorize(self, roles: AllowedRoles) -> Router<S> {
        // Adds the `RouteAllowedRoles` extension to the request such that
        // `http_authz` knows which roles to check for a RouteGroup.
        self.layer(middleware::from_fn(http_authz))
            .layer(Extension(RouteAllowedRoles(roles)))
    }
}

#[derive(Clone, Debug)]
pub struct AuthedUser {
    name: String,
    external_metadata_rx: Option<watch::Receiver<ExternalUserMetadata>>,
    authenticated: Authenticated,
    authenticator_kind: mz_auth::AuthenticatorKind,
    /// Groups from JWT claims for OIDC group-to-role sync.
    groups: Option<Vec<String>>,
    /// The refreshing Frontegg session behind an app-password login.
    frontegg_session: Option<AuthSessionHandle>,
}

pub struct AuthedClient {
    pub client: SessionClient,
    pub connection_guard: Option<ConnectionHandle>,
    pub frontegg_session: Option<AuthSessionHandle>,
}

impl AuthedClient {
    async fn new<F>(
        adapter_client: &Client,
        user: AuthedUser,
        peer_addr: IpAddr,
        active_connection_counter: ConnectionCounter,
        helm_chart_version: Option<String>,
        session_config: F,
        options: BTreeMap<String, String>,
        now: NowFn,
    ) -> Result<Self, AdapterError>
    where
        F: FnOnce(&mut AdapterSession),
    {
        let frontegg_session = user.frontegg_session;
        let conn_id = adapter_client.new_conn_id()?;
        let mut session = adapter_client.new_session(
            AdapterSessionConfig {
                conn_id,
                uuid: epoch_to_uuid_v7(&(now)()),
                user: user.name,
                client_ip: Some(peer_addr),
                external_metadata_rx: user.external_metadata_rx,
                helm_chart_version,
                authenticator_kind: user.authenticator_kind,
                groups: user.groups,
            },
            user.authenticated,
        );
        let connection_guard = active_connection_counter.allocate_connection(session.user())?;

        session_config(&mut session);
        if !options.is_empty() {
            let system_vars = adapter_client.get_system_vars().await;
            for (key, val) in options {
                const LOCAL: bool = false;
                if let Err(err) =
                    session
                        .vars_mut()
                        .set(&system_vars, &key, VarInput::Flat(&val), LOCAL)
                {
                    session.add_notice(AdapterNotice::BadStartupSetting {
                        name: key.to_string(),
                        reason: err.to_string(),
                    })
                }
            }
        }
        let adapter_client = adapter_client.startup(session).await?;
        Ok(AuthedClient {
            client: adapter_client,
            connection_guard,
            frontegg_session,
        })
    }
}

impl<S> FromRequestParts<S> for AuthedClient
where
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request_parts(
        req: &mut http::request::Parts,
        state: &S,
    ) -> Result<Self, Self::Rejection> {
        #[derive(Debug, Default, Deserialize)]
        struct Params {
            #[serde(default)]
            options: String,
        }
        let params: Query<Params> = Query::from_request_parts(req, state)
            .await
            .unwrap_or_default();

        let peer_addr = req
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .expect("ConnectInfo extension guaranteed to exist")
            .0
            .ip();

        let user = req.extensions.get::<AuthedUser>().unwrap();
        let adapter_client = req
            .extensions
            .get::<Delayed<mz_adapter::Client>>()
            .unwrap()
            .clone();
        let adapter_client = adapter_client.await.map_err(|_| {
            (StatusCode::INTERNAL_SERVER_ERROR, "adapter client missing").into_response()
        })?;
        let active_connection_counter = req.extensions.get::<ConnectionCounter>().unwrap();
        let helm_chart_version = req
            .extensions
            .get::<HelmChartVersion>()
            .map(|h| h.0.clone())
            .unwrap_or(None);

        let options = if params.options.is_empty() {
            // It's possible 'options' simply wasn't provided, we don't want that to
            // count as a failure to deserialize
            BTreeMap::<String, String>::default()
        } else {
            match serde_json::from_str(&params.options) {
                Ok(options) => options,
                Err(_e) => {
                    // If we fail to deserialize options, fail the request.
                    let code = StatusCode::BAD_REQUEST;
                    let msg = format!("Failed to deserialize {} map", "options".quoted());
                    return Err((code, msg).into_response());
                }
            }
        };

        let client = AuthedClient::new(
            &adapter_client,
            user.clone(),
            peer_addr,
            active_connection_counter.clone(),
            helm_chart_version,
            |session| {
                session
                    .vars_mut()
                    .set_default(WELCOME_MESSAGE.name(), VarInput::Flat(&false.format()))
                    .expect("known to exist")
            },
            options,
            SYSTEM_TIME.clone(),
        )
        .await
        .map_err(|e| {
            let status = match e {
                AdapterError::UserSessionsDisallowed | AdapterError::NetworkPolicyDenied(_) => {
                    StatusCode::FORBIDDEN
                }
                AdapterError::AuthenticationError(_) => {
                    return AuthError::InvalidCredentials.into_response();
                }
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            (status, Json(SqlError::from(e))).into_response()
        })?;

        Ok(client)
    }
}

/// Per-request decision about which `WWW-Authenticate` challenges to emit
/// on a 401, computed by the auth middleware.
///
/// Carries both the `Basic` toggle, which the SQL HTTP layer also uses, and
/// an optional `Bearer` challenge with a
/// `resource_metadata` URL per RFC 9728. The Bearer challenge is only set on
/// routes that attach an [`oauth_metadata::McpOAuthConfig`] extension; other
/// routes emit only `Basic` so their behavior is unchanged.
#[derive(Debug, Clone, Default)]
pub(crate) struct WwwAuthenticateChallenges {
    /// Whether to emit `WWW-Authenticate: Basic realm=Materialize`.
    pub include_basic: bool,
    /// If `Some`, also emit `WWW-Authenticate: Bearer
    /// resource_metadata="<url>"`. The URL points at this server's RFC 9728
    /// Protected Resource Metadata document, which advertises the
    /// authorization server the client should use.
    pub bearer_resource_metadata: Option<String>,
    /// If `Some`, also emit `scope="<scope>"` inside the Bearer challenge.
    /// Tells clients which OAuth scope to request a token with for this
    /// resource. Only set in conjunction with `bearer_resource_metadata`
    /// (a scope challenge with no resource hint would be confusing).
    pub bearer_scope: Option<&'static str>,
}

#[derive(Debug, Error)]
pub(crate) enum AuthError {
    #[error("role dissallowed")]
    RoleDisallowed(String),
    #[error("{0}")]
    Frontegg(#[from] FronteggError),
    #[error("missing authorization header")]
    MissingHttpAuthentication {
        challenges: WwwAuthenticateChallenges,
    },
    #[error("{0}")]
    MismatchedUser(String),
    #[error("session expired")]
    SessionExpired,
    #[error("session's role or password changed since login")]
    SessionRevoked,
    #[error("failed to update session")]
    FailedToUpdateSession,
    #[error("invalid credentials")]
    InvalidCredentials,
    /// Payload is `OidcError`'s sanitized `Display` (no expected-values leaks).
    #[error("{0}")]
    OidcFailed(String),
}

impl IntoResponse for AuthError {
    fn into_response(self) -> Response {
        warn!("HTTP request failed authentication: {}", self);
        let mut headers = HeaderMap::new();
        // We omit most detail from the error message we send to the client, to
        // avoid giving attackers unnecessary information. `OidcFailed` is the
        // exception: its payload is a sanitized `OidcError::Display` that the
        // console embeds in the login-page error.
        let body = match &self {
            // Bearer goes first so OAuth-aware clients see it before the
            // Basic fallback. RFC 7235 allows emitting multiple
            // `WWW-Authenticate` headers; we use one per scheme so each
            // challenge is unambiguously framed; some parsers struggle
            // with multiple schemes on a single header value.
            AuthError::MissingHttpAuthentication { challenges } => {
                if let Some(resource_metadata) = &challenges.bearer_resource_metadata {
                    // `scope` is hard-coded to a vetted constant
                    // (`MCP_SCOPE`); only `resource_metadata` is derived
                    // from a header value, and `resolve_host` has already
                    // round-tripped it through the URI grammar. The quoted
                    // form follows RFC 6749 §3.3 / RFC 6750 §3.
                    let value = match &challenges.bearer_scope {
                        Some(scope) => format!(
                            "Bearer scope=\"{scope}\", resource_metadata=\"{resource_metadata}\"",
                        ),
                        None => format!("Bearer resource_metadata=\"{resource_metadata}\""),
                    };
                    match HeaderValue::from_str(&value) {
                        Ok(v) => {
                            headers.append(http::header::WWW_AUTHENTICATE, v);
                        }
                        Err(e) => {
                            warn!(
                                "skipping Bearer WWW-Authenticate challenge: invalid header \
                                 value derived from resource_metadata={resource_metadata:?}: {e}",
                            );
                        }
                    }
                }
                if challenges.include_basic {
                    headers.append(
                        http::header::WWW_AUTHENTICATE,
                        HeaderValue::from_static("Basic realm=Materialize"),
                    );
                }
                "unauthorized".to_string()
            }
            AuthError::OidcFailed(message) => message.clone(),
            _ => "unauthorized".to_string(),
        };
        (StatusCode::UNAUTHORIZED, headers, body).into_response()
    }
}

// Simplified login handler
pub async fn handle_login(
    session: Option<Extension<TowerSession>>,
    Extension(adapter_client_rx): Extension<Delayed<Client>>,
    Json(LoginCredentials { username, password }): Json<LoginCredentials>,
) -> impl IntoResponse {
    // The listener's `allowed_roles` policy is not enforced here. Login only
    // mints a session. Authorization runs per request in the `http_authz`
    // middleware (and in `init_ws` for WebSocket), so a session for a
    // disallowed role cannot actually reach any route.
    let Ok(adapter_client) = adapter_client_rx.clone().await else {
        return StatusCode::INTERNAL_SERVER_ERROR;
    };
    // This must happen before the password is checked. If the role or password
    // changes in between, the session records the old state and gets rejected.
    // In the other order it would record a password that was never presented.
    let login_role = match adapter_client.role_can_login(&username).await {
        Ok(login_role) => login_role,
        Err(err) => {
            warn!(?err, "HTTP login failed authentication");
            return StatusCode::UNAUTHORIZED;
        }
    };
    let authenticated = match adapter_client.authenticate(&username, &password).await {
        Ok(authenticated) => authenticated,
        Err(err) => {
            warn!(?err, "HTTP login failed authentication");
            return StatusCode::UNAUTHORIZED;
        }
    };
    // Create session data
    let session_data = TowerSessionData {
        username,
        login_role,
        created_at: SystemTime::now(),
        last_activity: SystemTime::now(),
        authenticated,
        authenticator_kind: mz_auth::AuthenticatorKind::Password,
    };
    // Store session data
    let session = session.and_then(|Extension(session)| Some(session));
    let Some(session) = session else {
        return StatusCode::INTERNAL_SERVER_ERROR;
    };
    match session.insert("data", &session_data).await {
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR,
        Ok(_) => StatusCode::OK,
    }
}

// Simplified logout handler
pub async fn handle_logout(session: Option<Extension<TowerSession>>) -> impl IntoResponse {
    let session = session.and_then(|Extension(session)| Some(session));
    let Some(session) = session else {
        return StatusCode::INTERNAL_SERVER_ERROR;
    };
    // Delete session
    match session.delete().await {
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR,
        Ok(_) => StatusCode::OK,
    }
}

/// Authentication middleware.
async fn http_auth(
    mut req: Request,
    next: Next,
    tls_enabled: bool,
    authenticator_kind: listeners::AuthenticatorKind,
    frontegg: Option<mz_frontegg_auth::Authenticator>,
    oidc_rx: Delayed<mz_authenticator::GenericOidcAuthenticator>,
    adapter_client_rx: Delayed<Client>,
) -> Result<impl IntoResponse, AuthError> {
    let creds = if let Some(basic) = req.headers().typed_get::<Authorization<Basic>>() {
        Some(Credentials::Password {
            username: basic.username().to_owned(),
            password: Password(basic.password().to_owned()),
        })
    } else if let Some(bearer) = req.headers().typed_get::<Authorization<Bearer>>() {
        Some(Credentials::Token {
            token: bearer.token().to_owned(),
        })
    } else {
        None
    };

    // Reuses an authenticated session if one already exists.
    // If credentials are provided, we perform a new authentication,
    // separate from the existing session.
    if creds.is_none()
        && let Some((session, session_data)) =
            maybe_get_authenticated_session(req.extensions().get::<TowerSession>()).await
    {
        let user = ensure_session_valid(session, session_data, &adapter_client_rx).await?;
        // Authorization runs next in the `http_authz` middleware, which reads
        // this `AuthedUser` and the route's `RouteAllowedRoles`.
        req.extensions_mut().insert(user);
        return Ok(next.run(req).await);
    }

    // First, extract the username from the certificate, validating that the
    // connection matches the TLS configuration along the way.
    // Fall back to existing authentication methods.
    let conn_protocol = req.extensions().get::<ConnProtocol>().unwrap();
    match (tls_enabled, &conn_protocol) {
        (false, ConnProtocol::Http) => {}
        (false, ConnProtocol::Https { .. }) => unreachable!(),
        (true, ConnProtocol::Http) => {
            let mut parts = req.uri().clone().into_parts();
            parts.scheme = Some(Scheme::HTTPS);
            return Ok(Redirect::permanent(
                &Uri::from_parts(parts)
                    .expect("it was already a URI, just changed the scheme")
                    .to_string(),
            )
            .into_response());
        }
        (true, ConnProtocol::Https { .. }) => {}
    }
    // If we've already passed some other auth, just use that.
    if req.extensions().get::<AuthedUser>().is_some() {
        return Ok(next.run(req).await);
    }

    let path = req.uri().path();
    // Routes that advertise OAuth opt in by attaching an `McpOAuthConfig`
    // extension; the middleware stays path-agnostic. Routes that opt in also
    // get a `Basic` challenge so existing curl/Bearer-already users still see
    // a usable challenge. See `crate::http::oauth_metadata` for the discovery
    // document; the challenge and the discovery handler read the same
    // `McpOAuthConfig`, so they emit the same authorization server and the
    // same host for a given listener.
    let oauth_config = req
        .extensions()
        .get::<oauth_metadata::McpOAuthConfig>()
        .cloned();
    let include_basic = path == "/"
        || PROFILING_API_ENDPOINTS
            .iter()
            .any(|prefix| path.starts_with(prefix))
        || oauth_config.is_some();
    let (bearer_resource_metadata, bearer_scope) = if let Some(config) = &oauth_config
        && config.discovery.is_enabled()
    {
        (
            oauth_metadata::metadata_url(&req, config.http_host_name.as_deref()),
            Some(config.scope()),
        )
    } else {
        (None, None)
    };
    let challenges = WwwAuthenticateChallenges {
        include_basic,
        bearer_resource_metadata,
        bearer_scope,
    };
    let authenticator = get_authenticator(
        authenticator_kind,
        creds.as_ref(),
        frontegg,
        &oidc_rx,
        &adapter_client_rx,
    )
    .await;

    // Only the Frontegg arm consumes `group_claim`; resolving it requires a
    // coordinator round-trip (`Command::GetSystemVars`), so skip it for
    // None/Password/OIDC paths. Otherwise unauth'd probes like `/api/livez`,
    // `/api/readyz`, and `/metrics` on a `None`-auth listener would couple
    // liveness to coordinator health. Mirrors the pgwire path.
    let group_claim = if matches!(authenticator, Authenticator::Frontegg(_)) {
        Some(group_claim_for(&adapter_client_rx).await)
    } else {
        None
    };
    let user = auth(&authenticator, creds, &challenges, group_claim.as_deref()).await?;

    // Add the authenticated user as an extension so downstream handlers can
    // inspect it if necessary.
    req.extensions_mut().insert(user);

    // Run the request.
    Ok(next.run(req).await)
}

/// Authorization middleware. Enforces the route group's `allowed_roles` policy
/// against the authenticated user.
///
/// Layered immediately inside [`http_auth`] on every authenticated route group,
/// always paired with a [`RouteAllowedRoles`] extension. By that wiring both the
/// `AuthedUser` (from `http_auth`) and the `RouteAllowedRoles` extension are
/// present whenever this runs. A missing extension is a wiring bug, so we fail
/// closed rather than skip the check.
async fn http_authz(req: Request, next: Next) -> Result<impl IntoResponse, AuthError> {
    match (
        req.extensions().get::<AuthedUser>(),
        req.extensions().get::<RouteAllowedRoles>().copied(),
    ) {
        (Some(user), Some(RouteAllowedRoles(allowed_roles))) => {
            check_role_allowed(&user.name, allowed_roles)?;
            Ok(next.run(req).await)
        }
        _ => {
            warn!("http_authz missing AuthedUser or RouteAllowedRoles extension; denying request");
            Err(AuthError::RoleDisallowed("<unknown>".to_string()))
        }
    }
}

async fn init_ws(
    WsState {
        frontegg,
        oidc_rx,
        authenticator_kind,
        adapter_client_rx,
        active_connection_counter,
        helm_chart_version,
        allowed_roles,
    }: WsState,
    existing_user: Option<ExistingUser>,
    peer_addr: IpAddr,
    ws: &mut WebSocket,
) -> Result<AuthedClient, anyhow::Error> {
    // TODO: Add a timeout here to prevent resource leaks by clients that
    // connect then never send a message.
    let ws_auth: WebSocketAuth = loop {
        let init_msg = ws.recv().await.ok_or_else(|| anyhow::anyhow!("closed"))??;
        match init_msg {
            Message::Text(data) => break serde_json::from_str(&data)?,
            Message::Binary(data) => break serde_json::from_slice(&data)?,
            // Handled automatically by the server.
            Message::Ping(_) => {
                continue;
            }
            Message::Pong(_) => {
                continue;
            }
            Message::Close(_) => {
                anyhow::bail!("closed");
            }
        }
    };

    // If credentials are provided, we perform a new authentication,
    // separate from the existing session.
    let (creds, options) = match ws_auth {
        WebSocketAuth::Basic {
            user,
            password,
            options,
        } => {
            let creds = Credentials::Password {
                username: user,
                password,
            };
            (Some(creds), options)
        }
        WebSocketAuth::Bearer { token, options } => {
            let creds = Credentials::Token { token };
            (Some(creds), options)
        }
        WebSocketAuth::OptionsOnly { options } => (None, options),
    };

    let user = match (existing_user, creds) {
        (Some(ExistingUser::XMaterializeUserHeader(_)), Some(_creds)) => {
            warn!("Unexpected bearer or basic auth provided when using user header");
            anyhow::bail!("unexpected")
        }
        (Some(ExistingUser::Session(user, login_role)), None) => {
            // The session was checked before the upgrade, but the client can
            // wait arbitrarily long before it sends its first message.
            let adapter_client = adapter_client_rx.clone().await?;
            ensure_login_role_unchanged(&adapter_client, &user.name, &login_role).await?;
            user
        }
        (Some(ExistingUser::XMaterializeUserHeader(user)), None) => user,
        (_, Some(creds)) => {
            let authenticator = get_authenticator(
                authenticator_kind,
                Some(&creds),
                frontegg,
                &oidc_rx,
                &adapter_client_rx,
            )
            .await;
            // WebSocket init: no 401-with-challenge contract, the
            // client is reading WS frames, not parsing HTTP headers, so
            // we just suppress challenge emission entirely.
            let no_challenges = WwwAuthenticateChallenges::default();
            // See `http_auth`: only Frontegg uses `group_claim`, and the
            // fetch costs a coordinator round-trip.
            let group_claim = if matches!(authenticator, Authenticator::Frontegg(_)) {
                Some(group_claim_for(&adapter_client_rx).await)
            } else {
                None
            };
            let user = auth(
                &authenticator,
                Some(creds),
                &no_challenges,
                group_claim.as_deref(),
            )
            .await?;
            user
        }
        (None, None) => anyhow::bail!("expected auth information"),
    };

    // Authorization. WebSocket connections authenticate after the HTTP upgrade
    // (by reading the first frame), so the `http_authz` middleware cannot cover
    // them. Enforce the authorization here instead, once, for every way
    // the user was resolved above (session, injected header, or credentials).
    check_role_allowed(&user.name, allowed_roles)?;

    let client = AuthedClient::new(
        &adapter_client_rx.clone().await?,
        user,
        peer_addr,
        active_connection_counter.clone(),
        helm_chart_version.clone(),
        |_session| (),
        options,
        SYSTEM_TIME.clone(),
    )
    .await?;

    Ok(client)
}

enum Credentials {
    Password {
        username: String,
        password: Password,
    },
    Token {
        token: String,
    },
}

async fn get_authenticator(
    kind: listeners::AuthenticatorKind,
    creds: Option<&Credentials>,
    frontegg: Option<mz_frontegg_auth::Authenticator>,
    oidc_rx: &Delayed<mz_authenticator::GenericOidcAuthenticator>,
    adapter_client_rx: &Delayed<Client>,
) -> Authenticator {
    match kind {
        listeners::AuthenticatorKind::Frontegg => Authenticator::Frontegg(frontegg.expect(
            "Frontegg authenticator should exist with listeners::AuthenticatorKind::Frontegg",
        )),
        listeners::AuthenticatorKind::Password | listeners::AuthenticatorKind::Sasl => {
            let client = adapter_client_rx.clone().await.expect("sender not dropped");
            Authenticator::Password(client)
        }
        listeners::AuthenticatorKind::Oidc => match creds {
            // Use the password authenticator if the credentials are password-based
            Some(Credentials::Password { .. }) => {
                let client = adapter_client_rx.clone().await.expect("sender not dropped");
                Authenticator::Password(client)
            }
            _ => Authenticator::Oidc(oidc_rx.clone().await.expect("sender not dropped")),
        },
        listeners::AuthenticatorKind::None => Authenticator::None,
    }
}

/// Attempts to retrieve session data from a [`TowerSession`], if available.
/// Session data is present only if an authenticated session has been
/// established via [`handle_login`].
pub(crate) async fn maybe_get_authenticated_session(
    session: Option<&TowerSession>,
) -> Option<(&TowerSession, TowerSessionData)> {
    if let Some(session) = session {
        if let Ok(Some(session_data)) = session.get::<TowerSessionData>("data").await {
            return Some((session, session_data));
        }
    }
    None
}

/// Ensures that the role can still log in, and that neither the role nor its
/// password was replaced since `login_role` was recorded.
async fn ensure_login_role_unchanged(
    adapter_client: &Client,
    username: &str,
    login_role: &LoginRole,
) -> Result<(), AuthError> {
    match adapter_client.role_can_login(username).await {
        Ok(current_role) if current_role == *login_role => Ok(()),
        _ => Err(AuthError::SessionRevoked),
    }
}

/// Ensures the session is still valid and returns the associated user.
///
/// Deletes the session and returns an error if it expired, or if its role can no
/// longer log in, is not the role that logged in, or had its password changed.
pub(crate) async fn ensure_session_valid(
    session: &TowerSession,
    session_data: TowerSessionData,
    adapter_client_rx: &Delayed<Client>,
) -> Result<AuthedUser, AuthError> {
    if session_data.is_expired() {
        let _ = session.delete().await;
        return Err(AuthError::SessionExpired);
    }
    let adapter_client = adapter_client_rx.clone().await.expect("sender not dropped");
    if let Err(err) = ensure_login_role_unchanged(
        &adapter_client,
        &session_data.username,
        &session_data.login_role,
    )
    .await
    {
        let _ = session.delete().await;
        return Err(err);
    }
    let mut updated_data = session_data.clone();
    updated_data.last_activity = SystemTime::now();
    session
        .insert("data", &updated_data)
        .await
        .map_err(|_| AuthError::FailedToUpdateSession)?;

    Ok(AuthedUser {
        name: session_data.username,
        external_metadata_rx: None,
        authenticated: session_data.authenticated,
        authenticator_kind: session_data.authenticator_kind,
        groups: None,
        frontegg_session: None,
    })
}

async fn auth(
    authenticator: &Authenticator,
    creds: Option<Credentials>,
    challenges: &WwwAuthenticateChallenges,
    group_claim: Option<&str>,
) -> Result<AuthedUser, AuthError> {
    let mut frontegg_session = None;
    let (name, external_metadata_rx, authenticated, groups) = match authenticator {
        Authenticator::Frontegg(frontegg) => match creds {
            Some(Credentials::Password { username, password }) => {
                let (auth_session, authenticated) = frontegg
                    .authenticate(&username, password.as_str(), group_claim)
                    .await?;
                let name = auth_session.user().into();
                let groups = auth_session.groups();
                let external_metadata_rx = Some(auth_session.external_metadata_rx());
                frontegg_session = Some(auth_session);
                (name, external_metadata_rx, authenticated, groups)
            }
            Some(Credentials::Token { token }) => {
                let (claims, authenticated) =
                    frontegg.validate_access_token(&token, None, group_claim)?;
                let (_, external_metadata_rx) = watch::channel(ExternalUserMetadata {
                    user_id: claims.user_id,
                    admin: claims.is_admin,
                });
                (
                    claims.user,
                    Some(external_metadata_rx),
                    authenticated,
                    claims.groups,
                )
            }
            None => {
                return Err(AuthError::MissingHttpAuthentication {
                    challenges: challenges.clone(),
                });
            }
        },
        Authenticator::Password(adapter_client) => match creds {
            Some(Credentials::Password { username, password }) => {
                let authenticated = adapter_client
                    .authenticate(&username, &password)
                    .await
                    .map_err(|_| AuthError::InvalidCredentials)?;
                (username, None, authenticated, None)
            }
            _ => {
                return Err(AuthError::MissingHttpAuthentication {
                    challenges: challenges.clone(),
                });
            }
        },
        Authenticator::Sasl(_) => {
            // We shouldn't ever end up here as the configuration is validated at startup.
            // If we do, it's a server misconfiguration.
            // Just in case, we return a 401 rather than panic.
            return Err(AuthError::MissingHttpAuthentication {
                challenges: challenges.clone(),
            });
        }
        Authenticator::Oidc(oidc) => match creds {
            Some(Credentials::Token { token }) => {
                let (mut claims, authenticated) = oidc
                    .authenticate(&token, None)
                    .await
                    .map_err(|e| AuthError::OidcFailed(e.to_string()))?;
                let name = std::mem::take(&mut claims.user);
                let groups = claims.groups.take();
                (name, None, authenticated, groups)
            }
            _ => {
                return Err(AuthError::MissingHttpAuthentication {
                    challenges: challenges.clone(),
                });
            }
        },
        Authenticator::None => {
            // If no authentication, use whatever is in the HTTP auth
            // header (without checking the password), or fall back to the
            // default user.
            let name = match creds {
                Some(Credentials::Password { username, .. }) => username,
                _ => HTTP_DEFAULT_USER.name.to_owned(),
            };
            (name, None, Authenticated, None)
        }
    };

    Ok(AuthedUser {
        name,
        external_metadata_rx,
        authenticated,
        authenticator_kind: authenticator.kind(),
        groups,
        frontegg_session,
    })
}

// TODO move this somewhere it can be shared with PGWIRE
fn check_role_allowed(name: &str, allowed_roles: AllowedRoles) -> Result<(), AuthError> {
    let is_internal_user = INTERNAL_USER_NAMES.contains(name);
    // this is a superset of internal users
    let is_reserved_user = mz_adapter::catalog::is_reserved_role_name(name);
    let role_allowed = match allowed_roles {
        AllowedRoles::Normal => !is_reserved_user,
        AllowedRoles::Internal => is_internal_user,
        AllowedRoles::NormalAndInternal => !is_reserved_user || is_internal_user,
    };
    if role_allowed {
        Ok(())
    } else {
        Err(AuthError::RoleDisallowed(name.to_owned()))
    }
}

/// Default layers that should be applied to all routes, and should get applied to both the
/// internal http and external http routers.
trait DefaultLayers {
    fn apply_default_layers(self, source: &'static str, metrics: Metrics) -> Self;
}

impl DefaultLayers for Router {
    fn apply_default_layers(self, source: &'static str, metrics: Metrics) -> Self {
        self.layer(DefaultBodyLimit::max(MAX_REQUEST_SIZE))
            .layer(metrics::PrometheusLayer::new(source, metrics))
    }
}

/// Glue code to make [`tower`] work with [`axum`].
///
/// `axum` requires `Layer`s not return Errors, i.e. they must be `Result<_, Infallible>`,
/// instead you must return a type that can be converted into a response. `tower` on the other
/// hand does return Errors, so to make the two work together we need to convert our `tower` errors
/// into responses.
async fn handle_load_error(error: tower::BoxError) -> impl IntoResponse {
    if error.is::<tower::load_shed::error::Overloaded>() {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Cow::from("too many requests, try again later"),
        );
    }

    // Note: This should be unreachable because at the time of writing our only use case is a
    // layer that emits `tower::load_shed::error::Overloaded`, which is handled above.
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Cow::from(format!("Unhandled internal error: {}", error)),
    )
}

#[derive(Debug, Deserialize, Serialize, PartialEq)]
pub struct LoginCredentials {
    username: String,
    password: Password,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TowerSessionData {
    username: String,
    /// The role and password as of login.
    login_role: LoginRole,
    created_at: SystemTime,
    last_activity: SystemTime,
    authenticated: Authenticated,
    authenticator_kind: mz_auth::AuthenticatorKind,
}

impl TowerSessionData {
    fn is_expired(&self) -> bool {
        // `elapsed` fails if the clock went backwards. Treat that as expired.
        let elapsed = |time: SystemTime| time.elapsed().unwrap_or(Duration::MAX);
        elapsed(self.last_activity) > SESSION_INACTIVITY_LIMIT
            || elapsed(self.created_at) > SESSION_MAX_LIFETIME
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime};

    use mz_adapter::LoginRole;
    use mz_auth::Authenticated;
    use mz_repr::role_id::RoleId;

    use super::{AllowedRoles, TowerSessionData, check_role_allowed};

    #[mz_ore::test]
    fn test_session_expiry() {
        let is_expired = |hours_since_login: u64, hours_since_activity: u64| {
            let hours_ago = |hours: u64| SystemTime::now() - Duration::from_secs(hours * 3600);
            TowerSessionData {
                username: "alex".into(),
                login_role: LoginRole {
                    role_id: RoleId::User(1),
                    password_updated_at: Some(0),
                },
                created_at: hours_ago(hours_since_login),
                last_activity: hours_ago(hours_since_activity),
                authenticated: Authenticated,
                authenticator_kind: mz_auth::AuthenticatorKind::Password,
            }
            .is_expired()
        };

        assert!(!is_expired(0, 0));
        assert!(!is_expired(7, 7));
        assert!(!is_expired(23, 0));
        // Inactive for too long.
        assert!(is_expired(9, 9));
        // Active, but logged in too long ago.
        assert!(is_expired(25, 0));
    }

    #[mz_ore::test]
    fn test_check_role_allowed() {
        // Internal user
        assert!(check_role_allowed("mz_system", AllowedRoles::Internal).is_ok());
        assert!(check_role_allowed("mz_system", AllowedRoles::NormalAndInternal).is_ok());
        assert!(check_role_allowed("mz_system", AllowedRoles::Normal).is_err());

        // Internal user
        assert!(check_role_allowed("mz_support", AllowedRoles::Internal).is_ok());
        assert!(check_role_allowed("mz_support", AllowedRoles::NormalAndInternal).is_ok());
        assert!(check_role_allowed("mz_support", AllowedRoles::Normal).is_err());

        // Internal user
        assert!(check_role_allowed("mz_analytics", AllowedRoles::Internal).is_ok());
        assert!(check_role_allowed("mz_analytics", AllowedRoles::NormalAndInternal).is_ok());
        assert!(check_role_allowed("mz_analytics", AllowedRoles::Normal).is_err());

        // Normal user
        assert!(check_role_allowed("materialize", AllowedRoles::Internal).is_err());
        assert!(check_role_allowed("materialize", AllowedRoles::NormalAndInternal).is_ok());
        assert!(check_role_allowed("materialize", AllowedRoles::Normal).is_ok());

        // Normal user
        assert!(check_role_allowed("anonymous_http_user", AllowedRoles::Internal).is_err());
        assert!(check_role_allowed("anonymous_http_user", AllowedRoles::NormalAndInternal).is_ok());
        assert!(check_role_allowed("anonymous_http_user", AllowedRoles::Normal).is_ok());

        // Normal user
        assert!(check_role_allowed("alex", AllowedRoles::Internal).is_err());
        assert!(check_role_allowed("alex", AllowedRoles::NormalAndInternal).is_ok());
        assert!(check_role_allowed("alex", AllowedRoles::Normal).is_ok());

        // Denied by reserved role prefix
        assert!(check_role_allowed("external_asdf", AllowedRoles::Internal).is_err());
        assert!(check_role_allowed("external_asdf", AllowedRoles::NormalAndInternal).is_err());
        assert!(check_role_allowed("external_asdf", AllowedRoles::Normal).is_err());

        // Denied by reserved role prefix
        assert!(check_role_allowed("pg_somebody", AllowedRoles::Internal).is_err());
        assert!(check_role_allowed("pg_somebody", AllowedRoles::NormalAndInternal).is_err());
        assert!(check_role_allowed("pg_somebody", AllowedRoles::Normal).is_err());

        // Denied by reserved role prefix
        assert!(check_role_allowed("mz_unknown", AllowedRoles::Internal).is_err());
        assert!(check_role_allowed("mz_unknown", AllowedRoles::NormalAndInternal).is_err());
        assert!(check_role_allowed("mz_unknown", AllowedRoles::Normal).is_err());

        // Denied by literal PUBLIC
        assert!(check_role_allowed("PUBLIC", AllowedRoles::Internal).is_err());
        assert!(check_role_allowed("PUBLIC", AllowedRoles::NormalAndInternal).is_err());
        assert!(check_role_allowed("PUBLIC", AllowedRoles::Normal).is_err());
    }
}
