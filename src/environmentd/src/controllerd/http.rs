// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Plain HTTP control API. Access control belongs outside this server.
//! This is not a SQL proxy. The command owner validates and commits changes
//! and supplies response values and errors safe to expose to callers.

use axum::extract::rejection::{JsonRejection, PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use mz_repr::AdapterId;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};

#[derive(Debug)]
pub(super) enum Action {
    ListAdapters,
    CreateAdapter {
        name: String,
        size: String,
    },
    DropAdapter {
        id: AdapterId,
    },
    Inventory,
    RetireDeployment {
        generation: u64,
        environment_id: String,
    },
    Collections(super::collections::Filters),
}

/// Once received, a command must be executed even if its response receiver
/// closes. An HTTP caller disconnecting does not cancel a catalog mutation.
pub(super) struct Command {
    pub action: Action,
    pub response: oneshot::Sender<Result<Value, ApiError>>,
}

#[derive(Debug)]
pub(super) struct ApiError {
    pub status: StatusCode,
    pub message: String,
}

impl ApiError {
    fn unavailable() -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: "command owner unavailable".into(),
        }
    }

    fn bad_request(message: &str) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        pretty_json(self.status, json!({ "error": self.message }))
    }
}

fn pretty_json(status: StatusCode, value: Value) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/json")],
        serde_json::to_string_pretty(&value).expect("JSON values serialize"),
    )
        .into_response()
}

pub(super) async fn serve(
    listener: tokio::net::TcpListener,
    sender: mpsc::Sender<Command>,
) -> std::io::Result<()> {
    axum::serve(listener, router(sender)).await
}

fn router(sender: mpsc::Sender<Command>) -> Router {
    Router::new()
        .route("/api/adapters", get(list_adapters).post(create_adapter))
        .route("/api/adapters/{id}", delete(drop_adapter))
        .route("/api/inventory", get(inventory))
        .route(
            "/api/deployments/{generation}/retire",
            post(retire_deployment),
        )
        .route("/api/collections", get(collections))
        .fallback(|| async {
            ApiError {
                status: StatusCode::NOT_FOUND,
                message: "route not found".into(),
            }
        })
        .method_not_allowed_fallback(|| async {
            ApiError {
                status: StatusCode::METHOD_NOT_ALLOWED,
                message: "method not allowed".into(),
            }
        })
        .with_state(sender)
}

async fn dispatch(sender: mpsc::Sender<Command>, action: Action) -> Result<Response, ApiError> {
    let (response, receiver) = oneshot::channel();
    sender
        .send(Command { action, response })
        .await
        .map_err(|_| ApiError::unavailable())?;
    // The channel now owns the command. Dropping this request only drops its
    // reply receiver, not the queued command or the owner's execution.
    let value = receiver.await.map_err(|_| ApiError::unavailable())??;
    Ok(pretty_json(StatusCode::OK, value))
}

async fn list_adapters(State(sender): State<mpsc::Sender<Command>>) -> Result<Response, ApiError> {
    dispatch(sender, Action::ListAdapters).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateAdapter {
    name: String,
    size: String,
}

async fn create_adapter(
    State(sender): State<mpsc::Sender<Command>>,
    body: Result<Json<CreateAdapter>, JsonRejection>,
) -> Result<Response, ApiError> {
    let Json(CreateAdapter { name, size }) =
        body.map_err(|_| ApiError::bad_request("expected JSON with string fields name and size"))?;
    dispatch(sender, Action::CreateAdapter { name, size }).await
}

async fn drop_adapter(
    State(sender): State<mpsc::Sender<Command>>,
    path: Result<Path<String>, PathRejection>,
) -> Result<Response, ApiError> {
    let Path(id) = path.map_err(|_| ApiError::bad_request("invalid adapter ID"))?;
    let id = id
        .parse()
        .map_err(|_| ApiError::bad_request("invalid adapter ID"))?;
    dispatch(sender, Action::DropAdapter { id }).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RetireDeployment {
    environment_id: String,
}

async fn retire_deployment(
    State(sender): State<mpsc::Sender<Command>>,
    path: Result<Path<u64>, PathRejection>,
    body: Result<Json<RetireDeployment>, JsonRejection>,
) -> Result<Response, ApiError> {
    let Path(generation) =
        path.map_err(|_| ApiError::bad_request("invalid deployment generation"))?;
    let Json(RetireDeployment { environment_id }) =
        body.map_err(|_| ApiError::bad_request("expected JSON with string field environment_id"))?;
    dispatch(
        sender,
        Action::RetireDeployment {
            generation,
            environment_id,
        },
    )
    .await
}

async fn inventory(State(sender): State<mpsc::Sender<Command>>) -> Result<Response, ApiError> {
    dispatch(sender, Action::Inventory).await
}

async fn collections(
    State(sender): State<mpsc::Sender<Command>>,
    query: Result<Query<super::collections::Patterns>, QueryRejection>,
) -> Result<Response, ApiError> {
    let Query(patterns) = query
        .map_err(|_| ApiError::bad_request("expected optional id and name query parameters"))?;
    let filters = patterns
        .compile()
        .map_err(|error| ApiError::bad_request(&error.to_string()))?;
    dispatch(sender, Action::Collections(filters)).await
}
