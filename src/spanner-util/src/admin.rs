// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! A minimal gRPC client for the Spanner database admin API, for tests.
//!
//! The admin client of the Spanner SDK speaks only REST. Spanner Omni serves
//! only gRPC, so tests that create schema on it need this. It sends no
//! credentials and so works against a plaintext endpoint only.
//!
//! A change stream partition follows the splits of the tables it watches, so
//! adding split points is how a test forces partitions to hand over.

use std::time::Duration;

use http::uri::PathAndQuery;
use tonic::transport::{Channel, Endpoint};
use tonic_prost::ProstCodec;

use crate::SpannerError;

#[derive(Clone, PartialEq, prost::Message)]
struct CreateDatabaseRequest {
    #[prost(string, tag = "1")]
    parent: String,
    #[prost(string, tag = "2")]
    create_statement: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct DropDatabaseRequest {
    #[prost(string, tag = "1")]
    database: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct UpdateDatabaseDdlRequest {
    #[prost(string, tag = "1")]
    database: String,
    #[prost(string, repeated, tag = "2")]
    statements: Vec<String>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct GetOperationRequest {
    #[prost(string, tag = "1")]
    name: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Status {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
}

/// `google.longrunning.Operation`, without the payloads this client ignores.
#[derive(Clone, PartialEq, prost::Message)]
struct Operation {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(bool, tag = "3")]
    done: bool,
    #[prost(message, optional, tag = "4")]
    error: Option<Status>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Empty {}

#[derive(Clone, PartialEq, prost::Message)]
struct AddSplitPointsRequest {
    #[prost(string, tag = "1")]
    database: String,
    #[prost(message, repeated, tag = "2")]
    split_points: Vec<SplitPoints>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct SplitPoints {
    #[prost(string, tag = "1")]
    table: String,
    #[prost(message, repeated, tag = "3")]
    keys: Vec<SplitKey>,
    #[prost(message, optional, tag = "5")]
    expire_time: Option<prost_types::Timestamp>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct SplitKey {
    #[prost(message, optional, tag = "1")]
    key_parts: Option<prost_types::ListValue>,
}

#[derive(Clone, Debug)]
pub struct AdminClient {
    channel: Channel,
    instance_path: String,
}

impl AdminClient {
    /// Connects to `endpoint`, for example `http://localhost:15000`.
    pub async fn connect(
        endpoint: &str,
        project: &str,
        instance: &str,
    ) -> Result<Self, SpannerError> {
        let channel = Endpoint::from_shared(endpoint.to_string())
            .map_err(|e| SpannerError::Generic(e.into()))?
            .connect_timeout(Duration::from_secs(10))
            .connect()
            .await
            .map_err(|e| SpannerError::Generic(e.into()))?;
        Ok(AdminClient {
            channel,
            instance_path: format!("projects/{project}/instances/{instance}"),
        })
    }

    async fn unary<Req, Resp>(&self, path: &'static str, request: Req) -> Result<Resp, SpannerError>
    where
        Req: prost::Message + Send + Sync + 'static,
        Resp: prost::Message + Default + Send + Sync + 'static,
    {
        let mut grpc = tonic::client::Grpc::new(self.channel.clone());
        grpc.ready()
            .await
            .map_err(|e| SpannerError::Generic(e.into()))?;
        let codec: ProstCodec<Req, Resp> = ProstCodec::default();
        let response = grpc
            .unary(
                tonic::Request::new(request),
                PathAndQuery::from_static(path),
                codec,
            )
            .await
            .map_err(|status| SpannerError::Generic(anyhow::anyhow!("{path}: {status}")))?;
        Ok(response.into_inner())
    }

    async fn wait(&self, mut operation: Operation) -> Result<(), SpannerError> {
        while !operation.done {
            tokio::time::sleep(Duration::from_millis(100)).await;
            operation = self
                .unary(
                    "/google.longrunning.Operations/GetOperation",
                    GetOperationRequest {
                        name: operation.name,
                    },
                )
                .await?;
        }
        match operation.error {
            Some(status) => Err(SpannerError::Generic(anyhow::anyhow!(
                "operation failed with code {}: {}",
                status.code,
                status.message
            ))),
            None => Ok(()),
        }
    }

    fn database_path(&self, database: &str) -> String {
        format!("{}/databases/{database}", self.instance_path)
    }

    /// Creates an empty GoogleSQL database.
    pub async fn create_database(&self, database: &str) -> Result<(), SpannerError> {
        let operation = self
            .unary(
                "/google.spanner.admin.database.v1.DatabaseAdmin/CreateDatabase",
                CreateDatabaseRequest {
                    parent: self.instance_path.clone(),
                    create_statement: format!("CREATE DATABASE `{database}`"),
                },
            )
            .await?;
        self.wait(operation).await
    }

    pub async fn drop_database(&self, database: &str) -> Result<(), SpannerError> {
        let _: Empty = self
            .unary(
                "/google.spanner.admin.database.v1.DatabaseAdmin/DropDatabase",
                DropDatabaseRequest {
                    database: self.database_path(database),
                },
            )
            .await?;
        Ok(())
    }

    /// Applies DDL statements and waits until the schema change is done.
    pub async fn update_ddl(
        &self,
        database: &str,
        statements: Vec<String>,
    ) -> Result<(), SpannerError> {
        let operation = self
            .unary(
                "/google.spanner.admin.database.v1.DatabaseAdmin/UpdateDatabaseDdl",
                UpdateDatabaseDdlRequest {
                    database: self.database_path(database),
                    statements,
                },
            )
            .await?;
        self.wait(operation).await
    }

    /// Asks Spanner to split `table` at each key. A key is a list of the
    /// string forms of its parts. The split points expire after an hour.
    pub async fn add_split_points(
        &self,
        database: &str,
        table: &str,
        keys: Vec<Vec<String>>,
    ) -> Result<(), SpannerError> {
        let string = |s: String| prost_types::Value {
            kind: Some(prost_types::value::Kind::StringValue(s)),
        };
        let expire = std::time::SystemTime::now() + Duration::from_secs(3600);
        let split_points = keys
            .into_iter()
            .map(|key| SplitPoints {
                table: table.to_string(),
                keys: vec![SplitKey {
                    key_parts: Some(prost_types::ListValue {
                        values: key.into_iter().map(string).collect(),
                    }),
                }],
                expire_time: Some(expire.into()),
            })
            .collect();
        let _: Empty = self
            .unary(
                "/google.spanner.admin.database.v1.DatabaseAdmin/AddSplitPoints",
                AddSplitPointsRequest {
                    database: self.database_path(database),
                    split_points,
                },
            )
            .await?;
        Ok(())
    }
}
