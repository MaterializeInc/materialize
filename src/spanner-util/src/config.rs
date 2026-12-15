// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Connecting to a Spanner database.
//!
//! This module adds the timeouts the client library lacks. The library has no
//! connect timeout of its own. Against an endpoint that accepts the TCP
//! connection and never answers, creating the session blocks forever. It
//! retries an unreachable endpoint without end by default, so that
//! [`Client::connect`] times out and the reason is lost, which is why
//! `SESSION_RETRY_LIMIT` bounds that retry. It has no keepalive setting, and
//! a read over a connection that went silent never returns.
//!
//! Without explicit credentials the client library looks for ambient ones
//! (environment, well-known files, the metadata server), which would hand
//! Materialize's own identity to a user's connection.
//!
//! Cloning a [`Client`] is cheap and shares the gRPC channels and the session.

use std::time::Duration;

use google_cloud_auth::credentials::{Credentials, anonymous};
use google_cloud_gax::options::RequestOptions;
use google_cloud_gax::retry_policy::RetryPolicyExt;
use google_cloud_spanner::client::{DatabaseClient, Spanner};
use google_cloud_spanner::retry_policy::SpannerRetryPolicy;

use crate::SpannerError;

/// How long [`Client::connect`] waits before it gives up.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a read may receive nothing before it fails as stalled.
pub const DEFAULT_READ_STALL_TIMEOUT: Duration = Duration::from_secs(300);

const SESSION_RETRY_LIMIT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug)]
pub struct Config {
    pub project: String,
    pub instance: String,
    pub database: String,
    /// The database role to assume, for fine-grained access control.
    pub database_role: Option<String>,
    /// Overrides the public Spanner endpoint. An `http://` endpoint is
    /// plaintext.
    pub endpoint: Option<String>,
    /// `None` sends no credentials, which only the emulator and an unsecured
    /// Spanner Omni deployment accept.
    pub credentials: Option<Credentials>,
    pub connect_timeout: Duration,
    pub read_stall_timeout: Duration,
}

impl Config {
    pub fn new(
        project: impl Into<String>,
        instance: impl Into<String>,
        database: impl Into<String>,
    ) -> Self {
        Config {
            project: project.into(),
            instance: instance.into(),
            database: database.into(),
            database_role: None,
            endpoint: None,
            credentials: None,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            read_stall_timeout: DEFAULT_READ_STALL_TIMEOUT,
        }
    }

    /// The resource name of the database.
    pub fn database_path(&self) -> String {
        format!(
            "projects/{}/instances/{}/databases/{}",
            self.project, self.instance, self.database
        )
    }
}

#[derive(Clone, Debug)]
pub struct Client {
    database: DatabaseClient,
    read_stall_timeout: Duration,
}

impl Client {
    pub async fn connect(config: Config) -> Result<Client, SpannerError> {
        let connect = async {
            let mut builder = Spanner::builder();
            if let Some(endpoint) = &config.endpoint {
                builder = builder.with_endpoint(endpoint);
            }
            // NOTE: Never ambient credentials, see the module docs.
            let credentials = match &config.credentials {
                Some(credentials) => credentials.clone(),
                None => anonymous::Builder::new().build(),
            };
            let spanner = builder.with_credentials(credentials).build().await?;
            let mut session_options = RequestOptions::default();
            session_options
                .set_retry_policy(SpannerRetryPolicy::new().with_time_limit(SESSION_RETRY_LIMIT));
            let mut database = spanner
                .database_client(config.database_path())
                .with_request_options(session_options);
            if let Some(role) = &config.database_role {
                database = database.with_database_role(role);
            }
            Ok::<_, SpannerError>(database.build().await?)
        };
        let database = tokio::time::timeout(config.connect_timeout, connect)
            .await
            .map_err(|_| SpannerError::ConnectTimeout(config.connect_timeout))??;
        Ok(Client {
            database,
            read_stall_timeout: config.read_stall_timeout,
        })
    }

    /// Fails `read` once it has gone without an answer for the stall timeout.
    pub(crate) async fn unstalled<T, E>(
        &self,
        what: &'static str,
        read: impl Future<Output = Result<T, E>>,
    ) -> Result<T, SpannerError>
    where
        SpannerError: From<E>,
    {
        match tokio::time::timeout(self.read_stall_timeout, read).await {
            Ok(result) => Ok(result?),
            Err(_) => Err(SpannerError::Stalled {
                what,
                after: self.read_stall_timeout,
            }),
        }
    }

    pub fn database(&self) -> &DatabaseClient {
        &self.database
    }
}
