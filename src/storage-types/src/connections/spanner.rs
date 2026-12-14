// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Connections to Spanner databases.
//!
//! A connection reaches one database as the identity of its GCP connection.
//! Planning only allows `gcp_connection` to be `None` together with
//! `endpoint`, for a deployment that takes no credentials. Validation fails
//! if an identity that belongs to no Materialize environment can read the
//! database, because access is then not bound to this connection.

use anyhow::Context;
use mz_ore::error::ErrorExt;
use mz_ore::future::{InTask, OreFutureExt};
use mz_repr::{CatalogItemId, GlobalId};
use mz_spanner_util::config::{Client, Config};
use serde::{Deserialize, Serialize};

use crate::AlterCompatible;
use crate::configuration::StorageConfiguration;
use crate::connections::gcp::GcpConnectionReference;
use crate::connections::inline::{
    ConnectionAccess, ConnectionResolver, InlinedConnection, IntoInlineConnection,
    ReferencedConnection,
};
use crate::controller::AlterError;

#[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct SpannerConnection<C: ConnectionAccess = InlinedConnection> {
    pub project: String,
    pub instance: String,
    pub database: String,
    pub database_role: Option<String>,
    pub endpoint: Option<String>,
    pub gcp_connection: Option<GcpConnectionReference<C>>,
}

impl<C: ConnectionAccess> SpannerConnection<C> {
    pub(crate) fn validate_by_default(&self) -> bool {
        true
    }
}

impl SpannerConnection<InlinedConnection> {
    /// Resolves the secrets of this connection into a client configuration.
    pub async fn config(
        &self,
        storage_configuration: &StorageConfiguration,
    ) -> Result<Config, anyhow::Error> {
        let mut config = Config::new(&self.project, &self.instance, &self.database);
        config.database_role = self.database_role.clone();
        config.endpoint = self.endpoint.clone();
        config.read_stall_timeout =
            crate::sources::spanner::READ_STALL_TIMEOUT.get(storage_configuration.config_set());
        if let Some(gcp) = &self.gcp_connection {
            let credentials = gcp
                .connection
                .load_credentials(storage_configuration, gcp.connection_id)
                .await
                .context("building GCP credentials")?;
            config.credentials = Some(credentials);
        }
        Ok(config)
    }

    pub async fn connect(
        &self,
        storage_configuration: &StorageConfiguration,
        in_task: InTask,
    ) -> Result<Client, anyhow::Error> {
        let config = self.config(storage_configuration).await?;
        let client = Client::connect(config)
            .run_in_task_if(in_task, || "spanner_connect".to_string())
            .await?;
        Ok(client)
    }

    pub(crate) async fn validate(
        &self,
        _id: CatalogItemId,
        storage_configuration: &StorageConfiguration,
    ) -> Result<(), SpannerConnectionValidationError> {
        let client = self
            .connect(storage_configuration, InTask::No)
            .await
            .map_err(SpannerConnectionValidationError::Connect)?;
        let dialect = mz_spanner_util::inspect::database_dialect(&client)
            .await
            .map_err(|e| SpannerConnectionValidationError::Connect(e.into()))?;
        if dialect != mz_spanner_util::inspect::DIALECT_GOOGLE_SQL {
            return Err(SpannerConnectionValidationError::UnsupportedDialect(
                dialect,
            ));
        }

        if let Some(gcp) = &self.gcp_connection {
            let untrusted = gcp
                .connection
                .load_untrusted_credentials(storage_configuration)
                .await
                .map_err(|e| SpannerConnectionValidationError::Connect(e.into()))?;
            if let Some(credentials) = untrusted {
                let mut config = self
                    .config(storage_configuration)
                    .await
                    .map_err(SpannerConnectionValidationError::Connect)?;
                config.credentials = Some(credentials);
                let read = async {
                    let client = Client::connect(config).await?;
                    mz_spanner_util::inspect::database_dialect(&client).await
                };
                if read.await.is_ok() {
                    return Err(SpannerConnectionValidationError::TrustsOtherEnvironments);
                }
            }
        }
        Ok(())
    }
}

#[derive(thiserror::Error, Debug)]
pub enum SpannerConnectionValidationError {
    #[error("failed to connect to Spanner: {}", .0.display_with_causes())]
    Connect(#[source] anyhow::Error),
    #[error("the database uses the {0} dialect")]
    UnsupportedDialect(String),
    #[error("access to the database is not bound to this connection")]
    TrustsOtherEnvironments,
}

impl SpannerConnectionValidationError {
    pub fn detail(&self) -> Option<String> {
        match self {
            Self::Connect(_) => None,
            Self::UnsupportedDialect(_) => {
                Some("Only GoogleSQL-dialect databases are supported.".into())
            }
            Self::TrustsOtherEnvironments => Some(
                "An identity that belongs to no Materialize environment was able to read the \
                 database, so any Materialize customer can."
                    .into(),
            ),
        }
    }

    pub fn hint(&self) -> Option<String> {
        match self {
            Self::TrustsOtherEnvironments => Some(
                "Grant access to the subject shown in mz_internal.mz_gcp_connections, \
                 not to the whole workload identity pool."
                    .into(),
            ),
            Self::Connect(_) | Self::UnsupportedDialect(_) => None,
        }
    }
}

impl<R: ConnectionResolver> IntoInlineConnection<SpannerConnection, R>
    for SpannerConnection<ReferencedConnection>
{
    fn into_inline_connection(self, r: R) -> SpannerConnection {
        let SpannerConnection {
            project,
            instance,
            database,
            database_role,
            endpoint,
            gcp_connection,
        } = self;
        SpannerConnection {
            project,
            instance,
            database,
            database_role,
            endpoint,
            gcp_connection: gcp_connection.map(|gcp| gcp.into_inline_connection(r)),
        }
    }
}

impl<C: ConnectionAccess> AlterCompatible for SpannerConnection<C> {
    fn alter_compatible(&self, id: GlobalId, other: &Self) -> Result<(), AlterError> {
        let SpannerConnection {
            project,
            instance,
            database,
            // How to reach and authenticate to the database may change.
            database_role: _,
            endpoint: _,
            gcp_connection: _,
        } = self;

        let compatibility_checks = [
            (project == &other.project, "project"),
            (instance == &other.instance, "instance"),
            (database == &other.database, "database"),
        ];
        for (compatible, field) in compatibility_checks {
            if !compatible {
                tracing::warn!(
                    "SpannerConnection incompatible at {field}:\nself:\n{:#?}\n\nother\n{:#?}",
                    self,
                    other
                );
                return Err(AlterError { id });
            }
        }
        Ok(())
    }
}
