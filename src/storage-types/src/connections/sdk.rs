// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Connections to upstreams served by connectors built on `mz-source-sdk`.

use std::any::Any;
use std::collections::BTreeMap;
use std::future::Future;
use std::net::SocketAddr;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mz_ore::error::ErrorExt;
use mz_ore::future::{InTask, OreFutureExt};
use mz_repr::{CatalogItemId, GlobalId};
use mz_secrets::SecretsReader;
use mz_source_sdk::config::{Config, ConfigValue, Secret};
use mz_source_sdk::{ConnectorContext, ConnectorError, SourceConnector};
use serde::{Deserialize, Serialize};

use crate::AlterCompatible;
use crate::configuration::StorageConfiguration;
use crate::connections::SecretsReaderExt;
use crate::controller::AlterError;
use crate::dyncfgs::ENFORCE_EXTERNAL_ADDRESSES;

/// The options of one scope of an SDK connector, keyed by option name.
pub type SdkOptions = BTreeMap<String, SdkOptionValue>;

/// An option value as Materialize stores it. Secrets stay catalog references until
/// [`resolve_options`] reads them.
#[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub enum SdkOptionValue {
    Text(String),
    Int(i64),
    Bool(bool),
    Duration(Duration),
    Secret(CatalogItemId),
}

impl SdkOptionValue {
    /// The stored form of a value that is not a secret, such as an option's default.
    pub fn from_literal(value: &ConfigValue) -> Option<Self> {
        match value {
            ConfigValue::Text(text) => Some(SdkOptionValue::Text(text.clone())),
            ConfigValue::Int(int) => Some(SdkOptionValue::Int(*int)),
            ConfigValue::Bool(b) => Some(SdkOptionValue::Bool(*b)),
            ConfigValue::Duration(duration) => Some(SdkOptionValue::Duration(*duration)),
            _ => None,
        }
    }
}

/// A `CREATE CONNECTION ... TO <connector>` connection.
#[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct SdkConnection {
    /// The connector's registry name.
    pub connector: String,
    /// The connection-scope options, already validated against the connector's specs with
    /// defaults applied.
    pub options: SdkOptions,
}

impl SdkConnection {
    pub(crate) fn validate_by_default(&self) -> bool {
        true
    }

    /// Calls the connector's
    /// [`check_connection`](mz_source_sdk::SourceConnector::check_connection) with the resolved
    /// options.
    pub async fn validate(
        &self,
        _id: CatalogItemId,
        storage_configuration: &StorageConfiguration,
    ) -> Result<(), SdkConnectionValidationError> {
        let connector = lookup_connector(&self.connector)?;
        let config = resolve_options(
            &self.options,
            &storage_configuration.connection_context.secrets_reader,
            InTask::No,
        )
        .await
        .map_err(SdkConnectionValidationError::Secrets)?;
        let cx = SdkContext::new(storage_configuration);
        let check = connector.check_connection(&cx, &config);
        call_connector(connector, "check_connection", check)
            .await
            .map_err(|error| SdkConnectionValidationError::Connector {
                connector: self.connector.clone(),
                error,
            })
    }
}

impl AlterCompatible for SdkConnection {
    fn alter_compatible(&self, id: GlobalId, other: &Self) -> Result<(), AlterError> {
        // The planner enforces which options may change, so only the connector is fixed.
        if self.connector != other.connector {
            tracing::warn!(?self, ?other, "SdkConnection incompatible at connector");
            return Err(AlterError { id });
        }
        Ok(())
    }
}

/// Looks up a connector in the registry by name.
pub fn lookup_connector(
    name: &str,
) -> Result<&'static dyn SourceConnector, SdkConnectionValidationError> {
    mz_source_sdk::registry::connector(name)
        .ok_or_else(|| SdkConnectionValidationError::UnknownConnector(name.to_string()))
}

/// Builds the [`Config`] a connector receives from stored options, reading every secret.
pub async fn resolve_options(
    options: &SdkOptions,
    secrets_reader: &Arc<dyn SecretsReader>,
    in_task: InTask,
) -> Result<Config, anyhow::Error> {
    let mut secrets = BTreeMap::new();
    for value in options.values() {
        if let SdkOptionValue::Secret(id) = value {
            secrets.insert(*id, secrets_reader.read_in_task_if(in_task, *id).await?);
        }
    }
    Ok(options_config(options, |id| secrets[&id].clone()))
}

/// Builds the [`Config`] a connector receives from stored options, with `secret` supplying the
/// contents of each secret.
pub fn options_config(
    options: &SdkOptions,
    mut secret: impl FnMut(CatalogItemId) -> Vec<u8>,
) -> Config {
    let mut config = Config::new();
    for (name, value) in options {
        let value = match value {
            SdkOptionValue::Text(text) => ConfigValue::Text(text.clone()),
            SdkOptionValue::Int(int) => ConfigValue::Int(*int),
            SdkOptionValue::Bool(b) => ConfigValue::Bool(*b),
            SdkOptionValue::Duration(duration) => ConfigValue::Duration(*duration),
            SdkOptionValue::Secret(id) => ConfigValue::Secret(Secret::new(secret(*id))),
        };
        config.insert(name.clone(), value);
    }
    config
}

/// How long Materialize waits for one control-plane call to a connector.
pub const CONNECTOR_CALL_TIMEOUT: Duration = Duration::from_secs(60);

/// Awaits a control-plane call to a connector, such as `check_connection` or `discover`, as
/// [`catch_connector_panic`] does, and fails it with a transient error after
/// [`CONNECTOR_CALL_TIMEOUT`].
pub async fn call_connector<T>(
    connector: &dyn SourceConnector,
    method: &str,
    future: impl Future<Output = Result<T, ConnectorError>>,
) -> Result<T, ConnectorError> {
    tokio::time::timeout(
        CONNECTOR_CALL_TIMEOUT,
        catch_connector_panic(connector, future),
    )
    .await
    .unwrap_or_else(|_| {
        Err(ConnectorError::transient(format!(
            "{method} did not finish within {} seconds",
            CONNECTOR_CALL_TIMEOUT.as_secs()
        ))
        .with_hint("Check that Materialize can reach the upstream."))
    })
}

/// Awaits a connector future, turning a panic into an
/// [`Internal`](mz_source_sdk::ErrorKind::Internal) error, because Materialize's panic handler
/// would otherwise abort the process.
pub async fn catch_connector_panic<T>(
    connector: &dyn SourceConnector,
    future: impl Future<Output = Result<T, ConnectorError>>,
) -> Result<T, ConnectorError> {
    match AssertUnwindSafe(future).ore_catch_unwind().await {
        Ok(result) => result,
        Err(panic) => {
            let info = connector.info();
            Err(ConnectorError::internal(format!(
                "connector {} {} panicked: {}",
                info.name,
                info.version,
                panic_message(&*panic)
            )))
        }
    }
}

fn panic_message(panic: &(dyn Any + Send)) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "non-string panic payload".into())
}

/// The [`ConnectorContext`] Materialize gives connectors.
#[derive(Debug)]
pub struct SdkContext {
    enforce_external_addresses: bool,
}

impl SdkContext {
    pub fn new(storage_configuration: &StorageConfiguration) -> Self {
        SdkContext {
            enforce_external_addresses: ENFORCE_EXTERNAL_ADDRESSES
                .get(storage_configuration.config_set()),
        }
    }
}

#[async_trait]
impl ConnectorContext for SdkContext {
    async fn check_address(
        &self,
        host: &str,
        port: u16,
    ) -> Result<Vec<SocketAddr>, ConnectorError> {
        let ips = mz_ore::netio::resolve_address(host, self.enforce_external_addresses)
            .await
            .map_err(|e| {
                ConnectorError::transient(format!("resolving {host}: {}", e.display_with_causes()))
            })?;
        Ok(ips
            .into_iter()
            .map(|ip| SocketAddr::new(ip, port))
            .collect())
    }
}

/// An error from [`SdkConnection::validate`].
#[derive(Debug, thiserror::Error)]
pub enum SdkConnectionValidationError {
    #[error("unknown source connector {0}")]
    UnknownConnector(String),
    #[error("reading secrets: {0}")]
    Secrets(anyhow::Error),
    #[error("{error}")]
    Connector {
        connector: String,
        error: ConnectorError,
    },
}

impl SdkConnectionValidationError {
    pub fn detail(&self) -> Option<String> {
        match self {
            Self::Connector { error, .. } => error.detail().map(Into::into),
            Self::UnknownConnector(_) | Self::Secrets(_) => None,
        }
    }

    pub fn hint(&self) -> Option<String> {
        match self {
            Self::Connector { error, .. } => error.hint().map(Into::into),
            Self::UnknownConnector(_) | Self::Secrets(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use mz_source_sdk::ErrorKind;
    use mz_source_sdk::testkit::mock::{MockConnector, MockUpstream};

    use super::*;

    #[mz_ore::test(tokio::test(start_paused = true))]
    async fn connector_calls_time_out() {
        let connector = MockConnector::new(MockUpstream::new());
        let error = call_connector(
            &connector,
            "discover",
            std::future::pending::<Result<(), _>>(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Transient);
        assert_eq!(error.message(), "discover did not finish within 60 seconds");
    }
}
