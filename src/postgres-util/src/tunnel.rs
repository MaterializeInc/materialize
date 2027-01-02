// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeSet;
use std::net::IpAddr;
use std::ops::{Deref, DerefMut};
use std::time::Duration;

use mz_aws_util::rds::RdsIamAuth;
use mz_ore::future::{InTask, OreFutureExt};
use mz_ore::option::OptionExt;
use mz_ore::task::{self, AbortOnDropHandle};
use mz_repr::CatalogItemId;
use mz_ssh_util::tunnel::{SshTimeoutConfig, SshTunnelConfig};
use mz_ssh_util::tunnel_manager::SshTunnelManager;
use tokio::net::TcpStream as TokioTcpStream;
use tokio_postgres::config::{Host, ReplicationMode};
use tokio_postgres::error::SqlState;
use tokio_postgres::tls::MakeTlsConnect;
use tracing::{info, warn};

use crate::PostgresError;

macro_rules! bail_generic {
    ($err:expr $(,)?) => {
        return Err(PostgresError::Generic(anyhow::anyhow!($err)))
    };
}

/// Configures an optional tunnel for use when connecting to a PostgreSQL
/// database.
#[derive(Debug, PartialEq, Clone)]
pub enum TunnelConfig {
    /// Establish a direct TCP connection to the database host.
    /// If `resolved_ips` is not None, the provided IPs will be used
    /// rather than resolving the hostname.
    Direct {
        resolved_ips: Option<BTreeSet<IpAddr>>,
    },
    /// Establish a TCP connection to the database via an SSH tunnel.
    /// This means first establishing an SSH connection to a bastion host,
    /// and then opening a separate connection from that host to the database.
    /// This is commonly referred by vendors as a "direct SSH tunnel", in
    /// opposition to "reverse SSH tunnel", which is currently unsupported.
    Ssh { config: SshTunnelConfig },
    /// Establish a TCP connection to the database via an AWS PrivateLink
    /// service.
    AwsPrivatelink {
        /// The ID of the AWS PrivateLink service.
        connection_id: CatalogItemId,
    },
}

pub const DEFAULT_SNAPSHOT_STATEMENT_TIMEOUT: Duration = Duration::ZERO;
/// The `idle_in_transaction_session_timeout` to set on connections used during snapshotting,
/// chosen to comfortably outlast even very long-running snapshots.
pub const DEFAULT_SNAPSHOT_IDLE_IN_TRANSACTION_SESSION_TIMEOUT: Duration =
    Duration::from_secs(48 * 60 * 60);

/// A wrapper for [`tokio_postgres::Client`] that can report the server version.
pub struct Client {
    inner: tokio_postgres::Client,
    // Holds a handle to the task with the connection to ensure that when
    // the client is dropped, the task can be aborted to close the connection.
    // This is also useful for maintaining the lifetimes of dependent object (e.g. ssh tunnel).
    _connection_handle: AbortOnDropHandle<()>,
}

impl Deref for Client {
    type Target = tokio_postgres::Client;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl DerefMut for Client {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

/// Configuration for PostgreSQL connections.
///
/// This wraps [`tokio_postgres::Config`] to allow the configuration of a
/// tunnel via a [`TunnelConfig`].
#[derive(Clone, Debug)]
pub struct Config {
    inner: tokio_postgres::Config,
    tunnel: TunnelConfig,
    in_task: InTask,
    ssh_timeout_config: SshTimeoutConfig,
    /// If set, authenticate with an AWS IAM authentication token in place of
    /// a password.
    iam_auth: Option<RdsIamAuth>,
}

impl Config {
    /// Creates a new configuration.
    ///
    /// If `iam_auth` is `Some`, each connection authenticates to Amazon RDS
    /// or Aurora with a freshly generated AWS IAM authentication token, and
    /// any password set on `inner` is ignored.
    pub fn new(
        inner: tokio_postgres::Config,
        tunnel: TunnelConfig,
        ssh_timeout_config: SshTimeoutConfig,
        in_task: InTask,
        iam_auth: Option<RdsIamAuth>,
    ) -> Result<Self, PostgresError> {
        let config = Self {
            inner,
            tunnel,
            in_task,
            ssh_timeout_config,
            iam_auth,
        };

        // Early validate that the configuration contains only a single TCP
        // server.
        config.address()?;

        Ok(config)
    }

    /// Connects to the configured PostgreSQL database.
    pub async fn connect(
        &self,
        task_name: &str,
        ssh_tunnel_manager: &SshTunnelManager,
    ) -> Result<Client, PostgresError> {
        self.connect_traced(task_name, |_| (), ssh_tunnel_manager)
            .await
    }

    /// Starts a replication connection to the configured PostgreSQL database.
    pub async fn connect_replication(
        &self,
        ssh_tunnel_manager: &SshTunnelManager,
    ) -> Result<Client, PostgresError> {
        self.connect_traced(
            "postgres_connect_replication",
            |config| {
                config.replication_mode(ReplicationMode::Logical);
            },
            ssh_tunnel_manager,
        )
        .await
    }

    fn address(&self) -> Result<(&str, u16), PostgresError> {
        match (self.inner.get_hosts(), self.inner.get_ports()) {
            ([Host::Tcp(host)], [port]) => Ok((host, *port)),
            _ => bail_generic!("only TCP connections to a single PostgreSQL server are supported"),
        }
    }

    async fn connect_traced<F>(
        &self,
        task_name: &str,
        configure: F,
        ssh_tunnel_manager: &SshTunnelManager,
    ) -> Result<Client, PostgresError>
    where
        F: FnOnce(&mut tokio_postgres::Config),
    {
        let (host, port) = self.address()?;
        let address = format!(
            "{}@{}:{}/{}",
            self.get_user().display_or("<unknown-user>"),
            host,
            port,
            self.get_dbname().display_or("<unknown-dbname>")
        );
        info!(%task_name, %address, "connecting");
        match self
            .connect_internal(task_name, configure, ssh_tunnel_manager)
            .await
        {
            Ok(t) => {
                let backend_pid = t.backend_pid();
                info!(%task_name, %address, %backend_pid, "connected");
                Ok(t)
            }
            Err(e) => {
                warn!(%task_name, %address, "connection failed: {e:#}");
                Err(e)
            }
        }
    }

    async fn connect_internal<F>(
        &self,
        task_name: &str,
        configure: F,
        ssh_tunnel_manager: &SshTunnelManager,
    ) -> Result<Client, PostgresError>
    where
        F: FnOnce(&mut tokio_postgres::Config),
    {
        let mut postgres_config = self.inner.clone();
        configure(&mut postgres_config);

        let iam_token = match &self.iam_auth {
            None => None,
            Some(iam_auth) => {
                // Sign the token for the address of the database itself, not
                // for any tunnel in front of it. A token is valid for 15
                // minutes and is only checked when a connection opens, so
                // generate a new one for every connection.
                let (host, port) = self.address()?;
                let Some(user) = self.inner.get_user() else {
                    bail_generic!("AWS IAM authentication requires a user");
                };
                let token = iam_auth.token(host, port, user).await?;
                postgres_config.password(token.token.unsecure());
                Some(token)
            }
        };

        let result = self
            .connect_with_config(task_name, postgres_config, ssh_tunnel_manager)
            .await;
        if let Err(error) = &result
            && let Some(iam_auth) = &self.iam_auth
            && let Some(token) = &iam_token
            && is_authentication_failure(error)
        {
            iam_auth.token_rejected(token);
        }
        result
    }

    async fn connect_with_config(
        &self,
        task_name: &str,
        mut postgres_config: tokio_postgres::Config,
        ssh_tunnel_manager: &SshTunnelManager,
    ) -> Result<Client, PostgresError> {
        let mut tls = mz_tls_util::make_tls_rustls(&postgres_config)
            .map_err(|tls_err| PostgresError::Generic(tls_err.into()))?;

        match &self.tunnel {
            TunnelConfig::Direct { resolved_ips } => {
                if let Some(ips) = resolved_ips {
                    let host = match postgres_config.get_hosts() {
                        [Host::Tcp(host)] => host,
                        _ => bail_generic!(
                            "only TCP connections to a single PostgreSQL server are supported"
                        ),
                    }
                    .to_owned();
                    // Associate each resolved ip with the exact same, singular host, for tls
                    // verification. We are required to do this dance because `tokio-postgres`
                    // enforces that the number of 'host' and 'hostaddr' values must be the same.
                    for (idx, ip) in ips.iter().enumerate() {
                        if idx != 0 {
                            postgres_config.host(&host);
                        }
                        postgres_config.hostaddr(ip.clone());
                    }
                };

                let (client, connection) = async move { postgres_config.connect(tls).await }
                    .run_in_task_if(self.in_task, || "pg_connect".to_string())
                    .await?;

                let client = Client {
                    inner: client,
                    _connection_handle: task::spawn(|| task_name, async {
                        if let Err(e) = connection.await {
                            warn!("postgres direct connection failed: {e}");
                        }
                    })
                    .abort_on_drop(),
                };
                Ok(client)
            }
            TunnelConfig::Ssh { config } => {
                let (host, port) = self.address()?;
                let tunnel = ssh_tunnel_manager
                    .connect(
                        config.clone(),
                        host,
                        port,
                        self.ssh_timeout_config,
                        self.in_task,
                    )
                    .await
                    .map_err(PostgresError::Ssh)?;

                let tls = MakeTlsConnect::<TokioTcpStream>::make_tls_connect(&mut tls, host)
                    .map_err(|e| {
                        PostgresError::Generic(anyhow::anyhow!(
                            "invalid TLS server name {host:?}: {e}"
                        ))
                    })?;
                let tcp_stream = TokioTcpStream::connect(tunnel.local_addr())
                    .await
                    .map_err(PostgresError::SshIo)?;
                // Because we are connecting to a local host/port, we don't configure any TCP
                // keepalive settings. The connection is entirely local to the machine running the
                // process and we trust the kernel to keep a local connection alive without keepalives.
                //
                // Ideally we'd be able to configure SSH to enable TCP keepalives on the other
                // end of the tunnel, between the SSH bastion host and the PostgreSQL server,
                // but SSH does not expose an option for this.
                let (client, connection) =
                    async move { postgres_config.connect_raw(tcp_stream, tls).await }
                        .run_in_task_if(self.in_task, || "pg_connect".to_string())
                        .await?;

                let client = Client {
                    inner: client,
                    _connection_handle: task::spawn(|| task_name, async {
                        let _tunnel = tunnel; // Keep SSH tunnel alive for duration of connection.
                        if let Err(e) = connection.await {
                            warn!("postgres via SSH tunnel connection failed: {e}");
                        }
                    })
                    .abort_on_drop(),
                };
                Ok(client)
            }
            TunnelConfig::AwsPrivatelink { connection_id } => {
                // This section of code is somewhat subtle. We are overriding the host
                // for the actual TCP connection to be the PrivateLink host, but leaving the host
                // for TLS verification as the original host. Managing the
                // `tokio_postgres::Config` to do this is somewhat confusing, and requires we edit
                // the singular host in place.

                let privatelink_host = mz_cloud_resources::vpc_endpoint_name(*connection_id);
                let privatelink_addrs = tokio::net::lookup_host((privatelink_host, 0)).await?;

                // Override the actual IPs to connect to for the TCP connection, leaving the original host in-place
                // for TLS verification
                let host = match postgres_config.get_hosts() {
                    [Host::Tcp(host)] => host,
                    _ => bail_generic!(
                        "only TCP connections to a single PostgreSQL server are supported"
                    ),
                }
                .to_owned();
                // Associate each resolved ip with the exact same, singular host, for tls
                // verification. We are required to do this dance because `tokio-postgres`
                // enforces that the number of 'host' and 'hostaddr' values must be the same.
                for (idx, addr) in privatelink_addrs.enumerate() {
                    if idx != 0 {
                        postgres_config.host(&host);
                    }
                    postgres_config.hostaddr(addr.ip());
                }

                let (client, connection) = async move { postgres_config.connect(tls).await }
                    .run_in_task_if(self.in_task, || "pg_connect".to_string())
                    .await?;

                let client = Client {
                    inner: client,
                    _connection_handle: task::spawn(|| task_name, async {
                        if let Err(e) = connection.await {
                            warn!("postgres AWS link connection failed: {e}");
                        }
                    })
                    .abort_on_drop(),
                };
                Ok(client)
            }
        }
    }

    pub fn get_user(&self) -> Option<&str> {
        self.inner.get_user()
    }

    pub fn get_dbname(&self) -> Option<&str> {
        self.inner.get_dbname()
    }
}

/// Reports whether the server refused the connection's credentials, which is
/// SQLSTATE class 28.
///
/// Amazon RDS was observed to answer two kinds of refused IAM connection
/// with an error in this class. With IAM authentication disabled for
/// replication, it reports `password authentication failed`. With a token
/// signed by a revoked role session, it reports `PAM authentication failed`.
fn is_authentication_failure(error: &PostgresError) -> bool {
    match error {
        PostgresError::Postgres(e) => {
            let code = e.code();
            code == Some(&SqlState::INVALID_PASSWORD)
                || code == Some(&SqlState::INVALID_AUTHORIZATION_SPECIFICATION)
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use aws_credential_types::Credentials;
    use aws_credential_types::provider::SharedCredentialsProvider;
    use aws_types::SdkConfig;

    use super::*;

    /// Returns a config that authenticates `inner` with an IAM token, and the
    /// access key IDs of the tokens that were reported as rejected.
    fn iam_config(inner: tokio_postgres::Config) -> (Config, Arc<Mutex<Vec<String>>>) {
        let rejected = Arc::new(Mutex::new(Vec::new()));
        let credentials = Credentials::new("akid-test", "secret", None, None, "test");
        let aws_config = SdkConfig::builder()
            .credentials_provider(SharedCredentialsProvider::new(credentials))
            .build();
        let iam_auth = RdsIamAuth::new(aws_config).on_token_rejected({
            let rejected = Arc::clone(&rejected);
            move |access_key_id: &str| {
                let mut rejected = rejected.lock().expect("lock poisoned");
                rejected.push(access_key_id.to_owned());
            }
        });
        let config = Config::new(
            inner,
            TunnelConfig::Direct { resolved_ips: None },
            SshTimeoutConfig::default(),
            InTask::No,
            Some(iam_auth),
        )
        .expect("valid config");
        (config, rejected)
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `getauxval` on OS `linux`
    async fn refused_login_reports_the_token() {
        let Ok(url) = std::env::var("POSTGRES_URL") else {
            println!("skipped: POSTGRES_URL is not set, so there is no server to connect to");
            return;
        };
        let mut inner: tokio_postgres::Config = url.parse().expect("valid POSTGRES_URL");
        // No such role exists, so the server refuses the login whichever
        // authentication method it uses for the connection.
        inner
            .user("mz_iam_auth_test_no_such_role")
            .dbname("postgres");
        let (config, rejected) = iam_config(inner);

        let error = config
            .connect("test", &SshTunnelManager::default())
            .await
            .err()
            .expect("the server must refuse the login");
        assert!(
            is_authentication_failure(&error),
            "expected an authentication failure, got: {error}"
        );
        assert_eq!(
            *rejected.lock().expect("lock poisoned"),
            vec!["akid-test".to_owned()]
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `getauxval` on OS `linux`
    async fn unreachable_server_does_not_report_the_token() {
        let mut inner = tokio_postgres::Config::new();
        // Nothing listens on this port, so the connection fails before the
        // server sees the token.
        inner
            .host("localhost")
            .port(1)
            .user("postgres")
            .dbname("postgres")
            .connect_timeout(Duration::from_secs(10));
        let (config, rejected) = iam_config(inner);

        let error = config
            .connect("test", &SshTunnelManager::default())
            .await
            .err()
            .expect("nothing listens on the port");
        assert!(
            !is_authentication_failure(&error),
            "expected a connection failure, got: {error}"
        );
        assert!(rejected.lock().expect("lock poisoned").is_empty());
    }
}
