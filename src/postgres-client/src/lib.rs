// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! A Postgres client that uses deadpool as a connection pool and comes with
//! common/default configuration options.

#![warn(missing_docs, missing_debug_implementations)]
#![warn(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    clippy::clone_on_ref_ptr
)]

pub mod error;
pub mod metrics;

use std::fmt::Write;
use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::anyhow;
use deadpool::managed::{
    self, Hook, HookError, Metrics, Object, Pool, RecycleError, RecycleResult,
};
use deadpool_postgres::tokio_postgres::config::SslMode;
use deadpool_postgres::tokio_postgres::{self, Config};
use deadpool_postgres::{
    ClientWrapper as DeadpoolClient, Manager as PgManager, ManagerConfig, RecyclingMethod, Runtime,
    Status,
};
use google_cloud_auth::credentials::Builder as CredentialsBuilder;
use google_cloud_auth::errors::CredentialsError;
use mz_ore::cast::{CastFrom, CastLossy};
use mz_ore::metrics::Counter;
use mz_ore::now::SYSTEM_TIME;
use mz_ore::url::SensitiveUrl;
use mz_tls_util::MakeRustlsConnect;
use tracing::{debug, warn};

use crate::error::{ConnectionError, PoolError, PostgresError};
use crate::metrics::PostgresClientMetrics;

/// Configuration knobs for [PostgresClient].
pub trait PostgresClientKnobs: std::fmt::Debug + Send + Sync {
    /// Maximum number of connections allowed in a pool.
    fn connection_pool_max_size(&self) -> usize;
    /// The maximum time to wait to obtain a connection, if any.
    fn connection_pool_max_wait(&self) -> Option<Duration>;
    /// Minimum TTL of a connection. It is expected that connections are
    /// routinely culled to balance load to the backing store.
    fn connection_pool_ttl(&self) -> Duration;
    /// Minimum time between TTLing connections. Helps stagger reconnections
    /// to avoid stampeding the backing store.
    fn connection_pool_ttl_stagger(&self) -> Duration;
    /// Time to wait for a connection to be made before retrying.
    fn connect_timeout(&self) -> Duration;
    /// TCP user timeout for connections.
    fn tcp_user_timeout(&self) -> Duration;
    /// Amount of idle time before a TCP keepalive packet is sent on a connection.
    fn keepalives_idle(&self) -> Duration;
    /// Time interval between TCP keepalive probes.
    fn keepalives_interval(&self) -> Duration;
    /// Maximum number of TCP keepalive probes that will be sent before dropping a connection.
    fn keepalives_retries(&self) -> u32;
    /// Server-side `statement_timeout` to set on each connection. A value of
    /// zero is a sentinel that means "do not set a statement timeout".
    fn statement_timeout(&self) -> Duration;
}

/// The transaction isolation level applied to new connections.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IsolationLevel {
    /// `SERIALIZABLE` — the strongest level; the historical default for consensus.
    Serializable,
    /// `READ COMMITTED` — for callers (e.g. consensus) whose queries are correct without
    /// serializable isolation (relying instead on the `PRIMARY KEY` / `FOR UPDATE` / `ON CONFLICT`).
    ReadCommitted,
}

impl IsolationLevel {
    /// The `SET SESSION CHARACTERISTICS` statement that selects this isolation level.
    fn set_characteristics_sql(self) -> &'static str {
        match self {
            IsolationLevel::Serializable => {
                "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE"
            }
            IsolationLevel::ReadCommitted => {
                "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED"
            }
        }
    }
}

/// Resolves the isolation level to apply to a connection. It is invoked once per connection
/// creation, so a dyncfg-backed resolver lets a change take effect as the pool cycles connections.
pub type IsolationLevelFn = Arc<dyn Fn() -> IsolationLevel + Send + Sync>;

/// A connection handed out by [`PostgresClient::get_connection`]. Dereferences to a [`Client`],
/// which additionally records the [`IsolationLevel`] the connection was created under.
pub type Connection = Object<Manager>;

/// A pooled Postgres connection tagged with the [`IsolationLevel`] it was created under.
///
/// The isolation level is applied once at creation and is fixed for the life of the connection.
#[derive(Debug)]
pub struct Client {
    inner: DeadpoolClient,
    isolation: IsolationLevel,
}

impl Client {
    /// The [`IsolationLevel`] this connection was configured with when it was created.
    pub fn isolation_level(&self) -> IsolationLevel {
        self.isolation
    }
}

impl Deref for Client {
    type Target = DeadpoolClient;

    fn deref(&self) -> &DeadpoolClient {
        &self.inner
    }
}

impl DerefMut for Client {
    fn deref_mut(&mut self) -> &mut DeadpoolClient {
        &mut self.inner
    }
}

/// The URL parameter that selects IAM authentication. It is ours, not a PostgreSQL connection
/// option, so it has to be removed before the URL is parsed as a [`Config`].
const IAM_AUTH_PARAM: &str = "iam_auth";

/// The scope of the access tokens that Cloud SQL accepts as a database password.
const GCP_SQL_LOGIN_SCOPE: &str = "https://www.googleapis.com/auth/sqlservice.login";

/// Splits the `iam_auth` parameter off `url`, returning the rest of the URL and the parameter's
/// value.
fn split_iam_auth(url: &SensitiveUrl) -> (String, Option<String>) {
    let mut iam_auth = None;
    // NOTE: filter the raw query string. Rebuilding it from `query_pairs` would write a space as
    // `+`, which the PostgreSQL URL parser does not decode.
    let rest: Vec<_> = url
        .query()
        .unwrap_or_default()
        .split('&')
        .filter(|pair| match pair.split_once('=') {
            Some((IAM_AUTH_PARAM, value)) => {
                iam_auth = Some(value.to_owned());
                false
            }
            _ => true,
        })
        .collect();
    if iam_auth.is_none() {
        return (url.to_string_unredacted(), None);
    }
    let mut url = url.0.clone();
    let rest = rest.join("&");
    url.set_query(Some(rest.as_str()).filter(|query| !query.is_empty()));
    (url.to_string(), iam_auth)
}

/// Parses `url` into a [`Config`], ignoring the parameters that only [`PostgresClient`]
/// understands.
pub fn parse_config(url: &SensitiveUrl) -> Result<Config, tokio_postgres::Error> {
    split_iam_auth(url).0.parse()
}

/// Fetches the access token to use as the password of a new connection.
type TokenFn = Arc<
    dyn Fn() -> Pin<Box<dyn Future<Output = Result<String, CredentialsError>> + Send>>
        + Send
        + Sync,
>;

/// Returns a [`TokenFn`] backed by GCP application default credentials.
///
/// NOTE: this must be called from within a tokio runtime, because the credentials spawn the task
/// that refreshes the token.
fn gcp_token_fn() -> Result<TokenFn, PostgresError> {
    let credentials = CredentialsBuilder::default()
        .with_scopes([GCP_SQL_LOGIN_SCOPE])
        .build_access_token_credentials()
        .map_err(|e| PostgresError::Determinate(anyhow::Error::new(e)))?;
    Ok(Arc::new(move || {
        let credentials = credentials.clone();
        Box::pin(async move { Ok(credentials.access_token().await?.token) })
    }))
}

/// Opens connections that authenticate with a freshly fetched access token as the password.
struct IamConnect {
    config: Config,
    tls: MakeRustlsConnect,
    token: TokenFn,
}

impl IamConnect {
    async fn connect(&self) -> Result<DeadpoolClient, ConnectionError> {
        let token = (self.token)().await.map_err(ConnectionError::Token)?;
        let mut config = self.config.clone();
        config.password(token);
        let (client, connection) = config.connect(self.tls.clone()).await?;
        let conn_task = mz_ore::task::spawn(|| "postgres_client_iam_connection", async move {
            if let Err(e) = connection.await {
                warn!("postgres connection error: {}", e);
            }
        });
        Ok(DeadpoolClient::new(client, conn_task.into_tokio_handle()))
    }
}

/// A deadpool [`managed::Manager`] wrapping [`deadpool_postgres::Manager`]. It applies a
/// per-connection isolation level at creation and records that level on every [`Client`] it hands
/// out.
pub struct Manager {
    inner: PgManager,
    /// Set under IAM authentication, where `inner` cannot open connections because it holds no
    /// password. `inner` still recycles and detaches them.
    iam: Option<IamConnect>,
    /// Resolves the isolation level to apply. Invoked once per connection so a dyncfg-backed
    /// resolver takes effect as the pool cycles connections.
    isolation: IsolationLevelFn,
    knobs: Arc<dyn PostgresClientKnobs>,
    connections_created: Counter,
}

impl std::fmt::Debug for Manager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Manager")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl managed::Manager for Manager {
    type Type = Client;
    type Error = ConnectionError;

    async fn create(&self) -> Result<Client, ConnectionError> {
        let inner = match &self.iam {
            None => self.inner.create().await?,
            Some(iam) => iam.connect().await?,
        };
        self.connections_created.inc();

        // Resolved per connection so a dyncfg-backed isolation level takes effect as the pool
        // cycles connections. Defaults to SERIALIZABLE (see `PostgresClientConfig::new`).
        let isolation = (self.isolation)();
        let mut setup = isolation.set_characteristics_sql().to_owned();
        // A zero `statement_timeout` is our sentinel for "leave it unset". We only emit the `SET`
        // when non-zero so we don't override a timeout configured out of band.
        let statement_timeout = self.knobs.statement_timeout();
        if !statement_timeout.is_zero() {
            // A bare integer value for `statement_timeout` is interpreted as milliseconds.
            write!(
                setup,
                "; SET statement_timeout = {}",
                statement_timeout.as_millis()
            )
            .expect("writing to a String never fails");
        }
        debug!("opened new postgres connection");
        // This must surface as `tokio_postgres::Error`, which the pool's error type wraps. Using
        // `mz_postgres_util` wrappers would change the error type.
        #[allow(clippy::disallowed_methods)]
        inner.batch_execute(&setup).await?;

        Ok(Client { inner, isolation })
    }

    async fn recycle(
        &self,
        client: &mut Client,
        metrics: &Metrics,
    ) -> RecycleResult<ConnectionError> {
        self.inner
            .recycle(&mut client.inner, metrics)
            .await
            .map_err(|e| match e {
                RecycleError::Message(msg) => RecycleError::Message(msg),
                RecycleError::Backend(e) => RecycleError::Backend(e.into()),
            })
    }

    fn detach(&self, client: &mut Client) {
        self.inner.detach(&mut client.inner)
    }
}

/// Configuration for creating a [PostgresClient].
#[derive(Clone)]
pub struct PostgresClientConfig {
    url: SensitiveUrl,
    knobs: Arc<dyn PostgresClientKnobs>,
    metrics: PostgresClientMetrics,
    isolation: IsolationLevelFn,
}

impl std::fmt::Debug for PostgresClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresClientConfig")
            .field("url", &self.url)
            .finish_non_exhaustive()
    }
}

impl PostgresClientConfig {
    /// Returns a new [PostgresClientConfig] for use in production. Connections default to
    /// `SERIALIZABLE`; use [PostgresClientConfig::with_isolation] to override.
    pub fn new(
        url: SensitiveUrl,
        knobs: Arc<dyn PostgresClientKnobs>,
        metrics: PostgresClientMetrics,
    ) -> Self {
        PostgresClientConfig {
            url,
            knobs,
            metrics,
            isolation: Arc::new(|| IsolationLevel::Serializable),
        }
    }

    /// Sets the resolver that picks the isolation level applied to each new connection.
    pub fn with_isolation(mut self, isolation: IsolationLevelFn) -> Self {
        self.isolation = isolation;
        self
    }
}

/// A Postgres client wrapper that uses deadpool as a connection pool.
pub struct PostgresClient {
    pool: Pool<Manager>,
    knobs: Arc<dyn PostgresClientKnobs>,
    metrics: PostgresClientMetrics,
}

impl std::fmt::Debug for PostgresClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresClient").finish_non_exhaustive()
    }
}

impl PostgresClient {
    /// Open a [PostgresClient] using the given `config`.
    ///
    /// A URL with the parameter `iam_auth=gcp` logs in to Cloud SQL with an IAM access token
    /// from the GCP application default credentials in place of a password.
    pub fn open(config: PostgresClientConfig) -> Result<Self, PostgresError> {
        let (url, iam_auth) = split_iam_auth(&config.url);
        let pg_config: Config = url.parse()?;
        let token = match iam_auth.as_deref() {
            None => None,
            Some("gcp") => {
                // The token is a bearer credential sent as the password, so it must not go out
                // in plaintext. The default `prefer` falls back to plaintext if the server
                // declines TLS.
                if !matches!(
                    pg_config.get_ssl_mode(),
                    SslMode::Require | SslMode::VerifyCa | SslMode::VerifyFull
                ) {
                    return Err(PostgresError::Determinate(anyhow!(
                        "{IAM_AUTH_PARAM}=gcp requires sslmode to be require, verify-ca, or \
                         verify-full"
                    )));
                }
                if pg_config.get_password().is_some() {
                    return Err(PostgresError::Determinate(anyhow!(
                        "{IAM_AUTH_PARAM}=gcp cannot be combined with a password"
                    )));
                }
                Some(gcp_token_fn()?)
            }
            Some(other) => {
                return Err(PostgresError::Determinate(anyhow!(
                    "unsupported {IAM_AUTH_PARAM} value {other:?}, expected \"gcp\""
                )));
            }
        };
        Self::open_with_token(config, pg_config, token)
    }

    fn open_with_token(
        config: PostgresClientConfig,
        mut pg_config: Config,
        token: Option<TokenFn>,
    ) -> Result<Self, PostgresError> {
        pg_config.connect_timeout(config.knobs.connect_timeout());
        pg_config.tcp_user_timeout(config.knobs.tcp_user_timeout());

        // Configuring keepalives is important to ensure we can detect broken connections quickly.
        // TCP_USER_TIMEOUT is not sufficient as it only enforces a timeout on ACKs for transmitted
        // data, which only helps if we... transmit data.
        pg_config.keepalives(true);
        pg_config.keepalives_idle(config.knobs.keepalives_idle());
        pg_config.keepalives_interval(config.knobs.keepalives_interval());
        pg_config.keepalives_retries(config.knobs.keepalives_retries());

        let tls = mz_tls_util::make_tls_rustls(&pg_config)
            .map_err(|tls_err| PostgresError::Indeterminate(tls_err.into()))?;

        let iam = token.map(|token| IamConnect {
            config: pg_config.clone(),
            tls: tls.clone(),
            token,
        });
        let pg_manager = PgManager::from_config(
            pg_config,
            tls,
            ManagerConfig {
                recycling_method: RecyclingMethod::Fast,
            },
        );
        // The isolation level and `statement_timeout` are applied inside `Manager::create` so the
        // resolved level can be recorded on each connection it hands out.
        let manager = Manager {
            inner: pg_manager,
            iam,
            isolation: Arc::clone(&config.isolation),
            knobs: Arc::clone(&config.knobs),
            connections_created: config.metrics.connpool_connections_created.clone(),
        };

        let last_ttl_connection = AtomicU64::new(0);
        let ttl_reconnections = config.metrics.connpool_ttl_reconnections.clone();
        let knobs = Arc::clone(&config.knobs);
        let builder = Pool::builder(manager);
        let builder = match config.knobs.connection_pool_max_wait() {
            None => builder,
            Some(wait) => builder.wait_timeout(Some(wait)).runtime(Runtime::Tokio1),
        };
        let pool = builder
            .max_size(config.knobs.connection_pool_max_size())
            .pre_recycle(Hook::sync_fn(move |_client, conn_metrics| {
                // proactively TTL connections to rebalance load to Postgres/CRDB. this helps
                // fix skew when downstream DB operations (e.g. CRDB rolling restart) result
                // in uneven load to each node, and works to reduce the # of connections
                // maintained by the pool after bursty workloads.

                // add a bias towards TTLing older connections first
                if conn_metrics.age() < config.knobs.connection_pool_ttl() {
                    return Ok(());
                }

                let last_ttl = last_ttl_connection.load(Ordering::SeqCst);
                let now = (SYSTEM_TIME)();
                let elapsed_since_last_ttl = Duration::from_millis(now.saturating_sub(last_ttl));

                // stagger out reconnections to avoid stampeding the DB
                if elapsed_since_last_ttl > config.knobs.connection_pool_ttl_stagger()
                    && last_ttl_connection
                        .compare_exchange_weak(last_ttl, now, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                {
                    ttl_reconnections.inc();
                    // A `pre_recycle` error discards the connection and the pool moves on to the
                    // next one.
                    return Err(HookError::message("connection has been TTLed"));
                }

                Ok(())
            }))
            .build()
            .expect("postgres connection pool built with incorrect parameters");

        Ok(PostgresClient {
            pool,
            knobs,
            metrics: config.metrics,
        })
    }

    fn status_metrics(&self, status: Status) {
        // Negative when tasks are waiting for a connection.
        self.metrics
            .connpool_available
            .set(f64::cast_lossy(status.available) - f64::cast_lossy(status.waiting));
        self.metrics.connpool_size.set(u64::cast_from(status.size));
        // Don't bother reporting the maximum size of the pool... we know that from config.
    }

    /// The current [`Status`] of the connection pool.
    ///
    /// NOTE: this briefly locks the pool.
    pub fn status(&self) -> Status {
        self.pool.status()
    }

    /// Gets connection from the pool or waits for one to become available.
    pub async fn get_connection(&self) -> Result<Connection, PoolError> {
        let start = Instant::now();
        // note that getting the pool status here requires briefly locking the pool
        let status = self.pool.status();
        // Apply knob changes to the pool cap without a restart, so an operator
        // can grow (or shrink) the pool during an incident or ahead of planned
        // CRDB maintenance. Shrinking is graceful: deadpool drops surplus
        // connections as they are returned.
        let max_size = self.knobs.connection_pool_max_size();
        if status.max_size != max_size {
            self.pool.resize(max_size);
        }
        self.status_metrics(status);
        let res = self.pool.get().await;
        if let Err(PoolError::Backend(err)) = &res {
            debug!("error establishing connection: {}", err);
            self.metrics.connpool_connection_errors.inc();
        }
        self.metrics
            .connpool_acquire_seconds
            .inc_by(start.elapsed().as_secs_f64());
        self.metrics.connpool_acquires.inc();
        self.status_metrics(self.pool.status());
        res
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;
    use std::sync::atomic::AtomicUsize;

    use mz_ore::metrics::MetricsRegistry;

    use super::*;

    #[derive(Debug)]
    struct TestKnobs {
        max_size: AtomicUsize,
    }

    impl PostgresClientKnobs for TestKnobs {
        fn connection_pool_max_size(&self) -> usize {
            self.max_size.load(Ordering::SeqCst)
        }
        fn connection_pool_max_wait(&self) -> Option<Duration> {
            Some(Duration::from_secs(1))
        }
        fn connection_pool_ttl(&self) -> Duration {
            Duration::MAX
        }
        fn connection_pool_ttl_stagger(&self) -> Duration {
            Duration::MAX
        }
        fn connect_timeout(&self) -> Duration {
            Duration::from_secs(5)
        }
        fn tcp_user_timeout(&self) -> Duration {
            Duration::ZERO
        }
        fn keepalives_idle(&self) -> Duration {
            Duration::from_secs(10)
        }
        fn keepalives_interval(&self) -> Duration {
            Duration::from_secs(5)
        }
        fn keepalives_retries(&self) -> u32 {
            5
        }
        fn statement_timeout(&self) -> Duration {
            Duration::ZERO
        }
    }

    /// Verifies that a changed `connection_pool_max_size` knob is applied to a
    /// live pool on the next acquire, without reopening the client.
    ///
    /// Requires a running Postgres/CRDB, opted into via the same environment
    /// variable as the persist external-storage tests. No-op otherwise so
    /// `cargo test` works on unconfigured environments.
    #[mz_ore::test(tokio::test(flavor = "multi_thread"))]
    async fn pool_resize_applies_on_acquire() {
        let url = match std::env::var("MZ_PERSIST_EXTERNAL_STORAGE_TEST_POSTGRES_URL") {
            Ok(url) => SensitiveUrl::from_str(&url).expect("valid url"),
            Err(_) => return,
        };
        let knobs = Arc::new(TestKnobs {
            max_size: AtomicUsize::new(2),
        });
        let dyn_knobs: Arc<dyn PostgresClientKnobs> = Arc::<TestKnobs>::clone(&knobs);
        let config = PostgresClientConfig::new(
            url,
            dyn_knobs,
            PostgresClientMetrics::new(&MetricsRegistry::new(), "mz_postgres_client_test"),
        );
        let client = PostgresClient::open(config).expect("open client");

        let conn = client.get_connection().await.expect("connection");
        assert_eq!(client.status().max_size, 2);

        // Growing applies on the next acquire.
        knobs.max_size.store(5, Ordering::SeqCst);
        let conn2 = client.get_connection().await.expect("connection");
        assert_eq!(client.status().max_size, 5);

        // Shrinking applies too. Surplus connections are dropped as they are
        // returned to the pool.
        knobs.max_size.store(1, Ordering::SeqCst);
        drop(conn);
        drop(conn2);
        let _conn3 = client.get_connection().await.expect("connection");
        assert_eq!(client.status().max_size, 1);
    }

    fn test_config(url: &str) -> PostgresClientConfig {
        PostgresClientConfig::new(
            SensitiveUrl::from_str(url).expect("valid url"),
            Arc::new(TestKnobs {
                max_size: AtomicUsize::new(2),
            }),
            PostgresClientMetrics::new(&MetricsRegistry::new(), "mz_postgres_client_test"),
        )
    }

    /// Returns a [`TokenFn`] that counts its calls in `calls`, fails the first `failures` of
    /// them, and then returns `token`.
    fn fake_token_fn(calls: Arc<AtomicUsize>, failures: usize, token: String) -> TokenFn {
        Arc::new(move || {
            let call = calls.fetch_add(1, Ordering::SeqCst);
            let token = token.clone();
            Box::pin(async move {
                if call < failures {
                    Err(CredentialsError::from_msg(false, "no token"))
                } else {
                    Ok(token)
                }
            })
        })
    }

    /// Opens an IAM-mode client against the PostgreSQL at `POSTGRES_URL`, with a fake token
    /// source that fails its first `failures` calls. Returns `None` if `POSTGRES_URL` is unset.
    ///
    /// The URL's password is moved out of the connection config and into the fake. In CI,
    /// `POSTGRES_URL` reaches a server that checks passwords (`test/postgres/pg_hba.conf`), so the
    /// login only succeeds if the token is sent as the password.
    ///
    /// NOTE: the metadata store URL that the other tests here use logs in as `root`, which CI's
    /// CockroachDB (`--insecure`) and PostgreSQL (`trust`) accept with any password.
    fn open_with_fake_token(failures: usize) -> Option<(PostgresClient, Arc<AtomicUsize>)> {
        let url = std::env::var("POSTGRES_URL").ok()?;
        let config = test_config(&url);
        let with_password = parse_config(&config.url).expect("valid config");
        let token = String::from_utf8(with_password.get_password().unwrap_or(b"token").to_vec())
            .expect("utf-8 password");
        let mut url = config.url.clone();
        url.0.set_password(None).expect("url has a host");
        let pg_config = parse_config(&url).expect("valid config");
        assert_eq!(pg_config.get_password(), None);
        let calls = Arc::new(AtomicUsize::new(0));
        let token = fake_token_fn(Arc::clone(&calls), failures, token);
        let client =
            PostgresClient::open_with_token(config, pg_config, Some(token)).expect("open client");
        Some((client, calls))
    }

    #[mz_ore::test]
    fn iam_auth_is_split_off_the_url() {
        let split = |url: &str| split_iam_auth(&SensitiveUrl::from_str(url).expect("valid url"));

        assert_eq!(
            split("postgres://u:p@host/db?sslmode=require&iam_auth=gcp&options=-c%20a%3Db"),
            (
                "postgres://u:p@host/db?sslmode=require&options=-c%20a%3Db".into(),
                Some("gcp".into())
            ),
        );
        assert_eq!(
            split("postgres://u@host/db?iam_auth=gcp"),
            ("postgres://u@host/db".into(), Some("gcp".into())),
        );
        assert_eq!(
            split("postgres://u:p@host/db?sslmode=require"),
            ("postgres://u:p@host/db?sslmode=require".into(), None),
        );

        let url = SensitiveUrl::from_str("postgres://u@host/db?sslmode=require&iam_auth=gcp")
            .expect("valid url");
        let pg_config = parse_config(&url).expect("iam_auth is not passed to the parser");
        assert_eq!(pg_config.get_user(), Some("u"));
    }

    #[mz_ore::test]
    fn unknown_iam_auth_value_is_rejected() {
        let config = test_config("postgres://u@host/db?sslmode=require&iam_auth=aws");
        let err = PostgresClient::open(config).expect_err("unknown iam_auth value");
        assert!(err.to_string().contains("unsupported iam_auth"), "{err}");
    }

    #[mz_ore::test]
    fn iam_auth_requires_tls() {
        for params in [
            "iam_auth=gcp",
            "sslmode=disable&iam_auth=gcp",
            "sslmode=prefer&iam_auth=gcp",
        ] {
            let config = test_config(&format!("postgres://u@host/db?{params}"));
            let err = PostgresClient::open(config).expect_err("sslmode without TLS");
            assert!(
                err.to_string().contains("requires sslmode"),
                "{params}: {err}"
            );
        }
    }

    #[mz_ore::test]
    fn iam_auth_rejects_a_password() {
        let config = test_config("postgres://u:p@host/db?sslmode=require&iam_auth=gcp");
        let err = PostgresClient::open(config).expect_err("password with iam_auth");
        assert!(err.to_string().contains("password"), "{err}");
    }

    #[mz_ore::test(tokio::test)]
    async fn token_failure_is_a_typed_connection_error() {
        let config = test_config("postgres://u@localhost/db");
        let metrics = config.metrics.clone();
        let pg_config = parse_config(&config.url).expect("valid config");
        let token = fake_token_fn(Arc::new(AtomicUsize::new(0)), usize::MAX, String::new());
        let client =
            PostgresClient::open_with_token(config, pg_config, Some(token)).expect("open client");

        let err = client.get_connection().await.expect_err("no token");
        assert!(
            matches!(err, PoolError::Backend(ConnectionError::Token(_))),
            "{err:?}"
        );
        assert!(matches!(
            PostgresError::from(err),
            PostgresError::Indeterminate(_)
        ));
        assert_eq!(metrics.connpool_connection_errors.get(), 1.0);
    }

    #[mz_ore::test(tokio::test(flavor = "multi_thread"))]
    async fn each_new_connection_fetches_a_token() {
        let Some((client, calls)) = open_with_fake_token(0) else {
            return;
        };

        let conn = client.get_connection().await.expect("connection");
        let conn2 = client.get_connection().await.expect("connection");
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        // A pooled connection is reused without another token.
        drop(conn);
        drop(conn2);
        let _conn3 = client.get_connection().await.expect("connection");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[mz_ore::test(tokio::test(flavor = "multi_thread"))]
    async fn pool_recovers_after_token_failure() {
        let Some((client, calls)) = open_with_fake_token(1) else {
            return;
        };

        let err = client.get_connection().await.expect_err("no token");
        assert!(
            matches!(err, PoolError::Backend(ConnectionError::Token(_))),
            "{err:?}"
        );
        let _conn = client.get_connection().await.expect("connection");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(client.status().size, 1);
    }
}
