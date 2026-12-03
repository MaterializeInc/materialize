// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Connecting to a Spanner database.

use std::sync::Arc;

use google_cloud_auth::credentials::{anonymous, service_account};
use google_cloud_spanner::client::{DatabaseClient, Spanner};
use google_cloud_spanner::statement::Statement;
use google_cloud_spanner::transaction::{BeginTransactionOption, TimestampBound};
use google_cloud_spanner::value::Value as SpannerValue;
use mz_source_sdk::Offset;
use serde::{Deserialize, Serialize};

use crate::error::Error;
use crate::types::offset_from_timestamp;

/// Where and how to connect.
#[derive(Clone, Debug)]
pub struct ConnectionConfig {
    pub project: String,
    pub instance: String,
    pub database: String,
    pub auth: Auth,
}

/// How to authenticate.
#[derive(Clone)]
pub enum Auth {
    /// A service account key file, as JSON text.
    ServiceAccountJson(String),
    /// A Spanner emulator at `host:port`, without TLS or authentication.
    Emulator { host: String },
}

impl std::fmt::Debug for Auth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Auth::ServiceAccountJson(_) => f.write_str("ServiceAccountJson(<redacted>)"),
            Auth::Emulator { host } => f.debug_struct("Emulator").field("host", host).finish(),
        }
    }
}

/// The SQL dialect of a database. Serialized as Spanner's
/// `database_dialect` option value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Dialect {
    #[serde(rename = "GOOGLE_STANDARD_SQL")]
    GoogleSql,
    #[serde(rename = "POSTGRESQL")]
    PostgreSql,
}

impl Dialect {
    /// The placeholder for the `i`th (1-based) parameter, which is always
    /// bound under the name `p{i}`.
    pub(crate) fn param(self, i: usize) -> String {
        match self {
            Dialect::GoogleSql => format!("@p{i}"),
            Dialect::PostgreSql => format!("${i}"),
        }
    }

    pub(crate) fn quote_ident(self, ident: &str) -> String {
        match self {
            Dialect::GoogleSql => format!("`{}`", ident.replace('`', "\\`")),
            Dialect::PostgreSql => format!("\"{}\"", ident.replace('"', "\"\"")),
        }
    }

    /// The statement that sets one option of change stream `stream`.
    pub(crate) fn alter_change_stream(self, stream: &str, setting: &str) -> String {
        match self {
            Dialect::GoogleSql => format!("ALTER CHANGE STREAM {stream} SET OPTIONS ({setting})"),
            Dialect::PostgreSql => format!("ALTER CHANGE STREAM {stream} SET ({setting})"),
        }
    }
}

/// A connection to one Spanner database. Cheap to clone.
#[derive(Clone, Debug)]
pub struct SpannerClient {
    db: DatabaseClient,
    dialect: Dialect,
    database: Arc<str>,
}

impl SpannerClient {
    /// Connects and detects the database dialect.
    pub async fn connect(config: &ConnectionConfig) -> Result<SpannerClient, Error> {
        let builder = match &config.auth {
            Auth::ServiceAccountJson(key) => {
                let key: serde_json::Value = serde_json::from_str(key)
                    .map_err(|e| Error::Config(format!("service account key is not JSON: {e}")))?;
                let credentials = service_account::Builder::new(key)
                    .build()
                    .map_err(|e| Error::Config(format!("invalid service account key: {e}")))?;
                // NOTE: without an explicit endpoint, the client connects to
                // the emulator named by SPANNER_EMULATOR_HOST whenever that
                // variable is set in the process environment.
                Spanner::builder()
                    .with_endpoint("https://spanner.googleapis.com")
                    .with_credentials(credentials)
            }
            Auth::Emulator { host } => Spanner::builder()
                .with_endpoint(format!("http://{host}"))
                .with_credentials(anonymous::Builder::new().build()),
        };
        let spanner = builder
            .build()
            .await
            .map_err(|e| Error::Config(format!("building the Spanner client: {e}")))?;
        let database = format!(
            "projects/{}/instances/{}/databases/{}",
            config.project, config.instance, config.database
        );
        let db = spanner
            .database_client(database.clone())
            .build()
            .await
            .map_err(|e| Error::spanner(format!("connecting to {database}"), e))?;
        let mut client = SpannerClient {
            db,
            dialect: Dialect::GoogleSql,
            database: database.into(),
        };
        // This query is valid in both dialects.
        let rows = client
            .catalog_query(
                "SELECT option_value FROM information_schema.database_options \
                 WHERE option_name = 'database_dialect'",
                &[],
            )
            .await?;
        client.dialect = match rows.first().map(|r| r.str(0)) {
            Some("POSTGRESQL") => Dialect::PostgreSql,
            Some("GOOGLE_STANDARD_SQL") | None => Dialect::GoogleSql,
            Some(other) => return Err(Error::Config(format!("unknown database dialect {other}"))),
        };
        Ok(client)
    }

    pub fn dialect(&self) -> Dialect {
        self.dialect
    }

    /// The database path, `projects/<p>/instances/<i>/databases/<d>`.
    pub fn database(&self) -> &str {
        &self.database
    }

    /// A server-chosen timestamp T such that every transaction with commit
    /// timestamp <= T has committed. A snapshot read at T is complete, and T
    /// plus one microsecond is an upstream frontier.
    pub async fn current_timestamp(&self) -> Result<Offset, Error> {
        let tx = self
            .db
            .read_only_transaction()
            .set_begin_transaction_option(BeginTransactionOption::ExplicitBegin)
            .set_timestamp_bound(TimestampBound::strong())
            .build()
            .await
            .map_err(|e| Error::spanner("choosing a read timestamp", e))?;
        let ts = tx
            .read_timestamp()
            .ok_or_else(|| Error::Protocol("strong transaction has no read timestamp".into()))?;
        Ok(offset_from_timestamp(&ts))
    }

    pub(crate) fn db(&self) -> &DatabaseClient {
        &self.db
    }

    /// Runs a small strong query and collects its rows. Parameters bind to
    /// [`Dialect::param`] placeholders in order.
    pub(crate) async fn catalog_query(
        &self,
        sql: &str,
        params: &[&str],
    ) -> Result<Vec<CatalogRow>, Error> {
        let mut stmt = Statement::builder(sql);
        for (i, p) in params.iter().enumerate() {
            stmt = stmt.add_param(format!("p{}", i + 1), p.to_string());
        }
        let context = || format!("querying the catalog of {}", self.database);
        let mut rs = self
            .db
            .single_use()
            .build()
            .execute_query(stmt.build())
            .await
            .map_err(|e| Error::spanner(context(), e))?;
        let names: Arc<[String]> = rs
            .metadata()
            .column_names()
            .iter()
            .map(|n| n.to_lowercase())
            .collect();
        let mut rows = Vec::new();
        while let Some(row) = rs.next().await {
            let row = row.map_err(|e| Error::spanner(context(), e))?;
            rows.push(CatalogRow {
                names: Arc::clone(&names),
                values: row.into_values(),
            });
        }
        Ok(rows)
    }
}

/// A row of an `information_schema` query. Column lookups are by lowercase
/// name, because GoogleSQL reports uppercase names and PostgreSQL lowercase.
pub(crate) struct CatalogRow {
    names: Arc<[String]>,
    values: Vec<SpannerValue>,
}

impl CatalogRow {
    fn value(&self, col: impl CatalogColumn) -> Option<&SpannerValue> {
        let idx = col.index(&self.names)?;
        self.values.get(idx).filter(|v| !v.is_null())
    }

    pub(crate) fn str(&self, col: impl CatalogColumn) -> &str {
        self.value(col).and_then(|v| v.as_str()).unwrap_or("")
    }

    /// GoogleSQL reports BOOL, PostgreSQL `'YES'`/`'NO'`.
    pub(crate) fn bool(&self, col: impl CatalogColumn) -> bool {
        match self.value(col) {
            Some(v) => v.as_bool().unwrap_or_else(|| v.as_str() == Some("YES")),
            None => false,
        }
    }

    /// INT64 arrives as a string.
    pub(crate) fn i64(&self, col: impl CatalogColumn) -> i64 {
        self.value(col)
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0)
    }
}

pub(crate) trait CatalogColumn {
    fn index(&self, names: &[String]) -> Option<usize>;
}

impl CatalogColumn for usize {
    fn index(&self, _names: &[String]) -> Option<usize> {
        Some(*self)
    }
}

impl CatalogColumn for &str {
    fn index(&self, names: &[String]) -> Option<usize> {
        names.iter().position(|n| n == self)
    }
}
