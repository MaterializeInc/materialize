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

use google_cloud_auth::credentials::{Credentials, anonymous, service_account};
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

/// The `type`s of Google credential files other than service account keys.
const OTHER_CREDENTIAL_TYPES: &[&str] = &[
    "authorized_user",
    "external_account",
    "external_account_authorized_user",
    "gdch_service_account",
    "impersonated_service_account",
];

/// Builds credentials from the JSON text of a service account key, and signs a token with it so
/// that a malformed private key fails here.
///
/// NOTE: Errors must not quote the key, because they reach users, source statuses and logs. The
/// errors of `serde_json` and of the auth library do quote it: a bare JSON number fails with its
/// value, and a private key whose line breaks were escaped twice fails with the whole PEM line.
/// So this function reports its own messages and drops theirs.
async fn service_account_credentials(key: &str) -> Result<Credentials, Error> {
    let invalid = |problem: &str| Error::Config(format!("CREDENTIALS {problem}"));
    let json: serde_json::Value = serde_json::from_str(key).map_err(|e| {
        invalid(&format!(
            "is not valid JSON: syntax error at line {}, column {}",
            e.line(),
            e.column()
        ))
    })?;
    let Some(fields) = json.as_object() else {
        return Err(invalid("must be a JSON object, a service account key file"));
    };
    match fields.get("type").and_then(|t| t.as_str()) {
        Some("service_account") => {}
        Some(other) if OTHER_CREDENTIAL_TYPES.contains(&other) => {
            return Err(invalid(&format!(
                "holds {other} credentials, but only service account keys are supported"
            )));
        }
        _ => {
            return Err(invalid(
                "is not a service account key file, whose \"type\" is \"service_account\"",
            ));
        }
    }
    for field in [
        "client_email",
        "private_key_id",
        "private_key",
        "project_id",
    ] {
        if !fields.get(field).is_some_and(|v| v.is_string()) {
            return Err(invalid(&format!(
                "is not a valid service account key: {field} must be a string"
            )));
        }
    }
    let credentials = service_account::Builder::new(json)
        .build_access_token_credentials()
        .map_err(|_| invalid("is not a valid service account key"))?;
    credentials.access_token().await.map_err(|_| {
        invalid(
            "holds a private_key that cannot sign. It must be the PEM-encoded key of the key \
             file, with its line breaks.",
        )
    })?;
    Ok(Credentials::from(credentials))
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
            Dialect::GoogleSql => format!("`{}`", ident.replace('\\', "\\\\").replace('`', "\\`")),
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
        // NOTE: Both branches pin the endpoint. Without one, the client
        // connects to the emulator named by SPANNER_EMULATOR_HOST whenever
        // that variable is set in the process environment.
        let builder = match &config.auth {
            Auth::ServiceAccountJson(key) => Spanner::builder()
                .with_endpoint("https://spanner.googleapis.com")
                .with_credentials(service_account_credentials(key).await?),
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

#[cfg(test)]
mod tests {
    use aws_lc_rs::encoding::AsDer;
    use aws_lc_rs::rsa::{KeyPair, KeySize};
    use base64::Engine;
    use serde_json::json;

    use super::*;

    /// A service account key file with a freshly generated private key.
    fn key_file() -> serde_json::Value {
        let key = KeyPair::generate(KeySize::Rsa2048).unwrap();
        let der = key.as_der().unwrap();
        let base64 = base64::engine::general_purpose::STANDARD.encode(der.as_ref());
        let lines: Vec<&str> = base64
            .as_bytes()
            .chunks(64)
            .map(|line| std::str::from_utf8(line).unwrap())
            .collect();
        json!({
            "type": "service_account",
            "project_id": "p",
            "private_key_id": "k",
            "private_key": format!(
                "-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n",
                lines.join("\n")
            ),
            "client_email": "sa@p.iam.gserviceaccount.com",
        })
    }

    async fn error(key: &str) -> String {
        match service_account_credentials(key).await {
            Ok(_) => panic!("{key} is accepted"),
            Err(e) => e.to_string(),
        }
    }

    #[tokio::test] // allow(test-attribute)
    async fn service_account_keys_build_credentials() {
        let key = key_file().to_string();
        service_account_credentials(&key).await.unwrap();
    }

    #[tokio::test] // allow(test-attribute)
    async fn other_credential_types_are_rejected() {
        let authorized_user = json!({
            "type": "authorized_user",
            "client_id": "id",
            "client_secret": "s3cret",
            "refresh_token": "r3fresh",
        });
        assert_eq!(
            error(&authorized_user.to_string()).await,
            "invalid configuration: CREDENTIALS holds authorized_user credentials, but only \
             service account keys are supported"
        );
        // The auth library would fetch this URL for a subject token.
        let external_account = json!({
            "type": "external_account",
            "audience": "//iam.googleapis.com/x",
            "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
            "token_url": "https://sts.googleapis.com/v1/token",
            "credential_source": {"url": "http://169.254.169.254/token"},
        });
        assert_eq!(
            error(&external_account.to_string()).await,
            "invalid configuration: CREDENTIALS holds external_account credentials, but only \
             service account keys are supported"
        );
        // A service account key with another type would not be read as one either.
        let mut relabeled = key_file();
        relabeled["type"] = json!("external_account");
        assert!(
            error(&relabeled.to_string())
                .await
                .contains("external_account")
        );
    }

    #[tokio::test] // allow(test-attribute)
    async fn errors_never_quote_the_key() {
        let not_a_key = "invalid configuration: CREDENTIALS is not a service account key file, \
                         whose \"type\" is \"service_account\"";
        let not_an_object =
            "invalid configuration: CREDENTIALS must be a JSON object, a service account key file";
        let cases = [
            // Secrets that are not key files, as a user may name by mistake or on purpose.
            ("314159265358979".to_string(), not_an_object.to_string()),
            ("\"s3cret-text\"".to_string(), not_an_object.to_string()),
            ("true".to_string(), not_an_object.to_string()),
            (
                "s3cret-text".to_string(),
                "invalid configuration: CREDENTIALS is not valid JSON: syntax error at line 1, \
                 column 1"
                    .to_string(),
            ),
            (
                json!({"type": "s3cret-type"}).to_string(),
                not_a_key.to_string(),
            ),
            (
                {
                    let mut key = key_file();
                    key["client_email"] = json!(314159265358979_u64);
                    key.to_string()
                },
                "invalid configuration: CREDENTIALS is not a valid service account key: \
                 client_email must be a string"
                    .to_string(),
            ),
            (
                {
                    // Line breaks escaped twice, so the PEM is one line.
                    let mut key = key_file();
                    let pem = key["private_key"].as_str().unwrap().replace('\n', "\\n");
                    key["private_key"] = json!(pem);
                    key.to_string()
                },
                "invalid configuration: CREDENTIALS holds a private_key that cannot sign. It \
                 must be the PEM-encoded key of the key file, with its line breaks."
                    .to_string(),
            ),
        ];
        for (key, expected) in cases {
            assert_eq!(error(&key).await, expected, "{key}");
        }
    }

    #[test] // allow(test-attribute)
    fn quoted_identifiers_cannot_end_early() {
        let google = |ident| Dialect::GoogleSql.quote_ident(ident);
        assert_eq!(google("a`b"), r"`a\`b`");
        assert_eq!(google(r"a\"), r"`a\\`");
        assert_eq!(google(r"a\`b"), r"`a\\\`b`");
        assert_eq!(Dialect::PostgreSql.quote_ident(r#"a"\"#), r#""a""\""#);
    }
}
