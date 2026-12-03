// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The [`SourceConnector`] and [`SourceReader`] over the engine.

use std::sync::LazyLock;

use async_trait::async_trait;
use google_cloud_gax::error::rpc::Code;
use mz_source_sdk::catalog::{ChangeShape, Details, Discovery, TableDesc, TableRef};
use mz_source_sdk::config::{Config, Secret};
use mz_source_sdk::reader::{Change, ChangeWriter, SnapshotTable, SnapshotWriter, TableId};
use mz_source_sdk::spec::OptionType;
use mz_source_sdk::{
    Capabilities, ConnectorError, ConnectorInfo, Offset, OpenRequest, OptionScope, OptionSpec,
    ReaderTable, SnapshotMode, SourceConnector, SourceReader,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::change_stream::{self, ChangeStreamOptions, ChangeStreamReader, Event};
use crate::client::{Auth, ConnectionConfig, Dialect, SpannerClient};
use crate::discover::DiscoveredTable;
use crate::error::Error;
use crate::types::TableSchema;

const PROJECT: &str = "PROJECT";
const INSTANCE: &str = "INSTANCE";
const DATABASE: &str = "DATABASE";
const CREDENTIALS: &str = "CREDENTIALS";
const EMULATOR_HOST: &str = "EMULATOR HOST";
const CHANGE_STREAM: &str = "CHANGE STREAM";

/// Rows per [`SnapshotWriter::rows`] call.
const SNAPSHOT_BATCH: usize = 1024;
/// Events buffered between the change stream reader and the writer.
const EVENT_BUFFER: usize = 64;

/// The version of [`TableDetails`] that [`SourceConnector::discover`] writes.
const DETAILS_VERSION: u32 = 1;

/// The Spanner connector, as registered in `mz-source-connectors`.
pub static CONNECTOR: SpannerConnector = SpannerConnector {
    options: ChangeStreamOptions::DEFAULT,
};

/// See [`CONNECTOR`].
#[derive(Debug)]
pub struct SpannerConnector {
    options: ChangeStreamOptions,
}

impl SpannerConnector {
    /// A connector whose readers use `options` instead of the production
    /// heartbeat and revalidation cadence, for tests.
    pub fn with_options(options: ChangeStreamOptions) -> SpannerConnector {
        SpannerConnector { options }
    }
}

fn connector_info() -> ConnectorInfo {
    let auth_rule = "Set exactly one of `CREDENTIALS` and `EMULATOR HOST`.";
    ConnectorInfo {
        name: "spanner".into(),
        version: env!("CARGO_PKG_VERSION").into(),
        description: "Google Cloud Spanner tables, through a change stream.".into(),
        capabilities: Capabilities {
            snapshot: SnapshotMode::ExactAt,
            read_only_safe: true,
        },
        connection_options: vec![
            OptionSpec::new(
                PROJECT,
                OptionType::Text,
                "The ID of the Google Cloud project that contains the Spanner instance.",
            )
            .required(),
            OptionSpec::new(
                INSTANCE,
                OptionType::Text,
                "The ID of the Spanner instance.",
            )
            .required(),
            OptionSpec::new(
                DATABASE,
                OptionType::Text,
                "The ID of the Spanner database. GoogleSQL and PostgreSQL dialect databases are \
                 both supported.",
            )
            .required(),
            OptionSpec::new(
                CREDENTIALS,
                OptionType::Secret,
                format!(
                    "A secret containing a Google Cloud service account key in JSON format. The \
                     service account needs read access to the database, for example through the \
                     `roles/spanner.databaseReader` role. {auth_rule}"
                ),
            ),
            OptionSpec::new(
                EMULATOR_HOST,
                OptionType::Text,
                format!(
                    "The `host:port` of a Spanner emulator, reached without TLS or \
                     authentication. For testing only. {auth_rule}"
                ),
            )
            .unsafe_only(),
        ],
        source_options: vec![
            OptionSpec::new(
                CHANGE_STREAM,
                OptionType::Text,
                "The change stream to read. Materialize can ingest only the tables and columns it \
                 tracks. It must use `value_capture_type = 'NEW_ROW'` or \
                 `'NEW_ROW_AND_OLD_VALUES'`, must not exclude inserts, updates, deletes or TTL \
                 deletes, and must not set `allow_txn_exclusion`. Its `retention_period` bounds \
                 how long the source can be down or fall behind before it must be recreated.",
            )
            .required(),
        ],
        table_options: vec![],
    }
}

#[async_trait]
impl SourceConnector for SpannerConnector {
    fn info(&self) -> &ConnectorInfo {
        static INFO: LazyLock<ConnectorInfo> = LazyLock::new(connector_info);
        &INFO
    }

    fn validate_config(&self, scope: OptionScope, config: &Config) -> Result<(), ConnectorError> {
        match scope {
            OptionScope::Connection => {
                // Checks presence only, so it does not depend on whether
                // secrets carry their contents while planning.
                let set = |name: &str| config.iter().any(|(n, _)| n == name);
                match (set(CREDENTIALS), set(EMULATOR_HOST)) {
                    (true, true) => Err(auth_error(true)),
                    (false, false) => Err(auth_error(false)),
                    _ => Ok(()),
                }
            }
            OptionScope::Source => {
                let stream: &str = config.get(CHANGE_STREAM)?;
                change_stream::check_identifier(stream).map_err(|e| {
                    ConnectorError::definite(e.to_string()).with_hint(
                        "Change stream names consist of letters, digits and underscores, and \
                         do not start with a digit.",
                    )
                })
            }
            OptionScope::Table => Ok(()),
        }
    }

    async fn check_connection(&self, connection: &Config) -> Result<(), ConnectorError> {
        connect(connection).await.map(|_| ())
    }

    async fn discover(
        &self,
        connection: &Config,
        source: &Config,
    ) -> Result<Discovery, ConnectorError> {
        let client = connect(connection).await?;
        let stream: &str = source.get(CHANGE_STREAM)?;
        let tables = client.discover_tables(stream).await.map_err(ddl_error)?;
        let dialect = client.dialect();
        Ok(Discovery {
            tables: tables.into_iter().map(|t| table_desc(dialect, t)).collect(),
        })
    }

    async fn upstream_frontier(
        &self,
        connection: &Config,
        _source: &Config,
    ) -> Result<Offset, ConnectorError> {
        let client = connect(connection).await?;
        let now = client.current_timestamp().await.map_err(ddl_error)?;
        Ok(Offset(now.0 + 1))
    }

    async fn open(&self, request: OpenRequest) -> Result<Box<dyn SourceReader>, ConnectorError> {
        // Options are typed and present per the specs, but a secret's
        // contents can still be invalid, which an operator can fix.
        let config = connection_config(&request.connection).map_err(retryable)?;
        let stream: &str = request.source.get(CHANGE_STREAM).map_err(retryable)?;
        let client = SpannerClient::connect(&config)
            .await
            .map_err(|e| reader_error(e, &[]))?;

        let mut tables = request.tables;
        // Sorting by id makes the order of changes within an offset, which
        // follows the table index, the same for every reader.
        tables.sort_by_key(|t| t.id);
        let ids: Vec<TableId> = tables.iter().map(|t| t.id).collect();
        let schemas = tables
            .into_iter()
            .map(|t| table_schema(client.dialect(), t))
            .collect::<Result<_, _>>()?;
        let reader = ChangeStreamReader::new(client.clone(), stream, schemas, self.options.clone())
            .map_err(|e| reader_error(e, &ids))?;
        Ok(Box::new(SpannerReader {
            client,
            reader,
            ids,
        }))
    }
}

/// The connector-private [`Details`] of a table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct TableDetails {
    /// The dialect at discovery. A different one at open means the database
    /// was recreated.
    dialect: Dialect,
    /// `""` in GoogleSQL and `"public"` in PostgreSQL for the default schema,
    /// which the table's [`TableRef`] leaves out.
    schema: String,
    table: String,
}

impl TableDetails {
    fn encode(&self) -> Details {
        Details {
            version: DETAILS_VERSION,
            bytes: serde_json::to_vec(self).expect("details serialize"),
        }
    }

    fn decode(details: &Details) -> Result<TableDetails, String> {
        match details.version {
            1 => serde_json::from_slice(&details.bytes).map_err(|e| e.to_string()),
            v => Err(format!("unknown details version {v}")),
        }
    }
}

fn table_desc(dialect: Dialect, table: DiscoveredTable) -> TableDesc {
    let schema = table.schema;
    let (schema_name, table_name) = (schema.schema_name(), schema.table_name());
    let reference = match schema_name {
        "" | "public" => vec![table_name.to_string()],
        _ => vec![schema_name.to_string(), table_name.to_string()],
    };
    let details = TableDetails {
        dialect,
        schema: schema_name.to_string(),
        table: table_name.to_string(),
    };
    TableDesc {
        reference: TableRef(reference),
        details: details.encode(),
        columns: schema.columns,
        shape: ChangeShape::Upsert { key: schema.key },
    }
}

fn table_schema(dialect: Dialect, table: ReaderTable) -> Result<TableSchema, ConnectorError> {
    let details = TableDetails::decode(&table.details).map_err(|e| {
        // A newer connector version wrote these details. Upgrading again
        // recovers, so this must not become a definite error.
        ConnectorError::transient(format!(
            "cannot decode the details of {}: {e}",
            table.reference
        ))
    })?;
    if details.dialect != dialect {
        return Err(ConnectorError::definite(format!(
            "the database's dialect changed from {:?} to {dialect:?}",
            details.dialect
        ))
        .for_table(table.id)
        .with_hint("The database was recreated. Recreate the table in Materialize."));
    }
    let ChangeShape::Upsert { key } = table.shape else {
        return Err(ConnectorError::transient(format!(
            "table {} has shape {:?}, but Spanner tables are always upserts",
            table.reference, table.shape
        )));
    };
    Ok(TableSchema {
        reference: vec![details.schema, details.table],
        columns: table.columns,
        key,
    })
}

fn auth_error(both: bool) -> ConnectorError {
    let message = if both {
        "CREDENTIALS and EMULATOR HOST cannot both be set"
    } else {
        "one of CREDENTIALS and EMULATOR HOST must be set"
    };
    ConnectorError::definite(message).with_hint(
        "Set CREDENTIALS to a secret containing a service account key to connect to Cloud \
         Spanner, or EMULATOR HOST to connect to an emulator.",
    )
}

fn connection_config(config: &Config) -> Result<ConnectionConfig, ConnectorError> {
    let credentials: Option<&Secret> = config.get_opt(CREDENTIALS)?;
    let emulator: Option<&str> = config.get_opt(EMULATOR_HOST)?;
    let auth = match (credentials, emulator) {
        (Some(key), None) => Auth::ServiceAccountJson(key.expose_str()?.to_string()),
        (None, Some(host)) => Auth::Emulator {
            host: host.to_string(),
        },
        (Some(_), Some(_)) => return Err(auth_error(true)),
        (None, None) => return Err(auth_error(false)),
    };
    Ok(ConnectionConfig {
        project: config.get::<&str>(PROJECT)?.to_string(),
        instance: config.get::<&str>(INSTANCE)?.to_string(),
        database: config.get::<&str>(DATABASE)?.to_string(),
        auth,
    })
}

async fn connect(connection: &Config) -> Result<SpannerClient, ConnectorError> {
    let config = connection_config(connection)?;
    SpannerClient::connect(&config).await.map_err(ddl_error)
}

/// Makes an error transient, keeping its message, detail and hint.
fn retryable(err: ConnectorError) -> ConnectorError {
    let mut out = ConnectorError::transient(err.message());
    if let Some(detail) = err.detail() {
        out = out.with_detail(detail);
    }
    if let Some(hint) = err.hint() {
        out = out.with_hint(hint);
    }
    out
}

fn status_hint(err: &google_cloud_spanner::Error) -> Option<&'static str> {
    match err.status()?.code {
        Code::NotFound => {
            Some("Check that PROJECT, INSTANCE and DATABASE name an existing database.")
        }
        Code::PermissionDenied => Some(
            "Grant the service account read access to the database, for example through the \
             roles/spanner.databaseReader role.",
        ),
        Code::Unauthenticated => Some("Check that CREDENTIALS holds a valid service account key."),
        _ => None,
    }
}

/// Converts an error for a DDL statement, where only the message and hint
/// matter.
fn ddl_error(err: Error) -> ConnectorError {
    let mut out = ConnectorError::definite(err.to_string());
    let hint = match &err {
        Error::ChangeStreamNotFound(_) => Some(
            "Check the CHANGE STREAM option. `SELECT change_stream_name FROM \
             information_schema.change_streams` lists the database's change streams."
                .into(),
        ),
        Error::InvalidChangeStream { fixes, .. } => {
            Some(format!("Fix the stream with: {}", fixes.join("; ")))
        }
        Error::Spanner { source, .. } => status_hint(source).map(Into::into),
        _ => None,
    };
    if let Some(hint) = hint {
        out = out.with_hint(hint);
    }
    out.with_cause(err)
}

/// Converts an error of a running reader. `ids` maps the engine's table
/// indices to table ids.
///
/// Only conditions that retrying cannot change are definite. Everything
/// else is transient, including errors that point at a bug in this
/// connector, so that a release can recover without recreating anything.
fn reader_error(err: Error, ids: &[TableId]) -> ConnectorError {
    let message = err.to_string();
    let out =
        match &err {
            Error::StartOutsideRetention { stream, .. } => ConnectorError::definite(message)
                .with_hint(format!(
                    "The source fell further behind than change stream {stream} retains changes. \
                 Recreate the source, and consider raising the stream's retention_period."
                )),
            Error::ChangeStreamNotFound(stream) => ConnectorError::definite(message).with_hint(
                format!("Recreate change stream {stream}, then recreate the source."),
            ),
            Error::InvalidChangeStream { fixes, .. } => ConnectorError::definite(message)
                .with_hint(format!(
                    "Changes may have been missed while the change stream was configured this way. \
                 Recreate the source after fixing the stream with: {}",
                    fixes.join("; ")
                )),
            Error::TableUnavailable { table, hint, .. } => ConnectorError::definite(message)
                .for_table(ids[*table])
                .with_hint(hint.clone()),
            Error::Spanner { source, .. } => {
                let out = ConnectorError::transient(message);
                match status_hint(source) {
                    Some(hint) => out.with_hint(hint),
                    None => out,
                }
            }
            Error::Decode { .. } | Error::Protocol(_) | Error::Config(_) => {
                ConnectorError::transient(message)
            }
        };
    out.with_cause(err)
}

/// Reads one source's tables.
struct SpannerReader {
    client: SpannerClient,
    reader: ChangeStreamReader,
    /// Sorted. Position `i` is table `i` of `reader`.
    ids: Vec<TableId>,
}

/// Why reading a table's snapshot failed.
enum SnapshotFailure {
    Upstream(Error),
    Writer(ConnectorError),
}

impl From<Error> for SnapshotFailure {
    fn from(err: Error) -> Self {
        SnapshotFailure::Upstream(err)
    }
}

impl From<ConnectorError> for SnapshotFailure {
    fn from(err: ConnectorError) -> Self {
        SnapshotFailure::Writer(err)
    }
}

impl SpannerReader {
    fn table(&self, id: TableId) -> Result<&TableSchema, ConnectorError> {
        let idx = self.ids.binary_search(&id).map_err(|_| {
            ConnectorError::transient(format!("table {id:?} is not one of the reader's tables"))
        })?;
        Ok(&self.reader.tables()[idx])
    }

    /// Writes the rows of `table` as of `at`.
    async fn read_table(
        &self,
        id: TableId,
        table: &TableSchema,
        at: Offset,
        out: &mut dyn SnapshotWriter,
    ) -> Result<(), SnapshotFailure> {
        for partition in self
            .client
            .plan_snapshot(std::slice::from_ref(table), at)
            .await?
        {
            let mut rows = self
                .client
                .read_snapshot_partition(&partition, table)
                .await?;
            let mut batch = Vec::with_capacity(SNAPSHOT_BATCH);
            while let Some(row) = rows.next().await {
                batch.push(row?);
                if batch.len() == SNAPSHOT_BATCH {
                    out.rows(id, std::mem::take(&mut batch)).await?;
                }
            }
            if !batch.is_empty() {
                out.rows(id, batch).await?;
            }
        }
        Ok(())
    }

    async fn snapshot_error(&self, err: Error, id: TableId, table: &TableSchema) -> ConnectorError {
        if let Error::Spanner {
            transient: false,
            source,
            ..
        } = &err
        {
            // The error text does not reliably say whether the table changed,
            // and differs between dialects, so ask the catalog.
            match self.client.table_problem(table).await {
                Ok(Some(problem)) => {
                    return ConnectorError::definite(format!(
                        "table {} {problem}",
                        table.qualified_name()
                    ))
                    .for_table(id)
                    .with_hint("Recreate the table in Materialize.")
                    .with_cause(err);
                }
                Ok(None) => {}
                Err(e) => tracing::warn!(
                    table = %table.qualified_name(),
                    "cannot check the catalog after a snapshot failure: {e}"
                ),
            }
            // NOTE: production Spanner is documented to fail reads older than
            // the database's version_retention_period with FAILED_PRECONDITION.
            // The emulator never garbage collects versions, so this path is
            // untested.
            if source
                .status()
                .is_some_and(|s| s.code == Code::FailedPrecondition)
            {
                return ConnectorError::definite(format!(
                    "cannot read the snapshot of table {}: {err}",
                    table.qualified_name()
                ))
                .for_table(id)
                .with_hint(
                    "The snapshot did not finish within the database's \
                     version_retention_period. Raise it, then recreate the table in \
                     Materialize.",
                )
                .with_cause(err);
            }
        }
        reader_error(err, &self.ids)
    }
}

#[async_trait]
impl SourceReader for SpannerReader {
    async fn upstream_frontier(&self) -> Result<Offset, ConnectorError> {
        let now = self
            .client
            .current_timestamp()
            .await
            .map_err(|e| reader_error(e, &self.ids))?;
        Ok(Offset(now.0 + 1))
    }

    async fn snapshot(
        &self,
        tables: &[SnapshotTable],
        out: &mut dyn SnapshotWriter,
    ) -> Result<(), ConnectorError> {
        for request in tables {
            let table = self.table(request.table)?;
            out.start(request.table, request.frontier).await?;
            // The snapshot at frontier F holds every commit before F, which is
            // what a read at F - 1µs sees.
            if let Some(at) = request.frontier.0.checked_sub(1) {
                match self.read_table(request.table, table, Offset(at), out).await {
                    Ok(()) => {}
                    Err(SnapshotFailure::Writer(e)) => return Err(e),
                    Err(SnapshotFailure::Upstream(e)) => {
                        return Err(self.snapshot_error(e, request.table, table).await);
                    }
                }
            }
            out.finish(request.table).await?;
        }
        Ok(())
    }

    async fn stream(&self, from: Offset, out: &mut dyn ChangeWriter) -> Result<(), ConnectorError> {
        let (tx, mut rx) = mpsc::channel(EVENT_BUFFER);
        let read = async {
            self.reader
                .run(from, None, tx)
                .await
                .map_err(|e| reader_error(e, &self.ids))
        };
        let write = async {
            while let Some(event) = rx.recv().await {
                match event {
                    Event::Schema { table, columns } => {
                        out.schema(self.ids[table], columns).await?;
                    }
                    Event::Transaction { offset, changes } => {
                        let changes = changes
                            .into_iter()
                            .map(|(table, kind)| Change {
                                table: self.ids[table],
                                kind,
                            })
                            .collect();
                        out.changes(offset, changes).await?;
                    }
                    Event::Progress(frontier) => out.progress(frontier).await?,
                }
            }
            Ok(())
        };
        futures::future::try_join(read, write).await?;
        // An unbounded `run` returns `Ok` only once `rx` is dropped, which
        // `write` does only on error.
        Err(ConnectorError::transient(
            "the change stream reader stopped unexpectedly",
        ))
    }
}

#[cfg(test)]
mod tests {
    use mz_source_sdk::catalog::Column;
    use mz_source_sdk::config::ConfigValue;
    use mz_source_sdk::types::DataType;

    use super::*;

    fn connection(options: &[(&str, ConfigValue)]) -> Config {
        let mut config = Config::new();
        for (name, value) in [
            (PROJECT, ConfigValue::Text("p".into())),
            (INSTANCE, ConfigValue::Text("i".into())),
            (DATABASE, ConfigValue::Text("d".into())),
        ]
        .into_iter()
        .chain(options.iter().cloned())
        {
            config.insert(name, value);
        }
        config
    }

    #[test] // allow(test-attribute)
    fn info_is_valid() {
        let info = CONNECTOR.info();
        info.validate().unwrap();
        assert_eq!(info.name, "spanner");
        assert_eq!(info.capabilities.snapshot, SnapshotMode::ExactAt);
        let names = |scope| {
            info.options(scope)
                .iter()
                .map(|o| o.name.as_str())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            names(OptionScope::Connection),
            vec![PROJECT, INSTANCE, DATABASE, CREDENTIALS, EMULATOR_HOST]
        );
        assert_eq!(names(OptionScope::Source), vec![CHANGE_STREAM]);
        assert!(
            info.options(OptionScope::Connection)
                .iter()
                .find(|o| o.name == EMULATOR_HOST)
                .unwrap()
                .unsafe_only
        );
    }

    #[test] // allow(test-attribute)
    fn exactly_one_of_credentials_and_emulator_host() {
        let secret = ConfigValue::Secret(Secret::new(b"{}".to_vec()));
        let emulator = ConfigValue::Text("localhost:9010".into());
        let validate = |config: &Config| CONNECTOR.validate_config(OptionScope::Connection, config);

        validate(&connection(&[(CREDENTIALS, secret.clone())])).unwrap();
        validate(&connection(&[(EMULATOR_HOST, emulator.clone())])).unwrap();
        let both = connection(&[(CREDENTIALS, secret), (EMULATOR_HOST, emulator)]);
        assert!(
            validate(&both)
                .unwrap_err()
                .message()
                .contains("cannot both be set")
        );
        assert!(connection_config(&both).is_err());
        let neither = connection(&[]);
        assert!(
            validate(&neither)
                .unwrap_err()
                .message()
                .contains("must be set")
        );
        assert!(connection_config(&neither).is_err());

        let config = connection_config(&connection(&[(
            EMULATOR_HOST,
            ConfigValue::Text("localhost:9010".into()),
        )]))
        .unwrap();
        assert_eq!(config.database, "d");
        assert!(matches!(config.auth, Auth::Emulator { host } if host == "localhost:9010"));
    }

    #[test] // allow(test-attribute)
    fn change_stream_names_are_identifiers() {
        let source = |name: &str| {
            let mut config = Config::new();
            config.insert(CHANGE_STREAM, ConfigValue::Text(name.into()));
            CONNECTOR.validate_config(OptionScope::Source, &config)
        };
        source("mz_stream").unwrap();
        assert!(source("cs; DROP TABLE t").is_err());
        assert!(source("1cs").is_err());
    }

    #[test] // allow(test-attribute)
    fn details_round_trip_and_name_the_table() {
        let column = |name: &str| Column {
            name: name.into(),
            ty: DataType::Int64,
            nullable: false,
        };
        let discovered = |schema: &str| DiscoveredTable {
            schema: TableSchema {
                reference: vec![schema.into(), "Singers".into()],
                columns: vec![column("a"), column("id")],
                key: vec![1],
            },
            excluded_columns: vec![],
        };
        let desc = table_desc(Dialect::GoogleSql, discovered(""));
        assert_eq!(desc.reference, TableRef(vec!["Singers".into()]));
        assert_eq!(desc.shape, ChangeShape::Upsert { key: vec![1] });
        let named = table_desc(Dialect::PostgreSql, discovered("music"));
        assert_eq!(
            named.reference,
            TableRef(vec!["music".into(), "Singers".into()])
        );
        assert_eq!(
            table_desc(Dialect::PostgreSql, discovered("public")).reference,
            TableRef(vec!["Singers".into()])
        );

        let reader_table = |desc: TableDesc| ReaderTable {
            id: TableId(7),
            reference: desc.reference,
            columns: desc.columns,
            shape: desc.shape,
            details: desc.details,
            options: Config::new(),
        };
        let schema = table_schema(Dialect::PostgreSql, reader_table(named.clone())).unwrap();
        assert_eq!(schema, discovered("music").schema);

        let err = table_schema(Dialect::GoogleSql, reader_table(named.clone())).unwrap_err();
        assert_eq!(
            err.scope(),
            mz_source_sdk::ErrorScope::Table(TableId(7)),
            "{err}"
        );
        let mut future = named;
        future.details.version = 2;
        let err = table_schema(Dialect::PostgreSql, reader_table(future)).unwrap_err();
        assert_eq!(err.kind(), mz_source_sdk::ErrorKind::Transient);
    }

    #[test] // allow(test-attribute)
    fn data_plane_errors_are_definite_only_when_retrying_cannot_help() {
        use mz_source_sdk::{ErrorKind, ErrorScope};
        let ids = [TableId(3), TableId(5)];
        let dropped = reader_error(
            Error::TableUnavailable {
                table: 1,
                name: "t".into(),
                detail: "was dropped".into(),
                hint: "Drop the table in Materialize.".into(),
            },
            &ids,
        );
        assert_eq!(dropped.kind(), ErrorKind::Definite);
        assert_eq!(dropped.scope(), ErrorScope::Table(TableId(5)));
        assert!(dropped.hint().is_some());

        let gone = reader_error(Error::ChangeStreamNotFound("cs".into()), &ids);
        assert_eq!(gone.kind(), ErrorKind::Definite);
        assert_eq!(gone.scope(), ErrorScope::Source);

        for bug in [
            Error::Protocol("x".into()),
            Error::Config("x".into()),
            Error::Decode {
                table: "t".into(),
                column: "c".into(),
                detail: "x".into(),
            },
        ] {
            assert_eq!(reader_error(bug, &ids).kind(), ErrorKind::Transient);
        }
    }
}
