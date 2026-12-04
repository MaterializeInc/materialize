// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Sources whose connector is built on `mz-source-sdk`.

use std::sync::LazyLock;

use mz_ore::future::InTask;
use mz_repr::{CatalogItemId, GlobalId, RelationDesc, SqlScalarType};
use mz_source_sdk::Offset;
use mz_source_sdk::catalog::{ChangeShape, TableDesc};
use serde::{Deserialize, Serialize};
use timely::progress::Antichain;

use crate::AlterCompatible;
use crate::configuration::StorageConfiguration;
use crate::connections::inline::{
    ConnectionAccess, ConnectionResolver, InlinedConnection, IntoInlineConnection,
    ReferencedConnection,
};
use crate::connections::sdk::{
    SdkContext, SdkOptions, call_connector, lookup_connector, resolve_options,
};
use crate::controller::AlterError;
use crate::sources::envelope::{KeyEnvelope, NoneEnvelope, UpsertEnvelope, UpsertStyle};
use crate::sources::{MzOffset, SourceConnection, SourceEnvelope, SourceExportDataConfig};

pub mod type_mapping;

use self::type_mapping::TableProjection;

/// The progress relation of every SDK source: the raw upstream [`Offset`]s the source has
/// committed through.
pub static SDK_PROGRESS_DESC: LazyLock<RelationDesc> = LazyLock::new(|| {
    RelationDesc::builder()
        .with_column("offset", SqlScalarType::UInt64.nullable(true))
        .finish()
});

/// A source read by a connector from the [`mz_source_sdk::registry`].
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SdkSourceConnection<C: ConnectionAccess = InlinedConnection> {
    /// The connector's registry name, equal to the connection's.
    pub connector: String,
    /// The ID of the source's connection.
    pub connection_id: CatalogItemId,
    pub connection: C::Sdk,
    /// The source-scope options, already validated against the connector's specs with defaults
    /// applied.
    pub options: SdkOptions,
}

impl<R: ConnectionResolver> IntoInlineConnection<SdkSourceConnection, R>
    for SdkSourceConnection<ReferencedConnection>
{
    fn into_inline_connection(self, r: R) -> SdkSourceConnection {
        let SdkSourceConnection {
            connector,
            connection_id,
            connection,
            options,
        } = self;
        SdkSourceConnection {
            connector,
            connection_id,
            connection: r.resolve_connection(connection).unwrap_sdk(),
            options,
        }
    }
}

impl<C: ConnectionAccess> SourceConnection for SdkSourceConnection<C> {
    fn name(&self) -> &'static str {
        match mz_source_sdk::registry::connector(&self.connector) {
            Some(connector) => connector.info().name.as_str(),
            None => "sdk",
        }
    }

    fn external_reference(&self) -> Option<&str> {
        None
    }

    fn default_key_desc(&self) -> RelationDesc {
        RelationDesc::empty()
    }

    fn default_value_desc(&self) -> RelationDesc {
        // SDK sources output data only to their tables.
        RelationDesc::empty()
    }

    fn timestamp_desc(&self) -> RelationDesc {
        SDK_PROGRESS_DESC.clone()
    }

    fn connection_id(&self) -> Option<CatalogItemId> {
        Some(self.connection_id)
    }

    fn supports_read_only(&self) -> bool {
        mz_source_sdk::registry::connector(&self.connector)
            .is_some_and(|connector| connector.info().capabilities.read_only_safe)
    }

    fn prefers_single_replica(&self) -> bool {
        mz_source_sdk::registry::connector(&self.connector)
            .is_none_or(|connector| connector.info().capabilities.prefers_single_replica)
    }
}

impl<C: ConnectionAccess> AlterCompatible for SdkSourceConnection<C> {
    fn alter_compatible(&self, id: GlobalId, other: &Self) -> Result<(), AlterError> {
        if self == other {
            return Ok(());
        }
        let SdkSourceConnection {
            connector,
            connection_id,
            connection,
            // The planner enforces which options may change.
            options: _,
        } = self;
        let compatibility_checks = [
            (connector == &other.connector, "connector"),
            (connection_id == &other.connection_id, "connection_id"),
            (
                connection.alter_compatible(id, &other.connection).is_ok(),
                "connection",
            ),
        ];
        for (compatible, field) in compatibility_checks {
            if !compatible {
                tracing::warn!(
                    "SdkSourceConnection incompatible at {field}:\nself:\n{:#?}\n\nother\n{:#?}",
                    self,
                    other
                );
                return Err(AlterError { id });
            }
        }
        Ok(())
    }
}

impl SdkSourceConnection<InlinedConnection> {
    /// Asks the connector for its upstream frontier, for real-time recency.
    pub async fn fetch_write_frontier(
        self,
        storage_configuration: &StorageConfiguration,
    ) -> Result<Antichain<MzOffset>, anyhow::Error> {
        let connector = lookup_connector(&self.connector)?;
        let secrets_reader = &storage_configuration.connection_context.secrets_reader;
        let connection =
            resolve_options(&self.connection.options, secrets_reader, InTask::Yes).await?;
        let source = resolve_options(&self.options, secrets_reader, InTask::Yes).await?;
        let cx = SdkContext::new(storage_configuration);
        let frontier = call_connector(
            connector,
            "upstream_frontier",
            connector.upstream_frontier(&cx, &connection, &source),
        )
        .await?;
        Ok(Antichain::from_elem(MzOffset::from(frontier.0)))
    }
}

/// What the source runtime needs to ingest one table of an SDK source.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SdkSourceExportDetails {
    /// The upstream table as discovered when the table was created. Never changes afterwards.
    pub table: TableDesc,
    /// The frontier the table's snapshot is taken at, pinned when the table was created so that
    /// every restart and replica snapshots the same data.
    pub snapshot_frontier: Offset,
    /// Columns ingested as `text`.
    pub text_columns: Vec<String>,
    /// Columns not ingested.
    pub exclude_columns: Vec<String>,
    /// The table-scope options, already validated against the connector's specs with defaults
    /// applied.
    pub options: SdkOptions,
}

impl AlterCompatible for SdkSourceExportDetails {}

impl SdkSourceExportDetails {
    /// The projection of the upstream table onto the Materialize table.
    pub fn projection(&self) -> Result<TableProjection, type_mapping::ProjectionError> {
        TableProjection::new(&self.table, &self.text_columns, &self.exclude_columns)
    }

    /// How the table's data is enveloped: `Upsert` tables through the upsert operator keyed by
    /// the projection's key, `Differential` tables passed through.
    ///
    /// The source runtime emits messages in the shape this envelope expects, so planning must use
    /// this function rather than build the envelope itself.
    pub fn data_config(&self, projection: &TableProjection) -> SourceExportDataConfig {
        let envelope = match &self.table.shape {
            ChangeShape::Upsert { .. } => SourceEnvelope::Upsert(UpsertEnvelope {
                source_arity: projection.columns.len(),
                style: UpsertStyle::FullRow,
                key_indices: projection
                    .key
                    .clone()
                    .expect("upsert tables always have a projected key"),
            }),
            ChangeShape::Differential { .. } => SourceEnvelope::None(NoneEnvelope {
                key_envelope: KeyEnvelope::None,
                key_arity: 0,
            }),
        };
        SourceExportDataConfig {
            encoding: None,
            envelope,
        }
    }
}

/// The `DETAILS` of a `CREATE TABLE ... FROM SOURCE` statement on an SDK source, from which
/// planning builds [`SdkSourceExportDetails`].
///
/// Persisted in the catalog through
/// [`SourceExportStatementDetails`](crate::sources::SourceExportStatementDetails) as JSON in
/// versioned bytes (see [`Self::encode`]), so its shape can only change with a new version.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SdkSourceExportStatementDetails {
    pub connector: String,
    pub table: TableDesc,
    pub snapshot_frontier: Offset,
}

impl SdkSourceExportStatementDetails {
    /// The version [`Self::encode`] writes.
    pub const VERSION: u32 = 1;

    /// Encodes as `(version, bytes)`.
    pub fn encode(&self) -> (u32, Vec<u8>) {
        let bytes = serde_json::to_vec(self).expect("statement details serialize to JSON");
        (Self::VERSION, bytes)
    }

    /// Decodes bytes written by [`Self::encode`] at any version.
    pub fn decode(version: u32, bytes: &[u8]) -> Result<Self, String> {
        match version {
            1 => serde_json::from_slice(bytes).map_err(|e| e.to_string()),
            v => Err(format!("unknown SDK statement details version {v}")),
        }
    }
}
