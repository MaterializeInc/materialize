// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Purification for sources whose connector is from the `mz-source-connectors` registry.

use mz_ore::future::InTask;
use mz_repr::RelationDesc;
use mz_source_sdk::catalog::{Discovery, TableDesc};
use mz_source_sdk::config::Config;
use mz_source_sdk::{Offset, SourceConnector};
use mz_sql_parser::ast::{
    ColumnDef, ColumnOption, ColumnOptionDef, Ident, TableConstraint, UnresolvedItemName,
    WithOptionValue,
};
use mz_storage_types::configuration::StorageConfiguration;
use mz_storage_types::connections::sdk::{catch_connector_panic, resolve_options};
use mz_storage_types::sources::sdk::type_mapping::TableProjection;
use mz_storage_types::sources::{
    SdkSourceConnection, SdkSourceExportStatementDetails, SourceExportStatementDetails,
};

use crate::names::Aug;
use crate::plan::statement::ddl::sdk::{connector_error, lookup_connector};
use crate::plan::{PlanError, StatementContext};

use super::{PurifiedExportDetails, PurifiedSourceExport};

/// A source connector with the resolved options of one source.
pub(super) struct Upstream {
    connector: &'static dyn SourceConnector,
    connection: Config,
    source: Config,
}

impl Upstream {
    /// Reads the secrets of `source` and its connection.
    pub(super) async fn new(
        source: &SdkSourceConnection,
        storage_configuration: &StorageConfiguration,
    ) -> Result<Self, PlanError> {
        let connector = lookup_connector(&source.connector)?;
        let secrets_reader = &storage_configuration.connection_context.secrets_reader;
        let resolve = |options| async move {
            resolve_options(options, secrets_reader, InTask::No)
                .await
                .map_err(|e| PlanError::SourceConnector {
                    message: format!("reading secrets for {}: {e}", source.connector),
                    detail: None,
                    hint: None,
                })
        };
        Ok(Upstream {
            connector,
            connection: resolve(&source.connection.options).await?,
            source: resolve(&source.options).await?,
        })
    }

    pub(super) fn connector(&self) -> &'static dyn SourceConnector {
        self.connector
    }

    pub(super) async fn check_connection(&self) -> Result<(), PlanError> {
        catch_connector_panic(
            self.connector,
            self.connector.check_connection(&self.connection),
        )
        .await
        .map_err(|e| connector_error(self.connector, e))
    }

    /// Lists the source's tables, rejecting a discovery that breaks the connector contract.
    pub(super) async fn discover(&self) -> Result<Discovery, PlanError> {
        let discovery = catch_connector_panic(
            self.connector,
            self.connector.discover(&self.connection, &self.source),
        )
        .await
        .map_err(|e| connector_error(self.connector, e))?;
        let mode = self.connector.info().capabilities.snapshot;
        mz_source_sdk::validate::discovery(mode, &discovery)
            .map_err(|violation| connector_error(self.connector, violation.into()))?;
        Ok(discovery)
    }

    pub(super) async fn upstream_frontier(&self) -> Result<Offset, PlanError> {
        catch_connector_panic(
            self.connector,
            self.connector
                .upstream_frontier(&self.connection, &self.source),
        )
        .await
        .map_err(|e| connector_error(self.connector, e))
    }
}

/// Purifies the export of one upstream table into a `CREATE TABLE ... FROM SOURCE` statement.
pub(super) fn purified_export(
    connector: &dyn SourceConnector,
    external_reference: UnresolvedItemName,
    table: TableDesc,
    snapshot_frontier: Offset,
    text_columns: Vec<String>,
    exclude_columns: Vec<String>,
) -> Result<PurifiedSourceExport, PlanError> {
    // Reports unknown or unsupported columns before the statement is planned.
    projection(&table, &text_columns, &exclude_columns)?;
    Ok(PurifiedSourceExport {
        external_reference,
        details: PurifiedExportDetails::Sdk {
            connector: connector.info().name.clone(),
            table,
            snapshot_frontier,
            text_columns,
            exclude_columns,
        },
    })
}

fn projection(
    table: &TableDesc,
    text_columns: &[String],
    exclude_columns: &[String],
) -> Result<TableProjection, PlanError> {
    TableProjection::new(table, text_columns, exclude_columns).map_err(|e| {
        PlanError::SourceConnector {
            message: format!("table {}: {e}", table.reference),
            detail: None,
            hint: e.hint(),
        }
    })
}

pub(super) struct SdkExportStatementValues {
    pub(super) columns: Vec<ColumnDef<Aug>>,
    pub(super) constraints: Vec<TableConstraint<Aug>>,
    pub(super) text_columns: Vec<WithOptionValue<Aug>>,
    pub(super) exclude_columns: Vec<WithOptionValue<Aug>>,
    pub(super) details: SourceExportStatementDetails,
}

/// Generates the columns, constraints and options of a `CREATE TABLE ... FROM SOURCE` statement
/// from its purified export.
pub(super) fn generate_source_export_statement_values(
    scx: &StatementContext,
    purified_export: PurifiedSourceExport,
) -> Result<SdkExportStatementValues, PlanError> {
    let PurifiedExportDetails::Sdk {
        connector,
        table,
        snapshot_frontier,
        mut text_columns,
        mut exclude_columns,
    } = purified_export.details
    else {
        bail_internal!("purified export details must be SDK");
    };
    let projection = projection(&table, &text_columns, &exclude_columns)?;
    let (columns, constraints) = table_defs(scx, &projection.relation_desc())?;

    text_columns.sort();
    exclude_columns.sort();
    let to_values = |columns: Vec<String>| -> Result<Vec<WithOptionValue<Aug>>, PlanError> {
        columns
            .into_iter()
            .map(|column| Ok(WithOptionValue::Ident(Ident::new(column)?)))
            .collect()
    };
    Ok(SdkExportStatementValues {
        columns,
        constraints,
        text_columns: to_values(text_columns)?,
        exclude_columns: to_values(exclude_columns)?,
        details: SourceExportStatementDetails::Sdk(SdkSourceExportStatementDetails {
            connector,
            table,
            snapshot_frontier,
        }),
    })
}

/// Like [`StatementContext::relation_desc_into_table_defs`], but keys may have nullable columns.
/// A source connector's keys treat `NULL` as an ordinary value, so they become
/// `UNIQUE NULLS NOT DISTINCT` constraints.
fn table_defs(
    scx: &StatementContext,
    desc: &RelationDesc,
) -> Result<(Vec<ColumnDef<Aug>>, Vec<TableConstraint<Aug>>), PlanError> {
    let mut columns = vec![];
    for (name, column_type) in desc.iter() {
        let data_type = scx.resolve_type(mz_pgrepr::Type::from(&column_type.scalar_type))?;
        let options = if column_type.nullable {
            vec![]
        } else {
            vec![ColumnOptionDef {
                name: None,
                option: ColumnOption::NotNull,
            }]
        };
        columns.push(ColumnDef {
            name: Ident::new(name.as_str())?,
            data_type,
            collation: None,
            options,
        });
    }
    let constraints = desc
        .typ()
        .keys
        .iter()
        .map(|key| TableConstraint::Unique {
            name: None,
            columns: key.iter().map(|i| columns[*i].name.clone()).collect(),
            is_primary: false,
            nulls_not_distinct: key.iter().any(|i| desc.typ().column_types[*i].nullable),
        })
        .collect();
    Ok((columns, constraints))
}
