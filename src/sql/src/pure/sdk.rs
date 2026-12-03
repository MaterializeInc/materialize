// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Purification for sources whose connector is from the `mz-source-connectors` registry.

use std::future::Future;
use std::time::Duration;

use itertools::Itertools;
use mz_ore::future::InTask;
use mz_repr::RelationDesc;
use mz_source_sdk::catalog::{Discovery, ExcludedColumn, TableDesc, UnavailableTable};
use mz_source_sdk::config::Config;
use mz_source_sdk::{ConnectorError, Offset, SourceConnector};
use mz_sql_parser::ast::display::AstDisplay;
use mz_sql_parser::ast::{
    ColumnDef, ColumnOption, ColumnOptionDef, ExternalReferences, Ident, TableConstraint,
    UnresolvedItemName, WithOptionValue,
};
use mz_storage_types::configuration::StorageConfiguration;
use mz_storage_types::connections::sdk::{SdkContext, catch_connector_panic, resolve_options};
use mz_storage_types::sources::sdk::type_mapping::{ProjectionError, TableProjection};
use mz_storage_types::sources::{
    ExternalReferenceResolutionError, SdkSourceConnection, SdkSourceExportStatementDetails,
    SourceExportStatementDetails,
};

use crate::names::Aug;
use crate::plan::statement::ddl::sdk::{connector_error, declared_type, lookup_connector};
use crate::plan::{PlanError, StatementContext};

use super::references::ReferenceMetadata;
use super::{PurifiedExportDetails, PurifiedSourceExport};

/// How long purification waits for one call to a connector.
const CALL_TIMEOUT: Duration = Duration::from_secs(60);

/// A source connector with the resolved options of one source.
pub(super) struct Upstream {
    connector: &'static dyn SourceConnector,
    cx: SdkContext,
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
            cx: SdkContext::new(storage_configuration),
            connection: resolve(&source.connection.options).await?,
            source: resolve(&source.options).await?,
        })
    }

    pub(super) fn connector(&self) -> &'static dyn SourceConnector {
        self.connector
    }

    pub(super) async fn check_connection(&self) -> Result<(), PlanError> {
        self.call(
            "check_connection",
            self.connector.check_connection(&self.cx, &self.connection),
        )
        .await
    }

    /// Lists the source's tables, rejecting a discovery that breaks the connector contract.
    pub(super) async fn discover(&self) -> Result<Discovery, PlanError> {
        let discovery = self
            .call(
                "discover",
                self.connector
                    .discover(&self.cx, &self.connection, &self.source),
            )
            .await?;
        let mode = self.connector.info().capabilities.snapshot;
        mz_source_sdk::validate::discovery(mode, &discovery)
            .map_err(|violation| connector_error(self.connector, violation.into()))?;
        Ok(discovery)
    }

    pub(super) async fn upstream_frontier(&self) -> Result<Offset, PlanError> {
        self.call(
            "upstream_frontier",
            self.connector
                .upstream_frontier(&self.cx, &self.connection, &self.source),
        )
        .await
    }

    async fn call<T>(
        &self,
        method: &str,
        future: impl Future<Output = Result<T, ConnectorError>>,
    ) -> Result<T, PlanError> {
        let result =
            tokio::time::timeout(CALL_TIMEOUT, catch_connector_panic(self.connector, future))
                .await
                .map_err(|_| PlanError::SourceConnector {
                    message: format!(
                        "{}: {method} did not finish within {} seconds",
                        self.connector.info().name,
                        CALL_TIMEOUT.as_secs()
                    ),
                    detail: None,
                    hint: Some("Check that Materialize can reach the upstream.".into()),
                })?;
        result.map_err(|e| connector_error(self.connector, e))
    }
}

/// Explains a reference that names no table: with the connector's reason if it names a table the
/// source cannot ingest, or with a hint if it matches a table when case is ignored, which happens
/// when an upstream name with capitals is written without quotes.
pub(super) fn explain_missing_reference(
    error: PlanError,
    references: &[ReferenceMetadata],
    unavailable: &[UnavailableTable],
    requested: Option<&ExternalReferences>,
) -> PlanError {
    let PlanError::SubsourceResolutionError(ExternalReferenceResolutionError::DoesNotExist {
        ..
    }) = &error
    else {
        return error;
    };
    let Some(ExternalReferences::SubsetTables(exports)) = requested else {
        return error;
    };
    let [export] = exports.as_slice() else {
        return error;
    };
    let requested = &export.reference.0;
    let named = |path: &[String]| {
        path.len() >= requested.len()
            && path[path.len() - requested.len()..]
                .iter()
                .zip_eq(requested)
                .all(|(part, requested)| part == requested.as_str())
    };
    if let Some(table) = unavailable.iter().find(|t| named(&t.reference.0)) {
        return PlanError::SourceConnector {
            message: format!(
                "upstream table {} cannot be ingested: {}",
                table.reference, table.reason
            ),
            detail: None,
            hint: table.hint.clone(),
        };
    }
    let suggestion = references.iter().find_map(|reference| {
        let path = &reference.sdk_table()?.reference.0;
        let suffix = path.get(path.len().checked_sub(requested.len())?..)?;
        suffix
            .iter()
            .zip_eq(requested)
            .all(|(part, requested)| part.eq_ignore_ascii_case(requested.as_str()))
            .then(|| {
                UnresolvedItemName(suffix.iter().map(Ident::new_unchecked).collect())
                    .to_ast_string_simple()
            })
    });
    match suggestion {
        Some(suggestion) => PlanError::SourceConnector {
            message: error.to_string(),
            detail: None,
            hint: Some(format!(
                "Upstream names are case-sensitive. Did you mean REFERENCE {suggestion}?"
            )),
        },
        None => error,
    }
}

/// Purifies the export of one upstream table into a `CREATE TABLE ... FROM SOURCE` statement.
/// `excluded` explains the columns discovery left out of `table`.
pub(super) fn purified_export(
    connector: &dyn SourceConnector,
    external_reference: UnresolvedItemName,
    table: TableDesc,
    excluded: &[ExcludedColumn],
    snapshot_frontier: Offset,
    text_columns: Vec<String>,
    exclude_columns: Vec<String>,
) -> Result<PurifiedSourceExport, PlanError> {
    // `create_sql` must re-parse, so every upstream name has to be a valid identifier.
    // `validate::discovery` checks this for connectors, and this guards the statement itself.
    for name in table
        .reference
        .0
        .iter()
        .chain(table.columns.iter().map(|c| &c.name))
    {
        upstream_ident(name)?;
    }
    // Reports unknown or unsupported columns before the statement is planned.
    projection(&table, excluded, &text_columns, &exclude_columns)?;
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

/// Converts a name the upstream reported into an identifier that `create_sql` can store.
fn upstream_ident(name: &str) -> Result<Ident, PlanError> {
    if name.is_empty() || name.contains('\0') {
        return Err(PlanError::SourceConnector {
            message: format!("upstream name {name:?} cannot be a SQL identifier"),
            detail: None,
            hint: None,
        });
    }
    Ok(Ident::new(name)?)
}

fn projection(
    table: &TableDesc,
    excluded: &[ExcludedColumn],
    text_columns: &[String],
    exclude_columns: &[String],
) -> Result<TableProjection, PlanError> {
    TableProjection::new(table, text_columns, exclude_columns).map_err(|e| {
        let (detail, hint) = match &e {
            ProjectionError::UnknownColumn(name) => {
                let reason = excluded
                    .iter()
                    .find(|column| column.table == table.reference && &column.column == name)
                    .map(|column| format!("Column {name} is not ingested: {}.", column.reason));
                let hint = table
                    .columns
                    .iter()
                    .find(|column| column.name.eq_ignore_ascii_case(name))
                    .map(|column| {
                        format!(
                            "Column names are case-sensitive. Did you mean {}?",
                            Ident::new_unchecked(column.name.as_str()).to_ast_string_simple()
                        )
                    });
                (reason, hint)
            }
            _ => (None, None),
        };
        PlanError::SourceConnector {
            message: format!("table {}: {e}", table.reference),
            detail,
            hint: hint.or_else(|| e.hint()),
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
    // `purified_export` already explained any unknown column.
    let projection = projection(&table, &[], &text_columns, &exclude_columns)?;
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
        let data_type = scx.resolve_type(mz_pgrepr::Type::from(&declared_type(
            &column_type.scalar_type,
        )))?;
        let options = if column_type.nullable {
            vec![]
        } else {
            vec![ColumnOptionDef {
                name: None,
                option: ColumnOption::NotNull,
            }]
        };
        columns.push(ColumnDef {
            name: upstream_ident(name.as_str())?,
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

#[cfg(test)]
mod tests {
    use mz_source_sdk::catalog::{ChangeShape, Details, TableRef};
    use mz_sql_parser::ast::ExternalReferenceExport;

    use super::*;

    fn table(path: &[&str]) -> ReferenceMetadata {
        ReferenceMetadata::Sdk(TableDesc {
            reference: TableRef(path.iter().map(|part| part.to_string()).collect()),
            columns: vec![],
            shape: ChangeShape::Differential { key: None },
            details: Details::default(),
        })
    }

    #[mz_ore::test]
    fn unquoted_references_hint_at_the_quoted_name() {
        let references = [table(&["music", "Singers"])];
        let requested = |name: &str| {
            Some(ExternalReferences::SubsetTables(vec![
                ExternalReferenceExport {
                    reference: UnresolvedItemName::unqualified(Ident::new(name).unwrap()),
                    alias: None,
                },
            ]))
        };
        let not_found = || {
            PlanError::from(ExternalReferenceResolutionError::DoesNotExist {
                name: "singers".into(),
            })
        };
        let explain = |name: &str, unavailable: &[UnavailableTable]| {
            explain_missing_reference(
                not_found(),
                &references,
                unavailable,
                requested(name).as_ref(),
            )
        };
        let error = explain("singers", &[]);
        assert_eq!(
            error.hint().as_deref(),
            Some("Upstream names are case-sensitive. Did you mean REFERENCE \"Singers\"?")
        );
        let error = explain("albums", &[]);
        assert_eq!(error.hint(), None);

        let untracked = UnavailableTable {
            reference: TableRef(vec!["music".into(), "albums".into()]),
            reason: "change stream cs does not track it".into(),
            hint: Some("Track it.".into()),
        };
        let error = explain("albums", std::slice::from_ref(&untracked));
        assert_eq!(
            error.to_string(),
            "upstream table music.albums cannot be ingested: change stream cs does not track it"
        );
        assert_eq!(error.hint().as_deref(), Some("Track it."));
    }

    #[mz_ore::test]
    fn upstream_names_that_sql_cannot_write_are_rejected() {
        assert!(upstream_ident("Singers").is_ok());
        for name in ["", "a\0b", ".", &"x".repeat(256)] {
            assert!(upstream_ident(name).is_err(), "{name:?}");
        }
    }
}
