// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Purification for Spanner sources.
//!
//! An export is one table. The statement qualifies each `TEXT COLUMNS` and
//! `EXCLUDE COLUMNS` column with the table reference as the user wrote it, so
//! only the column name matters. A column the change stream does not watch
//! never appears in a record, so it is excluded. Only the columns the user
//! named round-trip through the statement, the rest are excluded in the
//! description. `initial_ts` is read after the table description, which was
//! thus read at or before it.

use std::collections::BTreeSet;

use mz_ore::future::InTask;
use mz_spanner_util::config::Client;
use mz_spanner_util::desc::SpannerTableDesc;
use mz_spanner_util::inspect::{ChangeStreamDesc, WatchedColumns};
use mz_sql_parser::ast::{
    ColumnDef, ExternalReferences, Ident, TableConstraint, UnresolvedItemName, WithOptionValue,
};
use mz_storage_types::configuration::StorageConfiguration;
use mz_storage_types::connections::spanner::SpannerConnection;
use mz_storage_types::sources::{MzOffset, SourceExportStatementDetails};

use crate::names::Aug;
use crate::plan::{PlanError, StatementContext};
use crate::pure::error::SpannerSourcePurificationError;
use crate::pure::references::SourceReferenceClient;
use crate::pure::{
    PurifiedExportDetails, PurifiedSourceExport, RetrievedSourceReferences,
    SourceExportStatementValues,
};

/// Connects to the database, checks that `change_stream` can feed a source and
/// lists the tables it watches.
pub(super) async fn source_references(
    connection: &SpannerConnection,
    change_stream: &str,
    storage_configuration: &StorageConfiguration,
) -> Result<(Client, ChangeStreamDesc, RetrievedSourceReferences), PlanError> {
    mz_spanner_util::cdc::validate_stream_name(change_stream).map_err(|_| {
        SpannerSourcePurificationError::InvalidChangeStreamName(change_stream.into())
    })?;
    let client = connection
        .connect(storage_configuration, InTask::No)
        .await
        .map_err(|e| SpannerSourcePurificationError::Connect(e.to_string()))?;
    let dialect = mz_spanner_util::inspect::database_dialect(&client).await?;
    if dialect != mz_spanner_util::inspect::DIALECT_GOOGLE_SQL {
        Err(SpannerSourcePurificationError::UnsupportedDialect(dialect))?
    }
    let Some(desc) = mz_spanner_util::inspect::change_stream(&client, change_stream).await? else {
        return Err(
            SpannerSourcePurificationError::ChangeStreamNotFound(change_stream.into()).into(),
        );
    };
    if let Some(reason) = desc.unusable_reason() {
        Err(SpannerSourcePurificationError::UnusableChangeStream {
            change_stream: change_stream.into(),
            reason,
        })?
    }
    let references = SourceReferenceClient::Spanner {
        client: &client,
        database: &connection.database,
        change_stream: &desc,
    }
    .get_source_references()
    .await?;
    Ok((client, desc, references))
}

/// Describes how to ingest the one table that `requested_references` names.
pub(super) async fn purify_source_export(
    client: &Client,
    change_stream: &ChangeStreamDesc,
    retrieved_references: &RetrievedSourceReferences,
    requested_references: &Option<ExternalReferences>,
    text_columns: &[UnresolvedItemName],
    exclude_columns: &[UnresolvedItemName],
    unresolved_source_name: &UnresolvedItemName,
) -> Result<PurifiedSourceExport, PlanError> {
    if requested_references.is_none() {
        Err(SpannerSourcePurificationError::RequiresExternalReference)?
    }
    let mut requested = retrieved_references
        .requested_source_exports(requested_references.as_ref(), unresolved_source_name)?;
    let (Some(export), true) = (requested.pop(), requested.is_empty()) else {
        bail_internal!("a Spanner table reference must resolve to one table");
    };
    let mut table = export
        .meta
        .spanner_table()
        .ok_or_else(|| internal_err!("expected a Spanner source reference"))?
        .clone();

    let column_names = |columns: &'_ [UnresolvedItemName], option: &str| {
        let mut names = BTreeSet::new();
        for column in columns {
            let name = column.0.last().expect("non-empty").as_str().to_string();
            if !table.columns.iter().any(|c| *c.name == *name) {
                return Err(SpannerSourcePurificationError::UnknownColumn {
                    option: option.into(),
                    column: name,
                    table: table.qualified_name(),
                });
            }
            names.insert(name);
        }
        Ok(names)
    };
    let text = column_names(text_columns, "TEXT COLUMNS")?;
    let mut excluded = column_names(exclude_columns, "EXCLUDE COLUMNS")?;
    if let Some(both) = text.intersection(&excluded).next() {
        Err(SpannerSourcePurificationError::TextAndExcluded(
            both.clone(),
        ))?
    }

    let schema = table.schema_name.to_string();
    let name = table.name.to_string();
    match change_stream.watched(&schema, &name) {
        None => bail_internal!("the reference client only returns watched tables"),
        Some(WatchedColumns::All) => {}
        Some(WatchedColumns::Some(watched)) => {
            for column in table.columns.iter() {
                let unwatched =
                    column.primary_key_ordinal.is_none() && !watched.contains(&*column.name);
                if !unwatched {
                    continue;
                }
                if text.contains(&*column.name) {
                    Err(SpannerSourcePurificationError::UnwatchedColumn {
                        column: column.name.to_string(),
                        change_stream: change_stream.name.to_string(),
                    })?
                }
                excluded.insert(column.name.to_string());
            }
        }
    }

    for column in table.columns.iter() {
        let name = &*column.name;
        if excluded.contains(name) || !column.in_stream() {
            continue;
        }
        if text.contains(name) {
            if !column.supports_text() {
                Err(SpannerSourcePurificationError::UnsupportedTextColumn {
                    column: name.into(),
                    spanner_type: column.raw_type.to_string(),
                })?
            }
        } else if let Some(unsupported) = column.unsupported_reason() {
            Err(SpannerSourcePurificationError::UnsupportedColumn {
                table: table.qualified_name(),
                column: name.into(),
                spanner_type: unsupported.spanner_type,
                reason: unsupported.reason,
            })?
        }
    }

    table.apply_text_columns(&text.iter().map(String::as_str).collect());
    table.apply_excl_columns(&excluded.iter().map(String::as_str).collect());
    if table.columns.iter().all(|c| c.is_excluded()) {
        Err(SpannerSourcePurificationError::AllColumnsExcluded(
            table.qualified_name(),
        ))?
    }

    // TODO: A schema change between the read of the table description and this
    // one goes unnoticed. Read both in one read-only transaction.
    let initial_ts = mz_spanner_util::inspect::strong_read_timestamp(client).await?;

    let to_idents =
        |names: &BTreeSet<String>| names.iter().map(Ident::new).collect::<Result<Vec<_>, _>>();
    Ok(PurifiedSourceExport {
        external_reference: export.external_reference,
        details: PurifiedExportDetails::Spanner {
            table,
            text_columns: (!text_columns.is_empty())
                .then(|| to_idents(&text))
                .transpose()?,
            exclude_columns: (!exclude_columns.is_empty())
                .then(|| {
                    let named: BTreeSet<_> = exclude_columns
                        .iter()
                        .map(|c| c.0.last().expect("non-empty").as_str().to_string())
                        .collect();
                    to_idents(&named)
                })
                .transpose()?,
            initial_ts: MzOffset::from(initial_ts),
        },
    })
}

pub(super) fn generate_source_export_statement_values(
    scx: &StatementContext,
    purified_export: PurifiedSourceExport,
) -> Result<SourceExportStatementValues, PlanError> {
    let PurifiedExportDetails::Spanner {
        table,
        text_columns,
        exclude_columns,
        initial_ts,
    } = purified_export.details
    else {
        bail_internal!("purified export details must be Spanner");
    };

    let mut columns = vec![];
    for column in table.columns.iter() {
        let Some(column_type) = &column.column_type else {
            continue;
        };
        let data_type = scx.resolve_type(mz_pgrepr::Type::from(&column_type.scalar_type))?;
        let mut options = vec![];
        if !column_type.nullable {
            options.push(mz_sql_parser::ast::ColumnOptionDef {
                name: None,
                option: mz_sql_parser::ast::ColumnOption::NotNull,
            });
        }
        columns.push(ColumnDef {
            name: Ident::new(&*column.name)?,
            data_type,
            collation: None,
            options,
        });
    }

    let mut constraints = vec![];
    // A table with an empty primary key holds at most one row, which a key
    // constraint cannot express.
    if let Some(key) = table.primary_key().filter(|key| !key.is_empty()) {
        constraints.push(TableConstraint::Unique {
            name: None,
            columns: key
                .iter()
                .map(|c| Ident::new(&*c.name))
                .collect::<Result<_, _>>()?,
            is_primary: true,
            nulls_not_distinct: false,
        });
    }

    let idents = |columns: Vec<Ident>| {
        columns
            .into_iter()
            .map(WithOptionValue::Ident::<Aug>)
            .collect()
    };
    Ok(SourceExportStatementValues {
        columns,
        constraints,
        text_columns: text_columns.map(idents),
        exclude_columns: exclude_columns.map(idents),
        details: SourceExportStatementDetails::Spanner { table, initial_ts },
        external_reference: purified_export.external_reference,
    })
}

pub(super) async fn watched_tables(
    client: &Client,
    change_stream: &ChangeStreamDesc,
) -> Result<Vec<SpannerTableDesc>, PlanError> {
    let tables = mz_spanner_util::inspect::tables(client).await?;
    let mut watched = vec![];
    for raw in &tables {
        if change_stream.watched(&raw.schema_name, &raw.name).is_none() {
            continue;
        }
        if *raw.schema_name == *mz_spanner_util::desc::DEFAULT_SCHEMA_REFERENCE {
            Err(SpannerSourcePurificationError::ReservedSchemaName(
                raw.schema_name.to_string(),
            ))?
        }
        watched.push(SpannerTableDesc::new(raw));
    }
    Ok(watched)
}
