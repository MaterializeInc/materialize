// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use mz_storage_types::configuration::StorageConfiguration;

use super::{
    AlterSourcePreparation, CreateSinkPreparation, CreateSourcePreparation, CsrAvroPreparation,
    CsrProtobufPreparation, GlueAvroPreparation, PreparedCreateSource, PurifiedSourceExport,
    PurifiedStatement, SourceFormatOptions, TableFromSourcePreparation,
    execute_alter_source_preparation, execute_create_source_preparation,
    execute_table_from_source_preparation, finish_table_from_source, prepare_alter_source,
    prepare_create_sink, prepare_csr_connection_avro, prepare_csr_connection_proto,
    prepare_glue_connection_avro, prepare_table_from_source,
    purify_create_sink_avro_doc_on_options,
};
use crate::ast::{
    AvroSchema, CsrSeedAvro, CsrSeedProtobuf, Format, FormatSpecifier, GlueAvroSeed,
    ProtobufSchema, SourceEnvelope, Statement,
};
use crate::catalog::SessionCatalog;
use crate::names::Aug;
use crate::plan::PlanError;

/// Statement-local external results, reusable only for matching current requests.
#[derive(Clone, Debug)]
pub struct StoragePreparation {
    now: u64,
    clock_as_of: OnceLock<u64>,
    inputs: BTreeMap<usize, PreparedStorageInput>,
}

/// The result of resolving storage preparation against a catalog.
#[derive(Debug)]
pub enum StoragePreparationStatus {
    Ready(Box<PurifiedStatement>),
    Pending(StoragePreparationRequest),
}

/// An external request derived from the current catalog and submitted statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoragePreparationRequest {
    position: usize,
    kind: RequestKind,
}

/// Catalog-derived inputs used by external storage preparation.
///
/// Equal requests reuse cached results, so each variant must include every
/// catalog-derived input its external reads depend on.
#[derive(Clone, Debug, PartialEq, Eq)]
enum RequestKind {
    Alter(Box<AlterSourcePreparation>),
    Source(Box<CreateSourcePreparation>),
    Sink(Box<CreateSinkPreparation>),
    Table(Box<TableFromSourcePreparation>),
    Protobuf(Box<CsrProtobufPreparation>),
    Avro(Box<CsrAvroPreparation>),
    Glue(Box<GlueAvroPreparation>),
}

/// An external result paired with the exact request that produced it.
#[derive(Clone, Debug)]
struct PreparedStorageInput {
    request: StoragePreparationRequest,
    value: Arc<PreparationValue>,
}

/// An external completion whose success or failure must be checked against current inputs.
#[derive(Debug)]
#[must_use = "pass completions to StoragePreparation::finish to validate their inputs"]
pub struct StoragePreparationResponse {
    request: StoragePreparationRequest,
    result: Result<Arc<PreparationValue>, PlanError>,
}

#[derive(Debug)]
enum PreparationValue {
    Alter(Box<PurifiedStatement>),
    Source(Box<PreparedCreateSource>),
    Sink,
    Table(Box<(PurifiedSourceExport, SourceFormatOptions)>),
    Protobuf(CsrSeedProtobuf),
    Avro(CsrSeedAvro),
    Glue(GlueAvroSeed),
}

enum ResolveError {
    Plan(Box<PlanError>),
    Pending(StoragePreparationRequest),
}

impl From<PlanError> for ResolveError {
    fn from(error: PlanError) -> Self {
        Self::Plan(Box::new(error))
    }
}

impl StoragePreparation {
    pub fn new(now: u64) -> Self {
        Self {
            now,
            clock_as_of: OnceLock::new(),
            inputs: BTreeMap::new(),
        }
    }

    /// Recompute catalog decisions, requesting external work when its inputs do not match.
    pub fn resolve(
        &self,
        catalog: &dyn SessionCatalog,
        statement: Statement<Aug>,
    ) -> Result<StoragePreparationStatus, PlanError> {
        let mut cursor = Cursor {
            preparation: self,
            next: 0,
        };
        match cursor.resolve(catalog, statement) {
            Ok(statement) => Ok(StoragePreparationStatus::Ready(Box::new(statement))),
            Err(ResolveError::Pending(request)) => Ok(StoragePreparationStatus::Pending(request)),
            Err(ResolveError::Plan(error)) => Err(*error),
        }
    }

    /// Accept completed work, reporting a failure only if its request is still required.
    pub fn finish(
        &mut self,
        catalog: &dyn SessionCatalog,
        statement: Statement<Aug>,
        response: StoragePreparationResponse,
    ) -> Result<StoragePreparationStatus, PlanError> {
        let status = self.resolve(catalog, statement.clone())?;
        let required = matches!(
            &status,
            StoragePreparationStatus::Pending(request) if *request == response.request
        );
        if !required {
            return Ok(status);
        }
        let value = response.result?;
        self.inputs.insert(
            response.request.position,
            PreparedStorageInput {
                request: response.request,
                value,
            },
        );
        self.resolve(catalog, statement)
    }
}

impl StoragePreparationRequest {
    /// Execute external reads without access to the catalog.
    pub async fn execute(
        &self,
        storage_configuration: &StorageConfiguration,
    ) -> StoragePreparationResponse {
        StoragePreparationResponse {
            request: self.clone(),
            result: self.execute_inner(storage_configuration).await,
        }
    }

    async fn execute_inner(
        &self,
        storage_configuration: &StorageConfiguration,
    ) -> Result<Arc<PreparationValue>, PlanError> {
        let value = match &self.kind {
            RequestKind::Sink(request) => {
                request.execute(storage_configuration).await?;
                PreparationValue::Sink
            }
            RequestKind::Alter(request) => PreparationValue::Alter(Box::new(
                execute_alter_source_preparation((**request).clone(), storage_configuration)
                    .await?,
            )),
            RequestKind::Source(request) => PreparationValue::Source(Box::new(
                execute_create_source_preparation((**request).clone(), storage_configuration)
                    .await?,
            )),
            RequestKind::Table(request) => PreparationValue::Table(Box::new(
                execute_table_from_source_preparation((**request).clone(), storage_configuration)
                    .await?,
            )),
            RequestKind::Protobuf(request) => PreparationValue::Protobuf(
                (**request).clone().execute(storage_configuration).await?,
            ),
            RequestKind::Avro(request) => {
                PreparationValue::Avro((**request).clone().execute(storage_configuration).await?)
            }
            RequestKind::Glue(request) => {
                PreparationValue::Glue((**request).clone().execute(storage_configuration).await?)
            }
        };
        Ok(Arc::new(value))
    }
}

struct Cursor<'a> {
    preparation: &'a StoragePreparation,
    next: usize,
}

impl<'a> Cursor<'a> {
    fn request(&mut self, kind: RequestKind) -> Result<&'a PreparationValue, ResolveError> {
        let request = StoragePreparationRequest {
            position: self.next,
            kind,
        };
        self.next += 1;
        match self.preparation.inputs.get(&request.position) {
            Some(input) if input.request == request => Ok(input.value.as_ref()),
            _ => Err(ResolveError::Pending(request)),
        }
    }

    fn resolve(
        &mut self,
        catalog: &dyn SessionCatalog,
        statement: Statement<Aug>,
    ) -> Result<PurifiedStatement, ResolveError> {
        match statement {
            Statement::AlterSource(statement) => {
                let Some(request) = prepare_alter_source(catalog, &statement)? else {
                    return Ok(PurifiedStatement::PurifiedAlterSource {
                        alter_source_stmt: statement,
                    });
                };
                let PreparationValue::Alter(prepared) =
                    self.request(RequestKind::Alter(Box::new(request)))?
                else {
                    unreachable!("the result kind is determined by its request");
                };
                Ok((**prepared).clone())
            }
            Statement::CreateSink(mut statement) => {
                let request = prepare_create_sink(catalog, &statement)?;
                let PreparationValue::Sink =
                    self.request(RequestKind::Sink(Box::new(request)))?
                else {
                    unreachable!("the result kind is determined by its request");
                };
                purify_create_sink_avro_doc_on_options(
                    catalog,
                    *statement.from.item_id(),
                    &mut statement.format,
                )?;
                Ok(PurifiedStatement::PurifiedCreateSink(statement))
            }
            Statement::CreateSource(statement) => {
                let request = CreateSourcePreparation::new(
                    catalog,
                    self.preparation.now,
                    || *self.preparation.clock_as_of.get_or_init(|| catalog.now()),
                    statement,
                )?;
                let PreparationValue::Source(prepared) =
                    self.request(RequestKind::Source(Box::new(request)))?
                else {
                    unreachable!("the result kind is determined by its request")
                };
                let PreparedCreateSource {
                    create_progress_subsource,
                    mut create_source_stmt,
                    subsources,
                    available_source_references,
                    format_options,
                } = (**prepared).clone();
                self.format(
                    catalog,
                    &mut create_source_stmt.format,
                    &format_options,
                    &create_source_stmt.envelope,
                )?;
                Ok(PurifiedStatement::PurifiedCreateSource {
                    create_progress_subsource,
                    create_source_stmt,
                    subsources,
                    available_source_references,
                })
            }
            Statement::CreateTableFromSource(mut statement) => {
                let request = prepare_table_from_source(catalog, &statement)?;
                let PreparationValue::Table(prepared) =
                    self.request(RequestKind::Table(Box::new(request)))?
                else {
                    unreachable!("the result kind is determined by its request")
                };
                let (export, options) = (**prepared).clone();
                self.format(
                    catalog,
                    &mut statement.format,
                    &options,
                    &statement.envelope,
                )?;
                Ok(finish_table_from_source(catalog, statement, export)?)
            }
            _ => Err(internal_err!(
                "storage preparation requires CREATE SOURCE, CREATE SINK, CREATE TABLE FROM SOURCE, or ALTER SOURCE"
            )
            .into()),
        }
    }

    fn format(
        &mut self,
        catalog: &dyn SessionCatalog,
        format: &mut Option<FormatSpecifier<Aug>>,
        options: &SourceFormatOptions,
        envelope: &Option<SourceEnvelope>,
    ) -> Result<(), ResolveError> {
        if matches!(format, Some(FormatSpecifier::KeyValue { .. }))
            && !matches!(options, SourceFormatOptions::Kafka { .. })
        {
            return Err(sql_err!(
                "Kafka sources are the only source type that can provide KEY/VALUE formats"
            )
            .into());
        }
        match format {
            None => {}
            Some(FormatSpecifier::Bare(format)) => {
                self.single_format(catalog, format, options, envelope)?;
            }
            Some(FormatSpecifier::KeyValue { key, value }) => {
                self.single_format(catalog, key, options, envelope)?;
                self.single_format(catalog, value, options, envelope)?;
            }
        }
        Ok(())
    }

    fn single_format(
        &mut self,
        catalog: &dyn SessionCatalog,
        format: &mut Format<Aug>,
        options: &SourceFormatOptions,
        envelope: &Option<SourceEnvelope>,
    ) -> Result<(), ResolveError> {
        match format {
            Format::Avro(AvroSchema::Csr { csr_connection }) => {
                if let Some(request) =
                    prepare_csr_connection_avro(catalog, options, csr_connection, envelope)?
                {
                    let PreparationValue::Avro(seed) =
                        self.request(RequestKind::Avro(Box::new(request)))?
                    else {
                        unreachable!("the result kind is determined by its request")
                    };
                    csr_connection.seed = Some(seed.clone());
                }
            }
            Format::Avro(AvroSchema::Glue {
                connection,
                with_options,
                seed,
            }) => {
                if let Some(request) =
                    prepare_glue_connection_avro(catalog, options, connection, with_options, seed)?
                {
                    let PreparationValue::Glue(prepared) =
                        self.request(RequestKind::Glue(Box::new(request)))?
                    else {
                        unreachable!("the result kind is determined by its request")
                    };
                    *seed = Some(prepared.clone());
                }
            }
            Format::Protobuf(ProtobufSchema::Csr { csr_connection }) => {
                if let Some(request) =
                    prepare_csr_connection_proto(catalog, options, csr_connection, envelope)?
                {
                    let PreparationValue::Protobuf(seed) =
                        self.request(RequestKind::Protobuf(Box::new(request)))?
                    else {
                        unreachable!("the result kind is determined by its request")
                    };
                    csr_connection.seed = Some(seed.clone());
                }
            }
            Format::Avro(AvroSchema::InlineSchema { .. })
            | Format::Protobuf(ProtobufSchema::InlineSchema { .. })
            | Format::Bytes
            | Format::Regex(_)
            | Format::Json { .. }
            | Format::Text
            | Format::Csv { .. } => {}
        }
        Ok(())
    }
}

pub(super) async fn purify(
    catalog: &dyn SessionCatalog,
    now: u64,
    statement: Statement<Aug>,
    storage_configuration: &StorageConfiguration,
) -> Result<PurifiedStatement, PlanError> {
    let mut preparation = StoragePreparation::new(now);
    let mut status = preparation.resolve(catalog, statement.clone())?;
    loop {
        match status {
            StoragePreparationStatus::Ready(statement) => return Ok(*statement),
            StoragePreparationStatus::Pending(request) => {
                let response = request.execute(storage_configuration).await;
                status = preparation.finish(catalog, statement.clone(), response)?;
            }
        }
    }
}
