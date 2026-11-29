// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Materialized-view preparation preserves purified refresh times across replay.
//!
//! Optimizer results have no selected frontiers. The coordinator must establish
//! read holds and finalize frontiers against the committing candidate before
//! those results can become catalog operations.

use std::sync::Arc;

use maplit::btreemap;
use mz_catalog::expr_cache::{GlobalExpressions, LocalExpressions};
use mz_catalog::memory::objects::{CatalogItem, MaterializedView};
use mz_compute_client::controller::ComputeController;
use mz_controller_types::{ClusterId, ReplicaId};
use mz_expr::CollectionPlan;
use mz_ore::collections::CollectionExt;
use mz_repr::explain::{ExprHumanizerExt, TransientItem};
use mz_repr::global_id::TransientIdGen;
use mz_repr::optimize::OverrideFrom;
use mz_repr::refresh_schedule::RefreshSchedule;
use mz_repr::{
    CatalogItemId, ColumnName, GlobalId, RelationDesc, RelationVersion, Timestamp,
    VersionedRelationDesc,
};
use mz_sql::ast::display::AstDisplay;
use mz_sql::ast::{CreateMaterializedViewStatement, Raw, Statement};
use mz_sql::names::{Aug, FullItemName, ResolvedIds};
use mz_sql::optimizer_metrics::OptimizerMetrics;
use mz_sql::plan::{CreateMaterializedViewPlan, HirRelationExpr, Params, Plan, PlanNotice};
use mz_sql::session::metadata::SessionMetadata;
use mz_transform::notice::RawOptimizerNotice;
use timely::progress::Antichain;

use crate::catalog::{Catalog, CatalogState, DropObjectInfo, Op};
use crate::optimize::dataflows::{
    ComputeInstanceSnapshot, DataflowBuilder, dataflow_import_id_bundle,
};
use crate::optimize::{Optimize, OptimizerConfig};
use crate::session::SessionMeta;
use crate::{AdapterError, CollectionIdBundle};

use super::{CommandExecution, CommandExecutionError, CommandWork};

#[derive(Clone, Debug)]
pub struct MaterializedViewStatement {
    statement: Arc<Statement<Raw>>,
    params: Params,
    session: Arc<SessionMeta>,
    create_id: Option<(CatalogItemId, GlobalId)>,
    // The outer option distinguishes unplanned from a continuous-refresh view.
    refresh_schedule: Option<Option<RefreshSchedule>>,
    prepared: Option<(MaterializedViewPreparation, PreparedMaterializedView)>,
    finalized: Option<MaterializedViewFinalizationResponse>,
    notices: Vec<PlanNotice>,
    skipped_name: Option<String>,
}

pub(crate) struct MaterializedViewCompilation {
    pub plan: CreateMaterializedViewPlan,
    pub resolved_ids: ResolvedIds,
    pub notices: Vec<PlanNotice>,
}

impl MaterializedViewStatement {
    /// Captures purified options without pinning query or replacement name bindings.
    pub(crate) fn new(
        statement: &Statement<Raw>,
        purified: &CreateMaterializedViewStatement<Aug>,
        params: Params,
        session: SessionMeta,
    ) -> Result<Self, AdapterError> {
        let Statement::CreateMaterializedView(mut statement) = statement.clone() else {
            return Err(AdapterError::Unsupported(
                "non-materialized-view creation intent",
            ));
        };
        if statement.as_of.is_some() {
            return Err(AdapterError::Unsupported(
                "CREATE MATERIALIZED VIEW ... AS OF statements",
            ));
        }
        let parsed = mz_sql::parse::parse(&purified.to_ast_string_stable())
            .map_err(|_| {
                AdapterError::internal("create materialized view", "purified SQL should roundtrip")
            })?
            .into_element()
            .ast;
        let Statement::CreateMaterializedView(parsed) = parsed else {
            unreachable!("parsed a materialized-view statement");
        };
        // Persisted create_sql normalizes away OR REPLACE and IF NOT EXISTS.
        // Only the purified options replace any part of the original intent.
        statement.with_options = parsed.with_options;
        Ok(Self {
            statement: Arc::new(Statement::CreateMaterializedView(statement)),
            params,
            session: Arc::new(session),
            create_id: None,
            refresh_schedule: None,
            prepared: None,
            finalized: None,
            notices: Vec::new(),
            skipped_name: None,
        })
    }

    pub(crate) fn compile_create(
        &mut self,
        state: &CatalogState,
    ) -> Result<MaterializedViewCompilation, AdapterError> {
        let (plan, resolved_ids, notices) =
            super::plan_command(state, &self.statement, &self.params, &self.session)?;
        let Plan::CreateMaterializedView(plan) = plan else {
            return Err(AdapterError::Unsupported(
                "non-materialized-view creation intent",
            ));
        };
        let dependencies = plan.materialized_view.expr.depends_on();
        state.validate_timeline_context(dependencies.iter().copied())?;
        state.validate_system_column_references(plan.ambiguous_columns, &dependencies)?;
        let log_names = dependencies
            .iter()
            .map(|id| state.get_entry_by_global_id(id).id())
            .flat_map(|id| state.introspection_dependencies(id))
            .map(|id| state.get_entry(&id).name().item.clone())
            .collect::<Vec<_>>();
        if !log_names.is_empty() {
            return Err(AdapterError::InvalidLogDependency {
                object_type: "materialized view".into(),
                log_names,
            });
        }
        let schedule = &plan.materialized_view.refresh_schedule;
        if let Some(expected) = &self.refresh_schedule {
            if expected != schedule {
                return Err(AdapterError::ChangedPlan(
                    "materialized view refresh times changed during replay".into(),
                ));
            }
        } else {
            self.refresh_schedule = Some(schedule.clone());
        }
        Ok(MaterializedViewCompilation {
            plan,
            resolved_ids,
            notices,
        })
    }

    pub(crate) fn allocate_create(&mut self, ids: (CatalogItemId, GlobalId)) {
        assert!(
            self.create_id.replace(ids).is_none(),
            "materialized-view IDs allocated once"
        );
    }

    pub(super) fn compile(
        &mut self,
        state: &CatalogState,
        compute: &ComputeController,
        command_index: usize,
        response: Option<MaterializedViewResponse>,
    ) -> Result<CommandExecution<'_>, CommandExecutionError> {
        let compiled = self.compile_create(state)?;
        let mut work = self.initial_preparation(state, compute, &compiled)?;
        let request = &work.request;
        match response {
            Some(MaterializedViewResponse::Prepared(response)) if response.request == *request => {
                self.prepared = Some((request.clone(), response.result?));
                self.finalized = None;
            }
            Some(MaterializedViewResponse::Finalized(response)) if response.request == *request => {
                self.finalized = Some(MaterializedViewFinalizationResponse {
                    request: response.request,
                    frontiers: response.frontiers?,
                });
            }
            _ => {}
        }
        let mut prepared = self
            .prepared
            .take()
            .filter(|(previous, _)| previous == request);
        let refresh_cache = prepared
            .as_mut()
            .is_some_and(|(_, prepared)| prepared.refresh_notices(state, request));
        if prepared.is_none() || refresh_cache {
            self.finalized = None;
            work.prepared = prepared.map(|(_, prepared)| prepared);
            return Err(CommandExecutionError::Pending {
                index: command_index,
                work: CommandWork::MaterializedView(Box::new(work)),
            });
        }
        self.prepared = prepared;
        let (_, prepared) = self.prepared.as_ref().expect("preparation checked above");
        let Some(finalized) = self.finalized.as_ref().filter(|f| f.request == *request) else {
            return Err(CommandExecutionError::Pending {
                index: command_index,
                work: CommandWork::FinalizeMaterializedView(Box::new(
                    MaterializedViewFinalization {
                        request: request.clone(),
                        plan: compiled.plan,
                        desc: prepared.desc.clone(),
                        imports: dataflow_import_id_bundle(
                            &prepared.global.physical_plan,
                            request.cluster_id,
                        ),
                    },
                )),
            });
        };
        let (id, global_id) = self
            .create_id
            .expect("materialized-view IDs allocated at admission");
        let plan = compiled.plan;
        let mv = plan.materialized_view;
        let mut create_sql = mv.create_sql;
        if let Some(timestamp) = finalized.frontiers.storage_as_of.as_option() {
            let parsed = mz_sql::parse::parse(&create_sql)
                .map_err(|_| {
                    AdapterError::internal(
                        "create materialized view",
                        "normalized SQL should roundtrip",
                    )
                })?
                .into_element()
                .ast;
            let Statement::CreateMaterializedView(mut parsed) = parsed else {
                unreachable!("normalized materialized view SQL");
            };
            parsed.as_of = Some(timestamp.into());
            create_sql = parsed.to_ast_string_stable();
        }
        let mut physical_plan = prepared.global.physical_plan.clone();
        physical_plan.set_as_of(finalized.frontiers.dataflow_as_of.clone());
        physical_plan.set_initial_as_of(finalized.frontiers.storage_as_of.clone());
        physical_plan.until = finalized.frontiers.until.clone();
        let ops = vec![
            Op::DropObjects {
                objects: plan
                    .drop_ids
                    .into_iter()
                    .map(DropObjectInfo::Item)
                    .collect(),
                cascade: false,
            },
            Op::CreateItem {
                id,
                name: plan.name.clone(),
                owner_id: *self.session.current_role_id(),
                item: CatalogItem::MaterializedView(MaterializedView {
                    create_sql,
                    raw_expr: mv.expr.into(),
                    locally_optimized_expr: prepared.local.local_mir.clone().into(),
                    desc: VersionedRelationDesc::new(prepared.desc.clone()),
                    collections: [(RelationVersion::root(), global_id)].into_iter().collect(),
                    resolved_ids: compiled.resolved_ids,
                    dependencies: mv.dependencies,
                    replacement_target: mv.replacement_target,
                    cluster_id: mv.cluster_id,
                    target_replica: mv.target_replica,
                    non_null_assertions: mv.non_null_assertions,
                    custom_logical_compaction_window: mv.compaction_window,
                    refresh_schedule: mv.refresh_schedule,
                    initial_as_of: Some(finalized.frontiers.storage_as_of.clone()),
                    optimized_plan: Some(Arc::new(prepared.global.global_mir.clone())),
                    physical_plan: Some(Arc::new(physical_plan)),
                    dataflow_metainfo: Some(prepared.global.dataflow_metainfos.clone()),
                }),
            },
        ];
        state.validate_resource_limits(&ops, self.session.conn_id())?;
        self.notices = compiled.notices;
        Ok(CommandExecution::create_item(
            ops,
            id,
            plan.name.item,
            plan.if_not_exists,
            &mut self.skipped_name,
        ))
    }

    pub(crate) fn notices(&self) -> &[PlanNotice] {
        &self.notices
    }

    pub(crate) fn skipped_name(&self) -> Option<&str> {
        self.skipped_name.as_deref()
    }

    pub(crate) fn optimizer_notices(&self) -> &[RawOptimizerNotice] {
        if self.skipped_name.is_some() {
            return &[];
        }
        self.prepared
            .as_ref()
            .map_or(&[], |(_, prepared)| &prepared.notices)
    }

    /// Builds work from a compilation of this command against `state`.
    pub(crate) fn initial_preparation(
        &self,
        state: &CatalogState,
        compute: &ComputeController,
        compiled: &MaterializedViewCompilation,
    ) -> Result<MaterializedViewWork, AdapterError> {
        let mv = &compiled.plan.materialized_view;
        let snapshot = ComputeInstanceSnapshot::new_from_parts(
            mv.cluster_id,
            compute
                .collection_ids(mv.cluster_id)
                .map_err(|error| AdapterError::Unstructured(error.into()))?
                .collect(),
        );
        let config = OptimizerConfig::from(state.system_config())
            .override_from(&state.get_cluster(mv.cluster_id).config.features())
            .override_from(&state.cluster_scoped_optimizer_overrides(mv.cluster_id));
        let inputs = DataflowBuilder::new(state, snapshot.clone())
            .sufficient_collections(mv.expr.depends_on());
        Ok(MaterializedViewWork {
            request: MaterializedViewPreparation {
                global_id: self
                    .create_id
                    .expect("materialized-view IDs allocated at admission")
                    .1,
                name: state.resolve_full_name(&compiled.plan.name, None),
                expr: mv.expr.clone(),
                column_names: mv.column_names.clone(),
                non_null_assertions: mv.non_null_assertions.clone(),
                cluster_id: mv.cluster_id,
                target_replica: mv.target_replica,
                replacement_target: mv.replacement_target,
                refresh_schedule: mv.refresh_schedule.clone(),
                config,
                inputs,
            },
            catalog: Arc::new(state.clone()),
            compute: snapshot,
            prepared: None,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct MaterializedViewPreparation {
    pub global_id: GlobalId,
    pub name: FullItemName,
    pub expr: HirRelationExpr,
    pub column_names: Vec<ColumnName>,
    pub non_null_assertions: Vec<usize>,
    pub cluster_id: ClusterId,
    pub target_replica: Option<ReplicaId>,
    pub replacement_target: Option<CatalogItemId>,
    pub refresh_schedule: Option<RefreshSchedule>,
    pub config: OptimizerConfig,
    pub inputs: CollectionIdBundle,
}

#[derive(Clone, Debug)]
pub(crate) struct PreparedMaterializedView {
    pub local: LocalExpressions,
    pub global: GlobalExpressions,
    pub desc: RelationDesc,
    pub notices: Vec<RawOptimizerNotice>,
}

#[derive(Debug)]
pub(crate) struct MaterializedViewPreparationResponse {
    pub request: MaterializedViewPreparation,
    pub result: Result<PreparedMaterializedView, AdapterError>,
}

#[derive(Debug)]
pub(crate) struct MaterializedViewFinalization {
    pub request: MaterializedViewPreparation,
    pub plan: CreateMaterializedViewPlan,
    pub desc: RelationDesc,
    pub imports: CollectionIdBundle,
}

#[derive(Clone, Debug)]
pub(crate) struct MaterializedViewFrontiers {
    pub dataflow_as_of: Antichain<Timestamp>,
    pub storage_as_of: Antichain<Timestamp>,
    pub until: Antichain<Timestamp>,
}

#[derive(Clone, Debug)]
struct MaterializedViewFinalizationResponse {
    request: MaterializedViewPreparation,
    frontiers: MaterializedViewFrontiers,
}

#[derive(Debug)]
pub(crate) struct MaterializedViewFinalizationResult {
    pub request: MaterializedViewPreparation,
    pub frontiers: Result<MaterializedViewFrontiers, AdapterError>,
}

#[derive(Debug)]
pub(crate) enum MaterializedViewResponse {
    Prepared(MaterializedViewPreparationResponse),
    Finalized(MaterializedViewFinalizationResult),
}

impl PreparedMaterializedView {
    fn refresh_notices(
        &mut self,
        state: &CatalogState,
        request: &MaterializedViewPreparation,
    ) -> bool {
        let metadata = &self.global.dataflow_metainfos;
        let Some(first) = metadata.optimizer_notices.first() else {
            return false;
        };
        let transient = btreemap! {
            request.global_id => TransientItem::new(
                Some(request.name.clone().into_parts()),
                Some(request.column_names.iter().map(ToString::to_string).collect()),
            )
        };
        let system = state.for_system_session();
        let humanizer = ExprHumanizerExt::new(transient, &system);
        let raw = mz_transform::dataflow::DataflowMetainfo {
            optimizer_notices: self.notices.clone(),
            index_usage_types: metadata.index_usage_types.clone(),
        };
        let rendered = CatalogState::render_notices_core(
            &humanizer,
            first.created_at,
            &raw,
            metadata
                .optimizer_notices
                .iter()
                .map(|notice| notice.id)
                .collect(),
            Some(request.global_id),
        );
        if &rendered == metadata {
            false
        } else {
            self.global.dataflow_metainfos = rendered;
            true
        }
    }
}

#[derive(Debug)]
pub(crate) struct MaterializedViewWork {
    pub request: MaterializedViewPreparation,
    pub catalog: Arc<CatalogState>,
    pub compute: ComputeInstanceSnapshot,
    pub prepared: Option<PreparedMaterializedView>,
}

impl MaterializedViewWork {
    pub(crate) fn execute(
        self,
        catalog: &Catalog,
        metrics: OptimizerMetrics,
        ids: Arc<TransientIdGen>,
        conn_id: mz_adapter_types::connection::ConnectionId,
    ) -> impl std::future::Future<Output = MaterializedViewPreparationResponse> + Send + use<> {
        let cache = catalog.expr_cache_handle.clone();
        let now = catalog.config().now.clone();
        async move {
            let request = self.request.clone();
            let span = tracing::Span::current();
            let result = mz_ore::task::spawn_blocking(
                || "optimize materialized view command",
                move || {
                    let result = span.in_scope(|| {
                        if let Some(prepared) = self.prepared {
                            return Ok(prepared);
                        }
                        let mut optimizer = crate::optimize::materialized_view::Optimizer::new(
                            Arc::<CatalogState>::clone(&self.catalog),
                            self.compute,
                            self.request.global_id,
                            ids.allocate_id().1,
                            self.request.column_names.clone(),
                            self.request.non_null_assertions,
                            self.request.refresh_schedule,
                            self.request.name.to_string(),
                            self.request.config.clone(),
                            metrics,
                        );
                        let local = optimizer.catch_unwind_optimize(self.request.expr)?;
                        let mir = optimizer.catch_unwind_optimize(local.clone())?;
                        let lir = optimizer.catch_unwind_optimize(mir.clone())?;
                        let desc = lir.desc().clone();
                        let (mut physical_plan, metadata) = lir.unapply();
                        let mut global_mir = mir.df_desc().clone();
                        let imports =
                            dataflow_import_id_bundle(&physical_plan, self.request.cluster_id);
                        if !imports.difference(&self.request.inputs).is_empty() {
                            return Err(AdapterError::Internal(
                                "materialized view imports unvalidated collections".into(),
                            ));
                        }
                        let transient = btreemap! {
                            self.request.global_id => TransientItem::new(
                                Some(self.request.name.into_parts()),
                                Some(self.request.column_names.iter()
                                    .map(ToString::to_string).collect()),
                            )
                        };
                        let system = self.catalog.for_system_session();
                        let humanizer = ExprHumanizerExt::new(transient, &system);
                        let notice_ids = metadata
                            .optimizer_notices
                            .iter()
                            .map(|_| ids.allocate_id().1)
                            .collect();
                        let rendered = CatalogState::render_notices_core(
                            &humanizer,
                            now(),
                            &metadata,
                            notice_ids,
                            Some(self.request.global_id),
                        );
                        // Timestamp selection belongs to the committing candidate,
                        // not to reusable optimizer results or the expression cache.
                        global_mir.as_of = None;
                        global_mir.until = Default::default();
                        physical_plan.as_of = None;
                        physical_plan.until = Default::default();
                        Ok(PreparedMaterializedView {
                            local: LocalExpressions {
                                local_mir: local.expr(),
                                optimizer_features: self.request.config.features.clone(),
                                item_version: RelationVersion::root(),
                            },
                            global: GlobalExpressions {
                                global_mir,
                                physical_plan,
                                dataflow_metainfos: rendered,
                                optimizer_features: self.request.config.features,
                                item_version: RelationVersion::root(),
                            },
                            desc,
                            notices: metadata.optimizer_notices,
                        })
                    });
                    tracing::debug!(
                        target: "mz_adapter::catalog_preparation",
                        %conn_id, kind = "materialized_view", "catalog preparation complete"
                    );
                    fail::fail_point!("catalog_materialized_view_ready");
                    result
                },
            )
            .await;
            if let (Some(cache), Ok(prepared)) = (cache, &result) {
                cache
                    .update(
                        vec![(request.global_id, prepared.local.clone())],
                        vec![(request.global_id, prepared.global.clone())],
                        Default::default(),
                    )
                    .await;
            }
            MaterializedViewPreparationResponse { request, result }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::Session;

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)]
    async fn replay_preserves_creation_intent_and_refresh_times() {
        Catalog::with_debug(|mut catalog| async move {
            catalog
                .state
                .system_config_mut()
                .set(
                    "enable_refresh_every_mvs",
                    mz_sql::session::vars::VarInput::Flat("true"),
                )
                .expect("enable refresh schedules for replay");
            let mut session = Session::dummy();
            session.initialize_role_metadata(mz_sql::session::user::MZ_SYSTEM_ROLE_ID);
            session
                .start_transaction(mz_ore::now::to_datetime(1000), None, None)
                .expect("start invoking transaction");
            for (replace, if_not_exists) in [("OR REPLACE", ""), ("", "IF NOT EXISTS")] {
                let raw = mz_sql_parser::parser::parse_statements(&format!(
                    "CREATE {replace} MATERIALIZED VIEW {if_not_exists} \
                     materialize.public.prepared_mv WITH (REFRESH AT CREATION) AS SELECT 1 AS a"
                ))
                .expect("parse creation intent")
                .remove(0)
                .ast;
                let connection = catalog.for_session(&session);
                let (resolved, mut ids) = mz_sql::names::resolve(&connection, raw.clone())
                    .expect("resolve initial intent");
                let Statement::CreateMaterializedView(mut purified) = resolved else {
                    panic!("expected materialized view");
                };
                mz_sql::pure::purify_create_materialized_view_options(
                    connection,
                    Some(mz_repr::Timestamp::from(1000)),
                    &mut purified,
                    &mut ids,
                );
                let mut command = MaterializedViewStatement::new(
                    &raw,
                    &purified,
                    Params::empty(),
                    session.meta(),
                )
                .expect("capture purified intent");
                let Statement::CreateMaterializedView(original) = &raw else {
                    panic!("expected materialized view");
                };
                let Statement::CreateMaterializedView(retained) = &*command.statement else {
                    panic!("expected retained materialized view");
                };
                assert_eq!(retained.if_exists, original.if_exists);
                assert_eq!(retained.query, original.query);
                assert_eq!(retained.name, original.name);
                for _ in 0..2 {
                    let compiled = command
                        .compile_create(catalog.state())
                        .expect("replay captured intent");
                    assert_eq!(
                        compiled
                            .plan
                            .materialized_view
                            .refresh_schedule
                            .expect("fixed refresh schedule")
                            .ats,
                        vec![mz_repr::Timestamp::from(1000)],
                    );
                }
            }
            catalog.expire().await;
        })
        .await;
    }
}
