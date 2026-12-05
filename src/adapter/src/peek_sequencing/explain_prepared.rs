// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! `EXPLAIN EXECUTE` and `EXPLAIN PREPARE`.
//!
//! `EXPLAIN ... FOR EXECUTE` runs the path that executing the prepared statement takes through
//! [`PeekClient::try_peek_inner`], with the optimizer in explain mode: the same plan cache key and
//! lookup, the same planning with or without the parameter values, and the same use of a cached
//! entry. It reads the plan cache but never fills it, because its optimizer runs with the
//! EXPLAIN's settings, and a plan made with them must not serve executions. A footer line says
//! what the execution does with the cache.
//!
//! `EXPLAIN ... FOR PREPARE` runs what the first execution of a statement with parameters runs
//! before it needs their values: planning and the local stage of the optimizer, with the
//! parameters kept in the plan. Indexes are chosen by the later stages, so the plan has no access
//! method, and a footer line says that index lookups are decided at execution.

use std::sync::Arc;

use mz_ore::collections::CollectionExt;
use mz_repr::explain::{ExplainConfig, ExplainFormat};
use mz_repr::optimize::{OptimizerFeatureOverrides, OverrideFrom};
use mz_repr::{Datum, IntoRowIterator, RelationDesc, Row, SqlRelationType};
use mz_sql::ast::Raw;
use mz_sql::names::ResolvedIds;
use mz_sql::plan::{
    self, ExplainPlanPlan, Explainee, ExplaineeStatement, ExplaineeStatementKind, Params, Plan,
};
use mz_sql::rbac;
use mz_sql::session::metadata::SessionMetadata;
use mz_sql_parser::ast::{ExplainPlanStatement, ExplainStage, Statement};
use mz_transform::dataflow::DataflowMetainfo;

use crate::catalog::Catalog;
use crate::coord::peek::FastPathPlan;
use crate::coord::{self, Coordinator, ExplainContext, ExplainPlanContext, TargetCluster};
use crate::explain::optimizer_trace::OptimizerTrace;
use crate::optimize::dataflows::ComputeInstanceSnapshot;
use crate::optimize::{self, OptimizerConfig};
use crate::plan_cache::{
    PlanCache, PlanCacheBypass, PlanCacheEntry, PlanCacheKey, PlanCacheUpdate,
};
use crate::session::Session;
use crate::{AdapterError, ExecuteResponse, PeekClient};

use super::{Execution, explain_plan_inner};

/// An `EXPLAIN ... FOR EXECUTE` whose prepared statement has been looked up.
pub(super) struct ExplainExecute {
    stage: ExplainStage,
    format: ExplainFormat,
    config: ExplainConfig,
    broken: bool,
    /// The description of the prepared statement's result.
    desc: RelationDesc,
}

impl ExplainExecute {
    /// Returns the key under which executing `stmt` with `params` reads the plan cache, or why it
    /// does not. Unlike [`PeekClient::plan_cache_key`], this does not count the lookup in the
    /// plan cache metric, because the EXPLAIN is not an execution.
    pub(super) fn plan_cache_key(
        &self,
        catalog: &Catalog,
        session: &Session,
        stmt: &Arc<Statement<Raw>>,
        params: &Params,
    ) -> Result<PlanCacheKey, PlanCacheBypass> {
        let key = PlanCache::key_for_execution(catalog, session, stmt, params)?;
        if self.config.no_fast_path || self.config.features != OptimizerFeatureOverrides::default()
        {
            return Err(PlanCacheBypass::ExplainOptions);
        }
        Ok(key)
    }

    /// Wraps `plan`, the plan of the prepared statement for this execution, into the plan of the
    /// EXPLAIN. Privileges, the target cluster and its restrictions are then those of an EXPLAIN
    /// of the statement.
    pub(super) fn explain_plan(&self, plan: &Plan) -> Result<Plan, AdapterError> {
        let Plan::Select(select_plan) = plan else {
            return Err(AdapterError::Internal(
                "EXPLAIN EXECUTE of a statement that is not a SELECT".into(),
            ));
        };
        Ok(Plan::ExplainPlan(ExplainPlanPlan {
            stage: self.stage,
            format: self.format,
            config: self.config.clone(),
            explainee: Explainee::Statement(ExplaineeStatement::Select {
                broken: self.broken,
                plan: select_plan.clone(),
                desc: self.desc.clone(),
            }),
        }))
    }

    /// Fails if the execution uses a cache entry that lacks the requested stage. An entry keeps
    /// the raw plan, and the local plan or the final plan.
    pub(super) fn check_stage_on_hit(&self, final_plan_cached: bool) -> Result<(), AdapterError> {
        let available = match self.stage {
            ExplainStage::DecorrelatedPlan => false,
            ExplainStage::LocalPlan | ExplainStage::PlanInsights => !final_plan_cached,
            ExplainStage::RawPlan
            | ExplainStage::GlobalPlan
            | ExplainStage::PhysicalPlan
            | ExplainStage::Trace => true,
        };
        if available {
            Ok(())
        } else {
            Err(AdapterError::Unstructured(anyhow::anyhow!(
                "cannot EXPLAIN {} FOR EXECUTE of this statement: its execution takes the plan \
                 from the plan cache, which does not keep that stage",
                self.stage
            )))
        }
    }

    /// The footer of the EXPLAIN, see [`add_footer_lines`].
    pub(super) fn footer(&self, rows: Vec<Row>, line: String) -> Vec<Row> {
        add_footer_lines(rows, self.format, self.stage, &[line])
    }
}

/// Facts about an optimization in [`PeekClient::try_peek_inner`] that the plan cache line of an
/// `EXPLAIN EXECUTE` needs, see [`plan_cache_line_for_execute`].
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct OptimizationFacts {
    /// Whether the plan without the parameter values could not be used, so that the statement
    /// was optimized with the values written in.
    pub declined: bool,
    /// Whether the optimization made a local plan with parameters.
    pub made_local_plan: bool,
    /// Whether the final plan is a fast path.
    pub fast_path: bool,
}

/// Says what the execution that an `EXPLAIN EXECUTE` explains does with the plan cache.
/// `bypass` is why it has no key, `declined_entry` whether the cache has declined the statement,
/// `entry` the cache entry it found otherwise, `hit` whether it uses that entry, and `update`
/// and `final_plan_uncacheable` what the execution decides once its statement is optimized.
pub(super) fn plan_cache_line_for_execute(
    bypass: Option<PlanCacheBypass>,
    declined_entry: bool,
    entry: Option<&PlanCacheEntry>,
    hit: bool,
    update: PlanCacheUpdate,
    final_plan_uncacheable: Option<&str>,
) -> String {
    let what = match (bypass, update, entry) {
        (Some(bypass), _, _) => format!("not used, because {bypass}"),
        _ if declined_entry => {
            "declined, so the execution plans the statement with the values written in".into()
        }
        (None, PlanCacheUpdate::Decline, _) => {
            "miss, and the execution declines the statement and plans it with the values \
             written in"
                .into()
        }
        (None, PlanCacheUpdate::StoreLocalPlan, _) => {
            "miss, so the execution caches the plan with parameters".into()
        }
        (None, PlanCacheUpdate::StoreFinalPlan, _) => {
            "miss, so the execution caches the plan".into()
        }
        (None, PlanCacheUpdate::Keep, Some(PlanCacheEntry::FastPath { .. })) if hit => {
            "hit, so the execution uses the cached plan".into()
        }
        (None, PlanCacheUpdate::Keep, Some(PlanCacheEntry::Local { .. })) if hit => {
            "hit, so the execution puts the values into the cached plan with parameters".into()
        }
        (None, PlanCacheUpdate::Keep, Some(_)) => {
            "not used, because the cached plan is for another cluster".into()
        }
        (None, PlanCacheUpdate::Keep, None) => format!(
            "not used, because {}",
            final_plan_uncacheable.unwrap_or("the statement is not cacheable")
        ),
    };
    format!("Plan cache: {what}")
}

/// Adds `lines` to the footer of a plan that an EXPLAIN renders as text, after the line that
/// names the target cluster. Other formats and stages are returned as they are.
fn add_footer_lines(
    rows: Vec<Row>,
    format: ExplainFormat,
    stage: ExplainStage,
    lines: &[String],
) -> Vec<Row> {
    if format != ExplainFormat::Text
        || matches!(stage, ExplainStage::Trace | ExplainStage::PlanInsights)
        || rows.len() != 1
    {
        return rows;
    }
    let row = rows.into_element();
    let text = row.unpack_first().unwrap_str();
    let insert_at = match text.find("Target cluster: ") {
        Some(start) => text[start..]
            .find('\n')
            .map_or(text.len(), |end| start + end + 1),
        None => text.len(),
    };
    let mut new_text = text[..insert_at].to_string();
    if !new_text.is_empty() && !new_text.ends_with('\n') {
        new_text.push('\n');
    }
    for line in lines {
        new_text.push_str(line);
        new_text.push('\n');
    }
    new_text.push_str(&text[insert_at..]);
    vec![Row::pack_slice(&[Datum::from(new_text.as_str())])]
}

impl PeekClient {
    /// Looks up the prepared statement that the `EXPLAIN ... FOR EXECUTE` statement `stmt` names.
    /// Returns it with the parameter values of the `EXECUTE`, which is what executing the
    /// `EXECUTE` runs, see `SessionClient::unroll_sql_execute`.
    pub(super) fn unroll_explain_execute(
        session: &mut Session,
        catalog: &Catalog,
        stmt: &Statement<Raw>,
    ) -> Result<(Arc<Statement<Raw>>, Params, ExplainExecute), AdapterError> {
        let plan = {
            let conn_catalog = catalog.for_session(session);
            let (stmt, resolved_ids) = mz_sql::names::resolve(&conn_catalog, stmt.clone())?;
            let pcx = session.pcx();
            let (plan, _) = mz_sql::plan::plan(
                Some(pcx),
                &conn_catalog,
                stmt,
                &Params::empty(),
                &resolved_ids,
            )?;
            plan
        };
        let Plan::ExplainPlan(ExplainPlanPlan {
            stage,
            format,
            config,
            explainee:
                Explainee::Statement(ExplaineeStatement::Execute {
                    broken,
                    name,
                    params,
                }),
        }) = plan
        else {
            return Err(AdapterError::Internal(
                "EXPLAIN EXECUTE was planned as another statement".into(),
            ));
        };
        Coordinator::verify_prepared_statement(catalog, session, &name)?;
        let ps = session
            .get_prepared_statement_unverified(&name)
            .expect("verified above");
        let (Some(inner @ Statement::Select(_)), Some(desc)) =
            (ps.stmt(), ps.desc().relation_desc.as_ref())
        else {
            return Err(AdapterError::Unsupported(
                "EXPLAIN EXECUTE of prepared statements other than SELECT",
            ));
        };
        let explain = ExplainExecute {
            stage,
            format,
            config,
            broken,
            desc: desc.clone(),
        };
        Ok((Arc::new(inner.clone()), params, explain))
    }

    /// Runs an `EXPLAIN ... FOR PREPARE`, whose statement is `stmt` and whose plan is `plan`.
    pub(super) async fn explain_prepare(
        &mut self,
        session: &Session,
        catalog: &Arc<Catalog>,
        stmt: &Statement<Raw>,
        plan: &Plan,
        resolved_ids: &ResolvedIds,
        sql_impl_ids: &ResolvedIds,
    ) -> Result<ExecuteResponse, AdapterError> {
        let (
            Statement::ExplainPlan(ExplainPlanStatement {
                explainee: mz_sql_parser::ast::Explainee::Prepare(prepare, _),
                ..
            }),
            Plan::ExplainPlan(ExplainPlanPlan {
                stage,
                format,
                config,
                explainee:
                    Explainee::Statement(ExplaineeStatement::Prepare {
                        broken,
                        plan: select_plan,
                        finishing,
                        desc,
                        param_types,
                    }),
            }),
        ) = (stmt, plan)
        else {
            return Err(AdapterError::Internal(
                "EXPLAIN PREPARE was planned as another statement".into(),
            ));
        };
        if !ExplaineeStatementKind::Prepare.supports(stage) {
            return Err(AdapterError::Unstructured(anyhow::anyhow!(
                "cannot EXPLAIN {stage} FOR PREPARE: the plans after the local optimization \
                 depend on the parameter values, which EXPLAIN EXECUTE takes"
            )));
        }

        // The checks of an EXPLAIN in `try_peek_inner`, for the cluster that executing the
        // statement would use.
        let conn_catalog = catalog.for_session(session);
        let target_cluster = match session.transaction().cluster() {
            Some(cluster_id) => TargetCluster::Transaction(cluster_id),
            None => {
                coord::catalog_serving::auto_run_on_catalog_server(&conn_catalog, session, plan)
            }
        };
        let cluster = catalog.resolve_target_cluster(target_cluster, session)?;
        let cluster_id = cluster.id;
        coord::catalog_serving::check_cluster_restrictions(
            cluster.name.as_str(),
            &conn_catalog,
            plan,
        )?;
        rbac::check_plan(
            &conn_catalog,
            None,
            session,
            plan,
            Some(cluster_id),
            resolved_ids,
            sql_impl_ids,
        )?;

        // What the first execution with these parameter types finds.
        let params = Params {
            datums: Row::default(),
            execute_types: param_types.clone(),
            expected_types: param_types.clone(),
        };
        let bypass = PlanCache::key_for_execution(
            catalog,
            session,
            &Arc::new((*prepare.stmt).clone()),
            &params,
        )
        .err();

        // The limit and the offset are known now unless they have parameters.
        let finishing_has_parameters = finishing.offset.contains_parameters()
            || finishing
                .limit
                .as_ref()
                .is_some_and(|limit| limit.contains_parameters());
        let mut explained_finishing = select_plan.finishing.clone();
        if !finishing_has_parameters {
            let (limit, offset) = mz_sql::plan::bind_finishing(
                Some(session.pcx()),
                &conn_catalog,
                finishing,
                &params,
            )?;
            explained_finishing.limit = limit;
            explained_finishing.offset = offset;
        }

        let explain_ctx = ExplainContext::Plan(ExplainPlanContext {
            broken: *broken,
            config: config.clone(),
            format: *format,
            stage: *stage,
            replan: None,
            desc: Some(desc.clone()),
            optimizer_trace: OptimizerTrace::new(stage.paths()),
        });
        let optimizer_config = OptimizerConfig::from(catalog.system_config())
            .override_from(&catalog.get_cluster(cluster_id).config.features())
            .override_from(
                &catalog
                    .state()
                    .cluster_scoped_optimizer_overrides(cluster_id),
            )
            .override_from(&explain_ctx);
        let (_, view_id) = self.transient_id_gen.allocate_id();
        let (_, index_id) = self.transient_id_gen.allocate_id();
        let mut optimizer = optimize::peek::Optimizer::new(
            Arc::clone(catalog),
            ComputeInstanceSnapshot::new_without_collections(cluster_id),
            explained_finishing,
            view_id,
            index_id,
            optimizer_config,
            self.optimizer_metrics.clone(),
        );
        let raw_expr = select_plan.source.clone();
        let types = param_types.clone();
        let (optimizer, explain_ctx, local_mir_plan) = mz_ore::task::spawn_blocking(
            || "optimize explain prepare",
            move || {
                let local_mir_plan = {
                    let _dispatch_guard = explain_ctx.dispatch_guard();
                    optimizer.optimize_local_with_parameters(&raw_expr, &types)
                };
                (optimizer, explain_ctx, local_mir_plan)
            },
        )
        .await;
        let usable = match local_mir_plan {
            Ok(local_mir_plan) => local_mir_plan.is_some(),
            // EXPLAIN BROKEN shows what the trace has despite the error.
            Err(err) if *broken => {
                tracing::error!("error while handling EXPLAIN statement: {err}");
                false
            }
            Err(err) => return Err(err.into()),
        };
        let ExplainContext::Plan(explain_ctx) = explain_ctx else {
            unreachable!("constructed as ExplainContext::Plan above");
        };

        let rows = explain_plan_inner(
            session,
            catalog,
            DataflowMetainfo::default(),
            explain_ctx,
            optimizer,
            None,
        )
        .await?;
        let mut lines = vec!["Index lookups: decided at execution".to_string()];
        if finishing_has_parameters {
            lines.push("Limit and offset: taken from the parameter values at execution".into());
        }
        let cached = match bypass {
            Some(bypass) => format!(
                "not used, because {bypass}, so every execution plans the statement with its \
                 values"
            ),
            None if !usable => "declined, because the plan with parameters could differ from \
                                a plan with the values written in, so every execution plans the \
                                statement with its values"
                .into(),
            None if param_types.is_empty() => {
                "the first execution caches its final plan if that is a fast path".into()
            }
            None => "the first execution caches this plan if the plan for its values is a fast \
                     path, and later executions put their values into it"
                .into(),
        };
        lines.push(format!("Plan cache: {cached}"));
        let rows = add_footer_lines(rows, *format, *stage, &lines);
        Ok(ExecuteResponse::SendingRowsImmediate {
            rows: Box::new(rows.into_row_iter()),
        })
    }
}

/// The `EXPLAIN EXECUTE` of an execution that takes its final plan from the cache: the
/// optimizer is not run, and the explanation shows the cached plan.
pub(super) fn explain_cached_final_plan(
    optimizer: optimize::peek::Optimizer,
    explain_ctx: ExplainPlanContext,
    raw_expr: &plan::HirRelationExpr,
    final_plan: &FastPathPlan,
    df_meta: DataflowMetainfo,
    typ: &SqlRelationType,
) -> Execution {
    let explain_ctx = ExplainContext::Plan(explain_ctx);
    {
        let _dispatch_guard = explain_ctx.dispatch_guard();
        optimizer.trace_cached_plans(raw_expr, None, Some((final_plan, typ)));
    }
    let ExplainContext::Plan(explain_ctx) = explain_ctx else {
        unreachable!("constructed as ExplainContext::Plan above");
    };
    Execution::ExplainPlan {
        df_meta,
        explain_ctx,
        optimizer,
        insights_ctx: None,
        facts: OptimizationFacts {
            declined: false,
            made_local_plan: false,
            fast_path: true,
        },
    }
}
