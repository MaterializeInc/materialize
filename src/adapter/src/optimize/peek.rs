// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Optimizer implementation for `SELECT` statements.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mz_compute_types::ComputeInstanceId;
use mz_compute_types::dataflows::IndexDesc;
use mz_compute_types::plan::LirRelationExpr;
use mz_expr::visit::{Visit, VisitChildren};
use mz_expr::{
    BinaryFunc, Columns, Id, MapFilterProject, MirRelationExpr, MirScalarExpr,
    OptimizedMirRelationExpr, RowSetFinishing, permutation_for_arrangement,
};
use mz_ore::soft_panic_or_log;
use mz_repr::explain::trace_plan;
use mz_repr::{
    GlobalId, ReprRelationType, ReprScalarType, Row, SqlRelationType, SqlScalarType, Timestamp,
};
use mz_sql::optimizer_metrics::OptimizerMetrics;
use mz_sql::plan::{HirRelationExpr, Params};
use mz_sql::session::metadata::SessionMetadata;
use mz_transform::dataflow::DataflowMetainfo;
use mz_transform::normalize_lets::normalize_lets;
use mz_transform::typecheck::{SharedTypecheckingContext, empty_typechecking_context};
use mz_transform::{IndexOracle, StatisticsOracle, TransformCtx};
use timely::progress::Antichain;
use tracing::debug_span;

use crate::TimestampContext;
use crate::catalog::Catalog;
use crate::coord::peek::{FastPathPlan, PeekDataflowPlan, PeekPlan, create_fast_path_plan};
use crate::optimize::dataflows::{
    ComputeInstanceSnapshot, DataflowBuilder, EvalTime, ExprPrep, ExprPrepOneShot,
};
use crate::optimize::{
    MirDataflowDescription, Optimize, OptimizeMode, OptimizerConfig, OptimizerError,
    optimize_mir_local, optimize_oneshot, trace_plan,
};

pub struct Optimizer {
    /// A representation typechecking context to use throughout the optimizer pipeline.
    typecheck_ctx: SharedTypecheckingContext,
    /// A snapshot of the catalog state.
    catalog: Arc<Catalog>,
    /// A snapshot of the cluster that will run the dataflows.
    compute_instance: ComputeInstanceSnapshot,
    /// Optional row-set finishing to be applied to the final result.
    finishing: RowSetFinishing,
    /// A transient GlobalId to be used when constructing the dataflow.
    select_id: GlobalId,
    /// A transient GlobalId to be used when constructing a PeekPlan.
    index_id: GlobalId,
    /// Optimizer config.
    config: OptimizerConfig,
    /// Optimizer metrics.
    metrics: OptimizerMetrics,
    /// The time spent performing optimization so far.
    duration: Duration,
    /// The types of the statement's parameters, by parameter number, if the local plan is to
    /// keep them as parameters.
    param_types: BTreeMap<usize, SqlScalarType>,
}

impl Optimizer {
    pub fn new(
        catalog: Arc<Catalog>,
        compute_instance: ComputeInstanceSnapshot,
        finishing: RowSetFinishing,
        select_id: GlobalId,
        index_id: GlobalId,
        config: OptimizerConfig,
        metrics: OptimizerMetrics,
    ) -> Self {
        Self {
            typecheck_ctx: empty_typechecking_context(),
            catalog,
            compute_instance,
            finishing,
            select_id,
            index_id,
            config,
            metrics,
            duration: Default::default(),
            param_types: BTreeMap::new(),
        }
    }

    /// Optimizes a `SELECT` for the parameter values in `params`. `raw_expr` still contains the
    /// parameters, and so does `local_mir_plan`, the result of an earlier local stage for
    /// `raw_expr`, if the caller has one.
    ///
    /// The values are put into the local plan. If the result cannot be used, the statement is
    /// optimized again with the values put into `raw_expr`, which is how a statement is
    /// optimized without this function, and the result is marked as declined. That happens when
    /// the local plan may differ from a plan made with the values, when the plan is not a fast
    /// path and `serve_slow_path` is false, and when optimization fails. Values that leave an
    /// error in the optimized plan also get the plan made from `raw_expr`, without a mark.
    pub(crate) fn optimize_with_parameters<'s>(
        &mut self,
        raw_expr: &HirRelationExpr,
        local_mir_plan: Option<&LocalMirPlan>,
        params: &Params,
        serve_slow_path: bool,
        lookup_templates: bool,
        resolve: impl Fn(LocalMirPlan) -> LocalMirPlan<Resolved<'s>>,
    ) -> Result<OptimizedWithParameters, OptimizerError> {
        self.param_types = params
            .expected_types
            .iter()
            .enumerate()
            .map(|(i, ty)| (i + 1, ty.clone()))
            .collect();
        let attempt = self.try_optimize_with_parameters(
            raw_expr,
            local_mir_plan,
            params,
            serve_slow_path,
            lookup_templates,
            &resolve,
        );
        self.param_types.clear();
        // How a statement is optimized without this function.
        let optimize_with_values = |optimizer: &mut Self| {
            let mut bound_expr = raw_expr.clone();
            bound_expr.bind_parameters_of_expected_types(params)?;
            optimize_oneshot(optimizer, bound_expr, &resolve)
        };
        match attempt {
            Ok(Some((global_lir_plan, new_local_mir_plan, new_lookup_template))) => {
                let global_lir_plan = match global_lir_plan {
                    Some(global_lir_plan) => global_lir_plan,
                    None => optimize_with_values(self)?,
                };
                Ok(OptimizedWithParameters {
                    global_lir_plan,
                    new_local_mir_plan,
                    new_lookup_template,
                    declined: false,
                })
            }
            declined => {
                let global_lir_plan = optimize_with_values(self)?;
                if let Err(err) = declined {
                    // The values were the same in both attempts, so the parameters made the
                    // difference.
                    soft_panic_or_log!("optimization fails only with parameters: {err}");
                }
                Ok(OptimizedWithParameters {
                    global_lir_plan,
                    new_local_mir_plan: None,
                    new_lookup_template: None,
                    declined: true,
                })
            }
        }
    }

    /// The part of [`Self::optimize_with_parameters`] that works on the plan with parameters.
    /// Returns `None` if the statement cannot be served from such a plan. Otherwise returns
    /// the local plan and the lookup template if it made them, and the plan for these values,
    /// unless the values are ones that such a plan cannot be trusted with.
    fn try_optimize_with_parameters<'s>(
        &mut self,
        raw_expr: &HirRelationExpr,
        local_mir_plan: Option<&LocalMirPlan>,
        params: &Params,
        serve_slow_path: bool,
        lookup_templates: bool,
        resolve: &impl Fn(LocalMirPlan) -> LocalMirPlan<Resolved<'s>>,
    ) -> Result<
        Option<(
            Option<GlobalLirPlan>,
            Option<LocalMirPlan>,
            Option<LookupTemplate>,
        )>,
        OptimizerError,
    > {
        let new_local_mir_plan = match local_mir_plan {
            Some(_) => None,
            None => match self.local_plan_with_parameters(raw_expr)? {
                Some(plan) => Some(plan),
                None => return Ok(None),
            },
        };
        let Some(local_mir_plan) = local_mir_plan.or(new_local_mir_plan.as_ref()) else {
            return Err(OptimizerError::Internal("no local plan".into()));
        };
        // The execution that makes the template uses it too, so that the statement's first
        // execution runs the plan that its later ones run.
        // An EXPLAIN needs the trace of the second stage, which a template skips.
        let new_lookup_template = match &new_local_mir_plan {
            Some(plan) if lookup_templates && self.config.mode != OptimizeMode::Explain => {
                let indexes =
                    DataflowBuilder::new(self.catalog.state(), self.compute_instance.clone())
                        .with_config(&self.config);
                plan.lookup_template(&indexes)
            }
            _ => None,
        };
        if let Some(template) = &new_lookup_template {
            if let Some(fast_path_plan) = template.instantiate(params)? {
                let global_lir_plan = GlobalLirPlan::from_fast_path(
                    fast_path_plan,
                    template.df_meta.clone(),
                    template.typ.clone(),
                );
                return Ok(Some((
                    Some(global_lir_plan),
                    new_local_mir_plan,
                    new_lookup_template,
                )));
            }
        }
        let bound = local_mir_plan.bind_parameters(params)?;
        let global_lir_plan = self.catch_unwind_optimize(resolve(bound))?;
        if global_lir_plan.contains_error {
            // Scalar reduction has found that these values make a part of the plan fail. The
            // local stage lets such a failure replace the other predicates of its filter, which
            // can drop an index lookup, and the stages that ran here do not.
            return Ok(Some((None, new_local_mir_plan, new_lookup_template)));
        }
        if !serve_slow_path && !matches!(global_lir_plan.peek_plan, PeekPlan::FastPath(_)) {
            return Ok(None);
        }
        Ok(Some((
            Some(global_lir_plan),
            new_local_mir_plan,
            new_lookup_template,
        )))
    }

    /// Runs the local stage on `raw_expr` with its parameters, of the types `param_types`, kept
    /// in the plan, as an execution does that has no cached plan for the statement. Returns
    /// `None` if the result cannot be used, see [`Self::optimize_with_parameters`].
    pub(crate) fn optimize_local_with_parameters(
        &mut self,
        raw_expr: &HirRelationExpr,
        param_types: &[SqlScalarType],
    ) -> Result<Option<LocalMirPlan>, OptimizerError> {
        self.param_types = param_types
            .iter()
            .enumerate()
            .map(|(i, ty)| (i + 1, ty.clone()))
            .collect();
        let plan = self.local_plan_with_parameters(raw_expr);
        self.param_types.clear();
        plan
    }

    /// [`Self::optimize_local_with_parameters`] with the parameter types in `self.param_types`.
    fn local_plan_with_parameters(
        &mut self,
        raw_expr: &HirRelationExpr,
    ) -> Result<Option<LocalMirPlan>, OptimizerError> {
        let plan = self.catch_unwind_optimize(raw_expr.clone())?;
        if plan.may_differ_from_plan_with_values(&raw_expr.parameters()?) {
            return Ok(None);
        }
        Ok(Some(plan))
    }

    /// Traces, for an EXPLAIN, the plans of a cache entry that an execution uses instead of
    /// optimizing: `raw_expr` as the raw plan, and the local plan or the final plan.
    pub(crate) fn trace_cached_plans(
        &self,
        raw_expr: &HirRelationExpr,
        local_mir_plan: Option<&LocalMirPlan>,
        final_plan: Option<(&FastPathPlan, &SqlRelationType)>,
    ) {
        // The spans give the traced plans the paths that optimizing them gives.
        debug_span!(target: "optimizer", "optimize").in_scope(|| {
            trace_plan!(at: "raw", raw_expr);
            if let Some(local_mir_plan) = local_mir_plan {
                trace_plan!(at: "local", &local_mir_plan.expr);
            }
            if let Some((plan, typ)) = final_plan {
                debug_span!(target: "optimizer", "fast_path").in_scope(|| {
                    let finishing = if !self.finishing.is_trivial(typ.arity()) {
                        Some(&self.finishing)
                    } else {
                        None
                    };
                    trace_plan(&plan.used_indexes(finishing));
                });
                trace_plan!(at: "fast_path", plan);
                trace_plan(plan);
            }
        });
    }

    /// Builds the dataflow of a peek from the local plan `expr` and optimizes it: with the
    /// fast-path optimizer if `allow_fast_path_optimizer` is set and the plan is a fast path
    /// before optimization, else with the global optimizer. Returns the dataflow, whether the
    /// fast-path optimizer was used, and whether the dataflow called an unmaterializable function
    /// before the calls were replaced by their values.
    fn optimize_peek_dataflow(
        &mut self,
        expr: &OptimizedMirRelationExpr,
        typ: &SqlRelationType,
        df_meta: &mut DataflowMetainfo,
        timestamp_ctx: &TimestampContext,
        stats: &dyn StatisticsOracle,
        session: &dyn SessionMetadata,
        allow_fast_path_optimizer: bool,
    ) -> Result<(MirDataflowDescription, bool, bool), OptimizerError> {
        // We create a dataflow and optimize it, to determine if we can avoid building it.
        // This can happen if the result optimizes to a constant, or to a `Get` expression
        // around a maintained arrangement.
        let key = typ
            .default_key()
            .iter()
            .map(|k| MirScalarExpr::column(*k))
            .collect();

        // The assembled dataflow contains a view and an index of that view.
        let mut df_builder = {
            let catalog = self.catalog.state();
            let compute = self.compute_instance.clone();
            DataflowBuilder::new(catalog, compute).with_config(&self.config)
        };

        let debug_name = format!("oneshot-select-{}", self.select_id);
        let mut df_desc = MirDataflowDescription::new(debug_name.to_string());

        df_builder.import_view_into_dataflow(
            &self.select_id,
            expr,
            &mut df_desc,
            &self.config.features,
        )?;
        df_builder.maybe_reoptimize_imported_views(&mut df_desc, &self.config)?;

        // TODO: Instead of conditioning here we should really
        // reconsider how to render multi-plan peek dataflows. The main
        // difficulty here is rendering the optional finishing bit.
        if self.config.mode != OptimizeMode::Explain {
            df_desc.export_index(
                self.index_id,
                IndexDesc {
                    on_id: self.select_id,
                    key,
                },
                ReprRelationType::from(typ),
            );
        }

        // Set the `as_of` and `until` timestamps for the dataflow.
        df_desc.set_as_of(timestamp_ctx.antichain());

        // Get the single timestamp representing the `as_of` time.
        let as_of = df_desc
            .as_of
            .clone()
            .expect("as_of antichain")
            .into_option()
            .expect("unique as_of element");

        // The views that the statement reads are part of the dataflow by now, so this sees their
        // calls too. It visits what the preparation below visits.
        let execution_specific = Cell::new(false);
        let note_calls = |scalar: &MirScalarExpr| {
            scalar.visit_pre(|e| {
                if matches!(e, MirScalarExpr::CallUnmaterializable(_)) {
                    execution_specific.set(true);
                }
            });
        };
        df_desc.visit_children(
            |r| {
                r.0.visit_scalars(&mut |scalar| note_calls(scalar));
                Ok::<_, OptimizerError>(())
            },
            |s| {
                note_calls(s);
                Ok(())
            },
        )?;
        let execution_specific = execution_specific.get();

        // Resolve all unmaterializable function calls including mz_now().
        let style = ExprPrepOneShot {
            logical_time: EvalTime::Time(as_of),
            session,
            catalog_state: self.catalog.state(),
        };
        df_desc.visit_children(
            |r| style.prep_relation_expr(r),
            |s| style.prep_scalar_expr(s),
        )?;

        // Use the opportunity to name an `until` frontier that will prevent
        // work we needn't perform. By default, `until` will be
        // `Antichain::new()`, which prevents no updates and is safe.
        //
        // If `timestamp_ctx.antichain()` is empty, `timestamp_ctx.timestamp()`
        // will return `None` and we use the default (empty) `until`. Otherwise,
        // we expect to be able to set `until = as_of + 1` without an overflow, unless
        // we query at the maximum timestamp. In this case, the default empty `until`
        // is the correct choice.
        if let Some(until) = timestamp_ctx
            .timestamp()
            .and_then(Timestamp::try_step_forward)
        {
            df_desc.until = Antichain::from_elem(until);
        }

        // Construct TransformCtx for global optimization.
        let mut transform_ctx = TransformCtx::global(
            &df_builder,
            stats,
            &self.config.features,
            &self.typecheck_ctx,
            df_meta,
            Some(&mut self.metrics),
        );

        // Let's already try creating a fast path plan. If successful, we don't need to run the
        // whole optimizer pipeline, but just a tiny subset of it. (But we'll need to run
        // `create_fast_path_plan` later again, because, e.g., running `LiteralConstraints` is still
        // ahead of us.)
        let use_fast_path_optimizer = allow_fast_path_optimizer
            && match create_fast_path_plan(
                &mut df_desc,
                self.select_id,
                Some(&self.finishing),
                self.config.features.persist_fast_path_limit,
                self.config.persist_fast_path_order,
            ) {
                Ok(maybe_fast_path_plan) => maybe_fast_path_plan.is_some(),
                Err(OptimizerError::InternalUnsafeMfpPlan(_)) => {
                    // This is expected, in that `create_fast_path_plan` can choke on `mz_now`, which
                    // we haven't removed yet.
                    false
                }
                Err(e) => {
                    return Err(e);
                }
            };

        // Run global optimization.
        mz_transform::optimize_dataflow(&mut df_desc, &mut transform_ctx, use_fast_path_optimizer)?;

        Ok((df_desc, use_fast_path_optimizer, execution_specific))
    }

    pub fn cluster_id(&self) -> ComputeInstanceId {
        self.compute_instance.instance_id()
    }

    pub fn finishing(&self) -> &RowSetFinishing {
        &self.finishing
    }

    pub fn select_id(&self) -> GlobalId {
        self.select_id
    }

    pub fn index_id(&self) -> GlobalId {
        self.index_id
    }

    pub fn config(&self) -> &OptimizerConfig {
        &self.config
    }

    pub fn metrics(&self) -> &OptimizerMetrics {
        &self.metrics
    }

    pub fn duration(&self) -> Duration {
        self.duration
    }
}

// A bogey `Debug` implementation that hides fields, so that debug-formatting an
// optimizer (e.g. in a tracing event) does not emit a lot of data.
//
// For now, we skip almost all fields, but we might revisit that bit if it turns
// out that we really need those for debugging purposes.
impl Debug for Optimizer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OptimizePeek")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

/// The result of [`Optimizer::optimize_with_parameters`].
pub(crate) struct OptimizedWithParameters {
    pub global_lir_plan: GlobalLirPlan,
    /// The local plan with the statement's parameters in it, if this optimization made it.
    /// Later executions of the statement can pass it in.
    pub new_local_mir_plan: Option<LocalMirPlan>,
    /// The lookup that the new local plan amounts to, if it is one. Later executions of the
    /// statement can use it in place of an optimization.
    pub new_lookup_template: Option<LookupTemplate>,
    /// Whether the statement was optimized with the values written in. If so, later executions
    /// should plan it that way from the start.
    pub declined: bool,
}

/// Marker type for [`LocalMirPlan`] representing an optimization result without
/// context.
#[derive(Clone)]
pub struct Unresolved;

/// The (sealed intermediate) result after HIR ⇒ MIR lowering and decorrelation
/// and local MIR optimization.
#[derive(Clone)]
pub struct LocalMirPlan<T = Unresolved> {
    expr: MirRelationExpr,
    typ: SqlRelationType,
    df_meta: DataflowMetainfo,
    context: T,
}

/// Marker type for [`LocalMirPlan`] structs representing an optimization result
/// with attached environment context required for the next optimization stage.
pub struct Resolved<'s> {
    timestamp_ctx: TimestampContext,
    stats: Box<dyn StatisticsOracle>,
    session: &'s dyn SessionMetadata,
}

/// The (final) result after
///
/// 1. embedding a [`LocalMirPlan`] into a `DataflowDescription`,
/// 2. transitively inlining referenced views,
/// 3. timestamp resolution,
/// 4. optimizing the resulting `DataflowDescription` with `MIR` plans.
/// 5. MIR ⇒ LIR lowering, and
/// 6. optimizing the resulting `DataflowDescription` with `LIR` plans.
#[derive(Debug)]
pub struct GlobalLirPlan {
    peek_plan: PeekPlan,
    df_meta: DataflowMetainfo,
    typ: SqlRelationType,
    /// Whether the plan holds the value of an unmaterializable call, of the statement itself
    /// or of a view that the statement reads. Such a plan is right for its own execution only.
    execution_specific: bool,
    /// Whether optimizing a local plan that got its parameter values after the local stage left
    /// an error in the dataflow. Only determined for such a plan.
    contains_error: bool,
}

impl Optimize<HirRelationExpr> for Optimizer {
    type To = LocalMirPlan;

    fn optimize(&mut self, expr: HirRelationExpr) -> Result<Self::To, OptimizerError> {
        let time = Instant::now();

        // Trace the pipeline input under `optimize/raw`.
        trace_plan!(at: "raw", &expr);

        // HIR ⇒ MIR lowering and decorrelation
        let mir_expr = expr.clone().lower_with_parameters(
            &self.config,
            Some(&self.metrics),
            &self.param_types,
        )?;

        // MIR ⇒ MIR optimization (local)
        let mut df_meta = DataflowMetainfo::default();
        let mut transform_ctx = TransformCtx::local(
            &self.config.features,
            &self.typecheck_ctx,
            &mut df_meta,
            Some(&mut self.metrics),
            Some(self.select_id),
        );
        let mir_expr = optimize_mir_local(mir_expr, &mut transform_ctx)?.into_inner();
        // As `infer_sql_type_for_catalog`, but with the types of the parameters that the plan keeps.
        let mut typ = expr.typ(&[], &self.param_types);
        typ.backport_nullability_and_keys(&mir_expr.typ());

        self.duration += time.elapsed();

        // Return the (sealed) plan at the end of this optimization step.
        Ok(LocalMirPlan {
            expr: mir_expr,
            typ,
            df_meta,
            context: Unresolved,
        })
    }
}

/// Replaces every parameter in `scalar` by its value in `params`, as the literal that planning
/// the statement with the value written in would have put there.
fn bind_parameters_in_scalar(
    scalar: &mut MirScalarExpr,
    params: &Params,
) -> Result<(), OptimizerError> {
    scalar.try_visit_mut_post(&mut |e| {
        if let MirScalarExpr::Parameter(n, _) = e {
            let value = params.datums.iter().nth(*n - 1);
            let typ = params.expected_types.get(*n - 1);
            let (Some(value), Some(typ)) = (value, typ) else {
                return Err(OptimizerError::Internal(format!(
                    "no value for parameter ${n}"
                )));
            };
            *e = MirScalarExpr::literal_ok(value, ReprScalarType::from(typ));
        }
        Ok(())
    })
}

/// Whether `expr` contains an error: an error literal, or a constant collection that is an error.
fn relation_contains_error(expr: &MirRelationExpr) -> bool {
    let mut contains = false;
    expr.visit_pre(&mut |e: &MirRelationExpr| {
        contains |= matches!(e, MirRelationExpr::Constant { rows: Err(_), .. });
    });
    expr.visit_scalars(&mut |scalar| scalar.visit_pre(|e| contains |= e.is_literal_err()));
    contains
}

/// Whether every parameter in `expr` is a direct operand of an equality whose other operand
/// refers to columns and has no parameter. A value in such a place cannot make scalar reduction
/// fail, and cannot make it decide the comparison without a row.
fn parameters_only_compared_with_columns(expr: &MirScalarExpr) -> bool {
    let contains_parameter = |e: &MirScalarExpr| {
        let mut contains = false;
        e.visit_pre(|e| contains |= matches!(e, MirScalarExpr::Parameter(..)));
        contains
    };
    if let MirScalarExpr::CallBinary {
        func: BinaryFunc::Eq(_),
        expr1,
        expr2,
    } = expr
    {
        for (parameter, other) in [(expr1, expr2), (expr2, expr1)] {
            if matches!(**parameter, MirScalarExpr::Parameter(..)) {
                return !other.support().is_empty() && !contains_parameter(other);
            }
        }
    }
    let mut holds = !matches!(expr, MirScalarExpr::Parameter(..));
    expr.visit_children(|child| holds &= parameters_only_compared_with_columns(child));
    holds
}

/// The fast-path plan of a statement with parameters, lacking only their values: a lookup in an
/// index, by a key that is computed from the parameters.
///
/// The plan keeps every predicate of the statement, the ones on the key included. The lookup
/// only narrows down which rows are read.
pub struct LookupTemplate {
    collection_id: GlobalId,
    index_id: GlobalId,
    /// For each column of the index's key, the parameter or the literal that the statement
    /// requires it to equal.
    key: Vec<MirScalarExpr>,
    /// The statement's filter, map and project, over the columns of the index's arrangement
    /// followed by the key that was looked up.
    lookup_mfp: MapFilterProject,
    df_meta: DataflowMetainfo,
    typ: SqlRelationType,
}

impl LookupTemplate {
    /// Returns the plan for the parameter values in `params`, with what belongs to it.
    ///
    /// Returns `None` if a key value is NULL. What the statement returns then depends on how
    /// the optimizer treats a comparison with NULL.
    pub(crate) fn instantiate_plan(
        &self,
        params: &Params,
    ) -> Result<Option<(FastPathPlan, DataflowMetainfo, SqlRelationType)>, OptimizerError> {
        Ok(self
            .instantiate(params)?
            .map(|plan| (plan, self.df_meta.clone(), self.typ.clone())))
    }

    fn instantiate(&self, params: &Params) -> Result<Option<FastPathPlan>, OptimizerError> {
        let mut key = Row::default();
        {
            let mut packer = key.packer();
            for expr in self.key.iter() {
                let datum = match expr {
                    MirScalarExpr::Parameter(n, _) => params.datums.iter().nth(*n - 1),
                    MirScalarExpr::Literal(Ok(row), _) => Some(row.unpack_first()),
                    _ => None,
                };
                match datum {
                    Some(datum) if !datum.is_null() => packer.push(datum),
                    _ => return Ok(None),
                }
            }
        }
        let mut mfp = self.lookup_mfp.clone();
        for expr in mfp
            .expressions
            .iter_mut()
            .chain(mfp.predicates.iter_mut().map(|(_, predicate)| predicate))
        {
            bind_parameters_in_scalar(expr, params)?;
        }
        let mfp = mfp
            .into_plan()
            .map_err(OptimizerError::InternalUnsafeMfpPlan)?
            .into_nontemporal()
            .map_err(|e| OptimizerError::InternalUnsafeMfpPlan(format!("{e:?}")))?;
        Ok(Some(FastPathPlan::PeekExisting(
            self.collection_id,
            self.index_id,
            Some(vec![key]),
            mfp,
        )))
    }
}

impl LocalMirPlan<Unresolved> {
    /// Whether putting values into this plan can give another outcome than planning the
    /// statement with the values written in. `parameters` are the parameters of the statement
    /// that the plan was made from.
    ///
    /// Scalar reduction decides by the literals it sees. A constant argument that makes a call
    /// fail turns the call into an error, although a NULL in another argument would make it
    /// NULL. And a NULL literal argument turns a call into NULL, although another argument
    /// would fail. If such an argument held a parameter, the plan has an error in it or lacks
    /// the parameter, and a value written in could have made scalar reduction decide the other
    /// way.
    fn may_differ_from_plan_with_values(&self, parameters: &BTreeSet<usize>) -> bool {
        let mut kept = BTreeSet::new();
        self.expr.visit_scalars(&mut |scalar| {
            scalar.visit_pre(|e| {
                if let MirScalarExpr::Parameter(n, _) = e {
                    kept.insert(*n);
                }
            });
        });
        relation_contains_error(&self.expr) || !parameters.is_subset(&kept)
    }

    /// Returns this plan with every parameter replaced by its value in `params`, as the literal
    /// that planning the statement with the value written in would have put there.
    pub(crate) fn bind_parameters(&self, params: &Params) -> Result<Self, OptimizerError> {
        let mut plan = self.clone();
        plan.expr
            .try_visit_scalars_mut(&mut |scalar| bind_parameters_in_scalar(scalar, params))?;
        Ok(plan)
    }

    /// Returns the index lookup that this plan with parameters amounts to, if it is one: a
    /// filter, map and project over one collection that requires every key column of one of the
    /// collection's `indexes` to equal a parameter or a literal, and that uses its parameters
    /// only in comparisons with expressions over columns.
    ///
    /// Returns `None` also when the optimizer could prefer another index once it sees the
    /// values, so that a template never reads through another index than an optimization of the
    /// statement with its values would.
    fn lookup_template(&self, indexes: &dyn IndexOracle) -> Option<LookupTemplate> {
        let (mfp, input) = MapFilterProject::extract_from_expression(&self.expr);
        let MirRelationExpr::Get {
            id: Id::Global(collection_id),
            ..
        } = input
        else {
            return None;
        };
        let arity = mfp.input_arity;
        // The value of an unmaterializable call is as unknown as a parameter's, and a predicate
        // on a mapped column would have to be inlined before it can be matched with a key.
        let mut supported = true;
        let mut predicate_columns = BTreeSet::new();
        for expr in mfp.expressions.iter() {
            expr.visit_pre(|e| supported &= !matches!(e, MirScalarExpr::CallUnmaterializable(_)));
        }
        for (_, predicate) in mfp.predicates.iter() {
            predicate
                .visit_pre(|e| supported &= !matches!(e, MirScalarExpr::CallUnmaterializable(_)));
            predicate_columns.extend(predicate.support());
        }
        // Filling in the template must not need the optimizer's judgment of a value, which
        // these two conditions and the bare key values below ensure.
        let parameters_ok = mfp
            .expressions
            .iter()
            .chain(mfp.predicates.iter().map(|(_, predicate)| predicate))
            .all(parameters_only_compared_with_columns);
        if !supported || !parameters_ok || predicate_columns.iter().any(|c| *c >= arity) {
            return None;
        }
        // The expression that the plan requires `key_field` to equal, if it needs no row.
        let required_value = |key_field: &MirScalarExpr| {
            mfp.predicates.iter().find_map(|(_, predicate)| {
                let MirScalarExpr::CallBinary {
                    func: BinaryFunc::Eq(_),
                    expr1,
                    expr2,
                } = predicate
                else {
                    return None;
                };
                let value = if **expr1 == *key_field {
                    expr2
                } else if **expr2 == *key_field {
                    expr1
                } else {
                    return None;
                };
                matches!(
                    **value,
                    MirScalarExpr::Parameter(..) | MirScalarExpr::Literal(Ok(_), _)
                )
                .then(|| (**value).clone())
            })
        };
        let mut usable = Vec::new();
        for (index_id, index_key) in indexes.indexes_on(*collection_id) {
            if index_key.is_empty() {
                continue;
            }
            match index_key
                .iter()
                .map(required_value)
                .collect::<Option<Vec<_>>>()
            {
                Some(key) => usable.push((index_id, index_key.to_vec(), key)),
                // With the values written in, `LiteralConstraints` can also use an index through
                // a cast that it inverts or through a disjunction. It may do so if the
                // predicates mention every column of the index's key, and it may then prefer
                // that index.
                None => {
                    let mentioned = index_key
                        .iter()
                        .all(|key_field| key_field.support().is_subset(&predicate_columns));
                    if mentioned {
                        return None;
                    }
                }
            }
        }
        // `LiteralConstraints` takes the index with the longest key.
        let (index_id, index_key, key) = usable
            .into_iter()
            .max_by_key(|(_index_id, index_key, _key)| index_key.len())?;

        // A lookup returns the columns of the arrangement, followed by the key it looked up,
        // which is the output of the join that `LiteralConstraints` builds.
        let mut lookup_mfp = mfp;
        lookup_mfp.permute_fn(|c| c, arity + index_key.len());
        let (permutation, thinning) =
            permutation_for_arrangement(&index_key, arity + index_key.len());
        lookup_mfp.permute_fn(|c| permutation[c], index_key.len() + thinning.len());

        Some(LookupTemplate {
            collection_id: *collection_id,
            index_id,
            key,
            lookup_mfp,
            df_meta: self.df_meta.clone(),
            typ: self.typ.clone(),
        })
    }

    /// Produces the [`LocalMirPlan`] with [`Resolved`] contextual information
    /// required for the next stage.
    pub fn resolve(
        self,
        timestamp_ctx: TimestampContext,
        session: &dyn SessionMetadata,
        stats: Box<dyn StatisticsOracle>,
    ) -> LocalMirPlan<Resolved<'_>> {
        LocalMirPlan {
            expr: self.expr,
            typ: self.typ,
            df_meta: self.df_meta,
            context: Resolved {
                timestamp_ctx,
                session,
                stats,
            },
        }
    }
}

impl<'s> Optimize<LocalMirPlan<Resolved<'s>>> for Optimizer {
    type To = GlobalLirPlan;

    fn optimize(&mut self, plan: LocalMirPlan<Resolved<'s>>) -> Result<Self::To, OptimizerError> {
        let time = Instant::now();

        let LocalMirPlan {
            expr,
            typ,
            mut df_meta,
            context:
                Resolved {
                    timestamp_ctx,
                    stats,
                    session,
                },
        } = plan;

        let expr = OptimizedMirRelationExpr(expr);

        let (mut df_desc, used_fast_path_optimizer, execution_specific) = self
            .optimize_peek_dataflow(
                &expr,
                &typ,
                &mut df_meta,
                &timestamp_ctx,
                &*stats,
                session,
                true,
            )?;
        let mut fast_path_plan = create_fast_path_plan(
            &mut df_desc,
            self.select_id,
            Some(&self.finishing),
            self.config.features.persist_fast_path_limit,
            self.config.persist_fast_path_order,
        )?;
        if fast_path_plan.is_none() && used_fast_path_optimizer && !self.config.no_fast_path {
            // The fast-path optimizer has rewritten a plan that was a fast path into one that is
            // not. A plan that runs as a dataflow needs the global optimizer, which works on the
            // local plan, so start over from it.
            (df_desc, _, _) = self.optimize_peek_dataflow(
                &expr,
                &typ,
                &mut df_meta,
                &timestamp_ctx,
                &*stats,
                session,
                false,
            )?;
            fast_path_plan = create_fast_path_plan(
                &mut df_desc,
                self.select_id,
                Some(&self.finishing),
                self.config.features.persist_fast_path_limit,
                self.config.persist_fast_path_order,
            )?;
        }

        let contains_error = !self.param_types.is_empty()
            && df_desc
                .objects_to_build
                .iter()
                .any(|build| relation_contains_error(&build.plan.0));

        if self.config.mode == OptimizeMode::Explain {
            // Collect the list of indexes used by the dataflow at this point.
            trace_plan!(at: "global", &df_meta.used_indexes(&df_desc));
        }

        // TODO: use the following code once we can be sure that the
        // index_exports always exist.
        //
        // let typ = self.df_desc
        //     .index_exports
        //     .first_key_value()
        //     .map(|(_key, (_desc, typ))| typ.clone())
        //     .expect("GlobalMirPlan type");

        let peek_plan = match fast_path_plan {
            Some(plan) if !self.config.no_fast_path => {
                if self.config.mode == OptimizeMode::Explain {
                    // Trace the `used_indexes` for the FastPathPlan.
                    debug_span!(target: "optimizer", "fast_path").in_scope(|| {
                        // Fast path plans come with an updated finishing.
                        let finishing = if !self.finishing.is_trivial(typ.arity()) {
                            Some(&self.finishing)
                        } else {
                            None
                        };
                        trace_plan(&plan.used_indexes(finishing));
                    });
                }
                // Trace the FastPathPlan.
                trace_plan!(at: "fast_path", &plan);

                // Trace the pipeline output under `optimize`.
                trace_plan(&plan);

                // Build the PeekPlan
                PeekPlan::FastPath(plan)
            }
            _ => {
                // Ensure all expressions are normalized before finalizing.
                for build in df_desc.objects_to_build.iter_mut() {
                    normalize_lets(&mut build.plan.0, &self.config.features)?
                }

                // Finalize the dataflow. This includes:
                // - MIR ⇒ LIR lowering
                // - LIR ⇒ LIR transforms
                let df_desc = LirRelationExpr::finalize_dataflow(
                    df_desc,
                    &self.config.features,
                    Some(self.metrics.lowering()),
                )?;

                // Trace the pipeline output under `optimize`.
                trace_plan(&df_desc);

                // Build the PeekPlan
                PeekPlan::SlowPath(PeekDataflowPlan::new(df_desc, self.index_id(), &typ))
            }
        };

        self.duration += time.elapsed();
        let label = match &peek_plan {
            PeekPlan::FastPath(_) => "peek:fast_path",
            PeekPlan::SlowPath(_) => "peek:slow_path",
        };
        self.metrics
            .observe_e2e_optimization_time(label, self.duration);

        Ok(GlobalLirPlan {
            peek_plan,
            df_meta,
            typ,
            execution_specific,
            contains_error,
        })
    }
}

impl GlobalLirPlan {
    /// Wraps a fast-path plan that an earlier optimization of the same statement produced.
    pub(crate) fn from_fast_path(
        plan: crate::coord::peek::FastPathPlan,
        df_meta: DataflowMetainfo,
        typ: SqlRelationType,
    ) -> Self {
        Self {
            peek_plan: PeekPlan::FastPath(plan),
            df_meta,
            typ,
            execution_specific: false,
            contains_error: false,
        }
    }

    /// Whether the plan is right for its own execution only, see the field.
    pub(crate) fn is_execution_specific(&self) -> bool {
        self.execution_specific
    }

    /// Returns a reference to the peek plan.
    pub fn peek_plan(&self) -> &PeekPlan {
        &self.peek_plan
    }

    /// Unwraps the parts of the final result of the optimization pipeline.
    pub fn unapply(self) -> (PeekPlan, DataflowMetainfo, SqlRelationType) {
        (self.peek_plan, self.df_meta, self.typ)
    }
}
