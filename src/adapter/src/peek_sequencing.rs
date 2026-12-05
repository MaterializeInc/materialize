// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use http::Uri;
use itertools::Itertools;
use maplit::btreemap;
use mz_adapter_types::dyncfgs::{
    PLAN_CACHE_LOOKUP_TEMPLATES, PLAN_CACHE_MAX_ENTRIES, PLAN_CACHE_SERVE_SLOW_PATH,
};
use mz_catalog::memory::objects::Cluster;
use mz_compute_types::ComputeInstanceId;
use mz_controller_types::{ClusterId, ReplicaId};
use mz_expr::{CollectionPlan, ResultSpec, RowSetFinishing};
use mz_ore::cast::{CastFrom, CastLossy};
use mz_ore::collections::CollectionExt;
use mz_ore::now::EpochMillis;
use mz_ore::task::JoinHandle;
use mz_ore::{soft_assert_eq_or_log, soft_assert_or_log, soft_panic_or_log};
use mz_repr::explain::{ExplainFormat, ExprHumanizerExt, TransientItem};
use mz_repr::optimize::{OptimizerFeatures, OverrideFrom};
use mz_repr::{Datum, GlobalId, IntoRowIterator, Row, RowArena, RowIterator, Timestamp};
use mz_sql::ast::Raw;
use mz_sql::catalog::CatalogCluster;
use mz_sql::plan::Params;
use mz_sql::plan::{
    self, Explainee, ExplaineeStatement, HirScalarExpr, Plan, QueryWhen, SelectPlan,
    SideEffectingFunc, SubscribeFrom, SubscribePlan,
};
use mz_sql::rbac;
use mz_sql::session::metadata::SessionMetadata;
use mz_sql::session::user::MZ_SYSTEM_ROLE_ID;
use mz_sql::session::vars::{
    self, CLUSTER, CLUSTER_REPLICA, IsolationLevel, SessionVars, TRANSACTION_ISOLATION, Var,
    VarInput,
};
use mz_sql_parser::ast::{CopyDirection, ExplainStage, ShowStatement, Statement, StatementKind};
use mz_storage_client::storage_collections::StorageCollections;
use mz_storage_types::controller::StorageError;
use mz_transform::dataflow::DataflowMetainfo;
use mz_transform::{EmptyStatisticsOracle, StatisticsOracle};
use opentelemetry::trace::TraceContextExt;
use timely::progress::Antichain;
use tracing::{Span, debug, warn};
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::catalog::{Catalog, CatalogState};
use crate::command::{CatalogSnapshot, Command};
use crate::coord;
use crate::coord::peek::{FastPathPlan, PeekPlan, PeekResponseUnary};
use crate::coord::timeline::timedomain_for;
use crate::coord::timestamp_selection::TimestampDetermination;
use crate::coord::{Coordinator, CopyToContext, ExplainContext, ExplainPlanContext, TargetCluster};
use crate::explain::insights::PlanInsightsContext;
use crate::explain::optimizer_trace::OptimizerTrace;
use crate::optimize::Optimize;
use crate::optimize::dataflows::{
    ComputeInstanceSnapshot, DataflowBuilder, EvalTime, ExprPrep, ExprPrepOneShot,
};
use crate::optimize::peek;
use crate::peek_client::{ExecutionLogging, PeekCancelSafety, TakeOver};
use crate::plan_cache::{
    PlanCache, PlanCacheBypass, PlanCacheEntry, PlanCacheKey, PlanCacheUpdate, PlannedStatement,
    final_plan_uncacheable,
};
use crate::session::{Session, TransactionOps, TransactionStatus};
use crate::statement_logging::StatementLifecycleEvent;
use crate::{
    AdapterError, AdapterNotice, CollectionIdBundle, ExecuteResponse, PeekClient, ReadHolds,
    TimelineContext, TimestampContext, TimestampProvider, optimize,
};

mod explain_prepared;

impl PeekClient {
    /// Attempt to sequence a peek from the session task.
    ///
    /// Returns `Ok(Some(response))` if we handled the peek, or `Ok(None)` to fall back to the
    /// Coordinator's sequencing. If it returns an error, it should be returned to the user.
    ///
    /// `logging` holds the end-of-execution obligation for this statement. The
    /// caller retires it unless dispatch transfers it to the peek lifecycle
    /// or a coordinator-owned non-peek operation.
    pub(crate) async fn try_peek(
        &mut self,
        portal_name: &str,
        session: &mut Session,
        logging: &mut ExecutionLogging,
        cancel_safety: &PeekCancelSafety,
    ) -> Result<Option<ExecuteResponse>, AdapterError> {
        let cancellation_epoch = self.connection_peeks().cancellation_epoch();
        // # From handle_execute

        if session.vars().emit_trace_id_notice() {
            let span_context = tracing::Span::current()
                .context()
                .span()
                .span_context()
                .clone();
            if span_context.is_valid() {
                session.add_notice(AdapterNotice::QueryTrace {
                    trace_id: span_context.trace_id(),
                });
            }
        }

        let catalog = self.catalog_snapshot("try_peek").await;

        // Extract things from the portal. A failed verification does not begin
        // an entry, mirroring the coordinator: the portal is what statement
        // logging draws its record from. An adopted outer entry still gets its
        // `Errored` end from the retirement site in `SessionClient::execute`.
        let (stmt, params, logging_info, lifecycle_timestamps) = {
            Coordinator::verify_portal(&*catalog, session, portal_name)?;
            let portal = session
                .get_portal_unverified(portal_name)
                // The portal is a session-level thing, so it couldn't have concurrently disappeared
                // since the above verification.
                .expect("called verify_portal above");
            let params = portal.parameters.clone();
            let stmt = portal.stmt.clone();
            let logging_info = Arc::clone(&portal.logging);
            let lifecycle_timestamps = portal.lifecycle_timestamps.clone();
            (stmt, params, logging_info, lifecycle_timestamps)
        };

        // Before planning, check if this is a statement type we can handle.
        // This must happen BEFORE statement logging setup to avoid orphaned execution records.
        if let Some(ref stmt) = stmt {
            if StatementKind::from(&**stmt).is_explain() {
                session.transaction_mut().record_explain()?;
            }
            match &**stmt {
                Statement::Select(_)
                | Statement::ExplainAnalyzeObject(_)
                | Statement::ExplainAnalyzeCluster(_)
                | Statement::Show(ShowStatement::ShowObjects(_))
                | Statement::Show(ShowStatement::ShowColumns(_)) => {
                    // These are always fine, just continue.
                    // Note: EXPLAIN ANALYZE will `plan` to `Plan::Select`.
                    // Note: ShowObjects plans to `Plan::Select`, ShowColumns plans to `Plan::ShowColumns`.
                    // We handle `Plan::ShowColumns` specially in `try_peek_inner`.
                }
                Statement::ExplainPlan(explain_stmt) => {
                    // Only handle ExplainPlan for SELECT and SUBSCRIBE statements.
                    // We don't want to handle e.g. EXPLAIN CREATE MATERIALIZED VIEW here, because that
                    // requires purification before planning, which the frontend peek sequencing doesn't
                    // do.
                    match &explain_stmt.explainee {
                        mz_sql_parser::ast::Explainee::Select(..)
                        | mz_sql_parser::ast::Explainee::Subscribe(..)
                        | mz_sql_parser::ast::Explainee::Execute(..)
                        | mz_sql_parser::ast::Explainee::Prepare(..) => {}
                        _ => {
                            debug!(
                                "Bailing out from try_peek, because EXPLAIN is not for a SELECT or SUBSCRIBE"
                            );
                            return Ok(None);
                        }
                    }
                }
                Statement::ExplainPushdown(explain_stmt) => {
                    // Only handle EXPLAIN FILTER PUSHDOWN for non-BROKEN SELECT statements
                    match &explain_stmt.explainee {
                        mz_sql_parser::ast::Explainee::Select(_, false) => {}
                        _ => {
                            debug!(
                                "Bailing out from try_peek, because EXPLAIN FILTER PUSHDOWN is not for a SELECT query or is for EXPLAIN BROKEN"
                            );
                            return Ok(None);
                        }
                    }
                }
                Statement::Copy(copy_stmt) => {
                    match &copy_stmt.direction {
                        CopyDirection::To => {
                            // This is COPY TO (...), continue
                        }
                        CopyDirection::From => {
                            debug!("Bailing out from try_peek, because COPY FROM is not supported");
                            return Ok(None);
                        }
                    }
                }

                Statement::Subscribe(_) | Statement::ExplainTimestamp(_) => {}
                _ => {
                    debug!("Bailing out from try_peek, because statement type is not supported");
                    return Ok(None);
                }
            }
        }

        // Past this point the coordinator never sees this statement, so every
        // exit has to produce an outcome for it. The `Ok(None)` bailouts are all
        // above.
        logging.take_over(
            self,
            session,
            stmt.as_deref(),
            &params,
            &logging_info,
            &catalog,
            lifecycle_timestamps,
            TakeOver::StatementToRun,
        );

        self.try_peek_inner(
            session,
            catalog,
            stmt,
            params,
            logging,
            cancellation_epoch,
            cancel_safety,
        )
        .await
    }

    /// Executes a coordinator-owned `SELECT`, pinned to `replica_id`, and
    /// returns its rows.
    ///
    /// The caller must build `sql` itself rather than accept it from a user.
    /// It runs as the system role, in a session of its own, and is not
    /// statement-logged. This calls into the coordinator, so awaiting it on the
    /// coordinator's main loop deadlocks.
    ///
    /// Dropping the returned future retires its frontend-owned peek and
    /// requests compute cancellation if the peek has already been issued.
    pub(crate) async fn background_peek(
        &mut self,
        sql: &str,
        cluster_id: ClusterId,
        replica_id: ReplicaId,
    ) -> Result<Vec<Row>, AdapterError> {
        // Not `catalog_snapshot`, which expects the coordinator to outlive its
        // caller. A background client may race the coordinator's shutdown.
        let CatalogSnapshot { catalog } = self
            .call_coordinator(|tx| Command::CatalogSnapshot { tx })
            .await?;
        let (cluster_name, replica_name) = {
            let cluster = catalog
                .try_get_cluster(cluster_id)
                .ok_or_else(|| AdapterError::Internal(format!("unknown cluster {cluster_id}")))?;
            let replica = cluster
                .replica(replica_id)
                .ok_or_else(|| AdapterError::Internal(format!("unknown replica {replica_id}")))?;
            (cluster.name.clone(), replica.name.clone())
        };
        let stmt = mz_sql::parse::parse(sql)?.into_element().ast;

        let mut session = Session::dummy();
        session.initialize_role_metadata(MZ_SYSTEM_ROLE_ID);
        let system_vars = catalog.system_config();
        // Serializable reads at the freshest time the inputs can serve. A
        // strict-serializable read picks the stalest valid time at or past the
        // oracle's read timestamp instead. In a read-only environment whose
        // leader is not running, nothing advances the oracle, and such a read
        // sees introspection logs as of a time before the replicas started.
        for (var, value) in [
            (&CLUSTER, cluster_name.as_str()),
            (&CLUSTER_REPLICA, replica_name.as_str()),
            (&TRANSACTION_ISOLATION, "serializable"),
        ] {
            session
                .vars_mut()
                .set(system_vars, var.name(), VarInput::Flat(value), false)?;
        }
        session.start_transaction_single_stmt(mz_ore::now::to_datetime((catalog.config().now)()));

        let mut logging = ExecutionLogging::adopt(None, self);
        let cancellation_epoch = self.connection_peeks().cancellation_epoch();
        let cancel_safety = PeekCancelSafety::new();
        let response = self
            .try_peek_inner(
                &mut session,
                catalog,
                Some(Arc::new(stmt)),
                Params::empty(),
                &mut logging,
                cancellation_epoch,
                &cancel_safety,
            )
            .await?;

        let mut rows = Vec::new();
        let mut collect = |mut iter: Box<dyn RowIterator + Send + Sync>| {
            while let Some(row) = iter.next() {
                rows.push(row.to_owned());
            }
        };
        match response {
            Some(ExecuteResponse::SendingRowsImmediate { rows }) => collect(rows),
            Some(ExecuteResponse::SendingRowsStreaming { mut rows, .. }) => {
                while let Some(response) = rows.next().await {
                    match response {
                        PeekResponseUnary::Rows(iter) => collect(iter),
                        PeekResponseUnary::Error(error) => return Err(error),
                        PeekResponseUnary::Canceled => return Err(AdapterError::Canceled),
                        PeekResponseUnary::DependencyDropped(dependency) => {
                            return Err(dependency.to_concurrent_dependency_drop());
                        }
                    }
                }
            }
            response => {
                return Err(AdapterError::Internal(format!(
                    "background peek returned an unexpected response: {response:?}"
                )));
            }
        }
        Ok(rows)
    }

    /// Returns the key under which the plan cache files `stmt`, or `None` if this execution
    /// must neither read nor fill the cache.
    fn plan_cache_key(
        &self,
        session: &Session,
        catalog: &Catalog,
        stmt: &Arc<Statement<Raw>>,
        params: &Params,
    ) -> Option<PlanCacheKey> {
        match PlanCache::key_for_execution(catalog, session, stmt, params) {
            Ok(key) => Some(key),
            Err(PlanCacheBypass::Disabled) => None,
            Err(_) => {
                self.metrics()
                    .plan_cache
                    .with_label_values(&["bypass"])
                    .inc();
                None
            }
        }
    }

    /// This is encapsulated in an inner function so that the outer function can still do statement
    /// logging after the `?` returns of the inner function.
    ///
    /// Streaming peeks transfer logging to their lifecycle. Subscribes transfer
    /// it to the protocol layer. Immediate responses leave it with the caller.
    #[mz_ore::instrument(level = "debug")]
    async fn try_peek_inner(
        &mut self,
        session: &mut Session,
        catalog: Arc<Catalog>,
        stmt: Option<Arc<Statement<Raw>>>,
        params: Params,
        logging: &mut ExecutionLogging,
        cancellation_epoch: u64,
        cancel_safety: &PeekCancelSafety,
    ) -> Result<Option<ExecuteResponse>, AdapterError> {
        let stmt = match stmt {
            Some(stmt) => stmt,
            None => {
                debug!("try_peek_inner succeeded on an empty query");
                return Ok(Some(ExecuteResponse::EmptyQuery));
            }
        };

        // `EXPLAIN ... FOR EXECUTE` continues as the execution of the prepared statement.
        let is_explain_execute = matches!(
            &*stmt,
            Statement::ExplainPlan(mz_sql_parser::ast::ExplainPlanStatement {
                explainee: mz_sql_parser::ast::Explainee::Execute(..),
                ..
            })
        );
        let (stmt, params, explain_execute) = if is_explain_execute {
            let (stmt, params, explain) = Self::unroll_explain_execute(session, &catalog, &stmt)?;
            (stmt, params, Some(explain))
        } else {
            (stmt, params, None)
        };

        // # From handle_execute_inner

        let conn_catalog = catalog.for_session(session);

        let (plan_cache_key, plan_cache_bypass) = match &explain_execute {
            Some(explain) => match explain.plan_cache_key(&catalog, session, &stmt, &params) {
                Ok(key) => (Some(key), None),
                Err(bypass) => (None, Some(bypass)),
            },
            None => (self.plan_cache_key(session, &catalog, &stmt, &params), None),
        };
        let cached = plan_cache_key.as_ref().and_then(|key| {
            if explain_execute.is_some() {
                catalog.plan_cache().peek(key)
            } else {
                catalog.plan_cache().get(key)
            }
        });
        // A statement that the cache has declined is planned as if there were no cache.
        let declined = matches!(cached.as_deref(), Some(PlanCacheEntry::Declined));
        if declined {
            self.metrics()
                .plan_cache
                .with_label_values(&["declined"])
                .inc();
        }
        let plan_cache_key = plan_cache_key.filter(|_| !declined);
        let cached = cached.filter(|_| !declined);

        // The limit and the offset of a statement that is planned without its parameter values.
        let mut parameterized_finishing = None;
        // Whether such planning was tried and is not possible for this statement.
        let mut declined_now = false;
        let (planned, explain_analyze) = match cached.as_deref() {
            // Only plain SELECTs are cached.
            Some(PlanCacheEntry::FastPath { planned, .. }) => (Arc::clone(planned), false),
            Some(PlanCacheEntry::Local {
                planned, finishing, ..
            }) => {
                parameterized_finishing = Some(finishing.clone());
                (Arc::clone(planned), false)
            }
            Some(PlanCacheEntry::Declined) | None => {
                // (`resolved_ids` should be derivable from `stmt`. If `stmt` is later transformed
                // to remove/add IDs, then `resolved_ids` should be updated to also remove/add
                // those IDs.)
                let (stmt, resolved_ids) = mz_sql::names::resolve(&conn_catalog, (*stmt).clone())?;

                // EXPLAIN ANALYZE lowers to a SELECT over introspection, but diagnostics
                // must remain available when query policies reject ordinary SELECTs.
                let explain_analyze = matches!(
                    stmt,
                    Statement::ExplainAnalyzeObject(_) | Statement::ExplainAnalyzeCluster(_)
                );
                let pcx = session.pcx();
                // A statement with parameters that may go into the cache is planned without
                // their values. A SQL `EXECUTE` whose argument needs a cast is not.
                let with_parameters = if plan_cache_key.is_some()
                    && !params.expected_types.is_empty()
                    && params.execute_types == params.expected_types
                {
                    let planned = mz_sql::plan::plan_select_with_parameters(
                        Some(pcx),
                        &conn_catalog,
                        stmt.clone(),
                        &params.expected_types,
                        &resolved_ids,
                    )?;
                    declined_now = planned.is_none();
                    planned
                } else {
                    None
                };
                let (plan, sql_impl_ids) = match with_parameters {
                    Some((plan, finishing, sql_impl_ids)) => {
                        parameterized_finishing = Some(finishing);
                        (plan, sql_impl_ids)
                    }
                    None => {
                        mz_sql::plan::plan(Some(pcx), &conn_catalog, stmt, &params, &resolved_ids)?
                    }
                };
                let planned = PlannedStatement {
                    plan,
                    resolved_ids,
                    sql_impl_ids,
                };
                (Arc::new(planned), explain_analyze)
            }
        };
        let PlannedStatement {
            plan,
            resolved_ids,
            sql_impl_ids,
        } = &*planned;
        let explained_plan;
        let plan = match &explain_execute {
            Some(explain) => {
                explained_plan = explain.explain_plan(plan)?;
                &explained_plan
            }
            None => plan,
        };

        /// What do we do with the result of the select?
        enum QueryPlan<'a> {
            Select(&'a SelectPlan),
            CopyTo(&'a SelectPlan, CopyToContext),
            Subscribe(&'a SubscribePlan),
            ExplainTimestamp(&'a plan::ExplainTimestampPlan),
        }

        impl QueryPlan<'_> {
            /// Whether statement logging records the timestamp the statement executes at as
            /// soon as it is determined. EXPLAIN only determines a timestamp, and COPY TO does
            /// not log one.
            fn logs_execution_timestamp(&self, explain_ctx: &ExplainContext) -> bool {
                let executes = match explain_ctx {
                    ExplainContext::None | ExplainContext::PlanInsightsNotice(_) => true,
                    ExplainContext::Plan(_)
                    | ExplainContext::Pushdown
                    | ExplainContext::Timestamp => false,
                };
                executes
                    && match self {
                        QueryPlan::Select(_) | QueryPlan::Subscribe(_) => true,
                        QueryPlan::CopyTo(..) | QueryPlan::ExplainTimestamp(_) => false,
                    }
            }
        }

        /// A [`QueryPlan`] that goes on to be optimized.
        enum OptimizerInput<'a> {
            Select(&'a SelectPlan),
            CopyTo(&'a SelectPlan, CopyToContext),
            Subscribe(&'a SubscribePlan),
        }

        let (query_plan, explain_ctx) = match &plan {
            Plan::Select(select_plan) => {
                let explain_ctx = if session.vars().emit_plan_insights_notice() {
                    let optimizer_trace = OptimizerTrace::new(ExplainStage::PlanInsights.paths());
                    ExplainContext::PlanInsightsNotice(optimizer_trace)
                } else {
                    ExplainContext::None
                };
                (QueryPlan::Select(select_plan), explain_ctx)
            }
            Plan::ShowColumns(show_columns_plan) => {
                // ShowColumns wraps a SelectPlan, extract it and proceed as normal.
                (
                    QueryPlan::Select(&show_columns_plan.select_plan),
                    ExplainContext::None,
                )
            }
            Plan::ExplainPlan(plan::ExplainPlanPlan {
                stage,
                format,
                config,
                explainee: Explainee::Statement(ExplaineeStatement::Select { broken, plan, desc }),
            }) => {
                // Create OptimizerTrace to collect optimizer plans
                let optimizer_trace = OptimizerTrace::new(stage.paths());
                let explain_ctx = ExplainContext::Plan(ExplainPlanContext {
                    broken: *broken,
                    config: config.clone(),
                    format: *format,
                    stage: *stage,
                    replan: None,
                    desc: Some(desc.clone()),
                    optimizer_trace,
                });
                (QueryPlan::Select(plan), explain_ctx)
            }
            // COPY TO S3
            Plan::CopyTo(plan::CopyToPlan {
                select_plan,
                desc,
                to,
                connection,
                connection_id,
                format,
                max_file_size,
            }) => {
                let uri = eval_copy_to_uri(to.clone(), session, catalog.state())?;

                // (output_batch_count will be set later)
                let copy_to_ctx = CopyToContext {
                    desc: desc.clone(),
                    uri,
                    connection: connection.clone(),
                    connection_id: *connection_id,
                    format: format.clone(),
                    max_file_size: *max_file_size,
                    output_batch_count: None,
                };

                (
                    QueryPlan::CopyTo(select_plan, copy_to_ctx),
                    ExplainContext::None,
                )
            }
            Plan::ExplainPushdown(plan::ExplainPushdownPlan { explainee }) => {
                // Only handle EXPLAIN FILTER PUSHDOWN for SELECT statements
                match explainee {
                    plan::Explainee::Statement(plan::ExplaineeStatement::Select {
                        broken: false,
                        plan,
                        desc: _,
                    }) => {
                        let explain_ctx = ExplainContext::Pushdown;
                        (QueryPlan::Select(plan), explain_ctx)
                    }
                    _ => {
                        // This shouldn't happen because we already checked for this at the AST
                        // level before calling `try_peek_inner`. The logging takeover
                        // has already happened, so falling back to the coordinator would count
                        // the statement twice. Report the inconsistency instead.
                        soft_panic_or_log!(
                            "unexpected EXPLAIN FILTER PUSHDOWN plan kind in frontend peek sequencing: {:?}",
                            explainee
                        );
                        return Err(AdapterError::Internal(
                            "unexpected EXPLAIN FILTER PUSHDOWN plan kind in frontend peek sequencing"
                                .into(),
                        ));
                    }
                }
            }
            Plan::SideEffectingFunc(sef_plan) => {
                // Look up the target connection's authenticated role, so that
                // check_plan can perform RBAC for side-effecting functions.
                //
                // The RBAC check reflects the state at this point in time. A
                // concurrent change to the issuer's role membership does not
                // affect the already in-flight execution, similarly to how
                // privilege changes don't affect other kinds of in-flight
                // statements.
                let target_conn = match sef_plan {
                    SideEffectingFunc::PgCancelBackend {
                        connection_id: Some(connection_id),
                    } => {
                        self.call_coordinator(|tx| Command::LookupConnection {
                            connection_id: *connection_id,
                            tx,
                        })
                        .await?
                    }
                    SideEffectingFunc::PgCancelBackend {
                        connection_id: None,
                    } => None,
                };
                let target_conn_role = target_conn.as_ref().map(|(_, role)| *role);

                rbac::check_plan(
                    &conn_catalog,
                    target_conn_role,
                    session,
                    plan,
                    None,
                    resolved_ids,
                    sql_impl_ids,
                )?;

                // RBAC passed. Delegate execution to the Coordinator.
                cancel_safety.delegate_side_effect();
                let response = self
                    .call_coordinator(|tx| Command::ExecuteSideEffectingFunc {
                        plan: sef_plan.clone(),
                        conn_id: session.conn_id().clone(),
                        tx,
                    })
                    .await??;

                // We held the target's `ConnectionId` handle from the RBAC
                // check until the Coordinator executed the function, which
                // prevented the raw connection ID from being reused by a new
                // connection. So the connection the Coordinator acted on (if
                // it found one) is the one whose role we checked above.
                drop(target_conn);

                return Ok(Some(response));
            }
            Plan::Subscribe(subscribe) => (QueryPlan::Subscribe(subscribe), ExplainContext::None),
            Plan::ExplainTimestamp(explain_timestamp_plan) => {
                if explain_timestamp_plan.format == ExplainFormat::Dot {
                    return Err(AdapterError::Unsupported("EXPLAIN TIMESTAMP AS DOT"));
                }
                (
                    QueryPlan::ExplainTimestamp(explain_timestamp_plan),
                    ExplainContext::Timestamp,
                )
            }
            Plan::ExplainPlan(plan::ExplainPlanPlan {
                explainee: Explainee::Statement(ExplaineeStatement::Prepare { .. }),
                ..
            }) => {
                return self
                    .explain_prepare(session, &catalog, &stmt, plan, resolved_ids, sql_impl_ids)
                    .await
                    .map(Some);
            }
            Plan::ExplainPlan(plan::ExplainPlanPlan {
                stage,
                format,
                config,
                explainee: Explainee::Statement(ExplaineeStatement::Subscribe { broken, plan }),
            }) => {
                let desc = match &plan.from {
                    SubscribeFrom::Id(_) => None,
                    SubscribeFrom::Query { desc, .. } => Some(desc.clone()),
                };
                let explain_ctx = ExplainContext::Plan(ExplainPlanContext {
                    broken: *broken,
                    config: config.clone(),
                    format: *format,
                    stage: *stage,
                    replan: None,
                    desc,
                    optimizer_trace: OptimizerTrace::new(stage.paths()),
                });
                (QueryPlan::Subscribe(plan), explain_ctx)
            }
            Plan::CreateConnection(_)
            | Plan::CreateDatabase(_)
            | Plan::CreateSchema(_)
            | Plan::CreateRole(_)
            | Plan::CreateCluster(_)
            | Plan::CreateClusterReplica(_)
            | Plan::CreateSource(_)
            | Plan::CreateSources(_)
            | Plan::CreateSecret(_)
            | Plan::CreateSink(_)
            | Plan::CreateTable(_)
            | Plan::CreateView(_)
            | Plan::CreateMaterializedView(_)
            | Plan::CreateNetworkPolicy(_)
            | Plan::CreateQueryPolicy(_)
            | Plan::CreateIndex(_)
            | Plan::CreateMetricSink(_)
            | Plan::CreateType(_)
            | Plan::Comment(_)
            | Plan::DiscardTemp
            | Plan::DiscardAll
            | Plan::DropObjects(_)
            | Plan::DropOwned(_)
            | Plan::EmptyQuery
            | Plan::ShowAllVariables
            | Plan::ShowCreate(_)
            | Plan::ShowVariable(_)
            | Plan::InspectShard(_)
            | Plan::SetVariable(_)
            | Plan::ResetVariable(_)
            | Plan::SetTransaction(_)
            | Plan::StartTransaction(_)
            | Plan::CommitTransaction(_)
            | Plan::AbortTransaction(_)
            | Plan::CopyFrom(_)
            | Plan::ExplainPlan(_)
            | Plan::ExplainSinkSchema(_)
            | Plan::Insert(_)
            | Plan::AlterCluster(_)
            | Plan::AlterClusterSwap(_)
            | Plan::AlterNoop(_)
            | Plan::AlterSetCluster(_)
            | Plan::AlterConnection(_)
            | Plan::AlterSource(_)
            | Plan::AlterClusterRename(_)
            | Plan::AlterClusterReplicaRename(_)
            | Plan::AlterItemRename(_)
            | Plan::AlterSchemaRename(_)
            | Plan::AlterSchemaSwap(_)
            | Plan::AlterSecret(_)
            | Plan::AlterSink(_)
            | Plan::AlterSystemSet(_)
            | Plan::AlterSystemReset(_)
            | Plan::AlterSystemResetAll(_)
            | Plan::AlterRole(_)
            | Plan::AlterOwner(_)
            | Plan::AlterTableAddColumn(_)
            | Plan::AlterMaterializedViewApplyReplacement(_)
            | Plan::AlterNetworkPolicy(_)
            | Plan::AlterQueryPolicy(_)
            | Plan::Declare(_)
            | Plan::Fetch(_)
            | Plan::Close(_)
            | Plan::ReadThenWrite(_)
            | Plan::Prepare(_)
            | Plan::Execute(_)
            | Plan::Deallocate(_)
            | Plan::Raise(_)
            | Plan::GrantRole(_)
            | Plan::RevokeRole(_)
            | Plan::GrantPrivileges(_)
            | Plan::RevokePrivileges(_)
            | Plan::AlterDefaultPrivileges(_)
            | Plan::ReassignOwned(_)
            | Plan::ValidateConnection(_)
            | Plan::AlterRetainHistory(_)
            | Plan::AlterSourceTimestampInterval(_) => {
                // The other `EXPLAIN` explainees and every other plan kind are excluded at the
                // AST level before calling `try_peek_inner`. The logging takeover has
                // already happened, so falling back to the coordinator would count the
                // statement twice. Report the inconsistency instead.
                soft_panic_or_log!(
                    "Unexpected plan kind in frontend peek sequencing: {:?}",
                    plan
                );
                return Err(AdapterError::Internal(
                    "unexpected plan kind in frontend peek sequencing".into(),
                ));
            }
        };

        let when = match &query_plan {
            QueryPlan::Select(s) => &s.when,
            QueryPlan::CopyTo(s, _) => &s.when,
            QueryPlan::Subscribe(s) => &s.when,
            QueryPlan::ExplainTimestamp(p) => &p.when,
        };

        // # From sequence_plan

        // We have checked the plan kind above.
        assert!(plan.allowed_in_read_only());

        let (cluster, target_cluster_id, target_cluster_name) = {
            let target_cluster = match session.transaction().cluster() {
                // Use the current transaction's cluster.
                Some(cluster_id) => TargetCluster::Transaction(cluster_id),
                // If there isn't a current cluster set for a transaction, then try to auto route.
                None => coord::catalog_serving::auto_run_on_catalog_server(
                    &conn_catalog,
                    session,
                    plan,
                ),
            };
            let cluster = catalog.resolve_target_cluster(target_cluster, session)?;
            (cluster, cluster.id, &cluster.name)
        };

        // Log cluster selection
        if let Some(logging_id) = logging.id() {
            self.log_set_cluster(logging_id, target_cluster_id, target_cluster_name.clone());
        }

        coord::catalog_serving::check_cluster_restrictions(
            target_cluster_name.as_str(),
            &conn_catalog,
            plan,
        )?;

        rbac::check_plan(
            &conn_catalog,
            // SideEffectingFunc is handled above (with its own check_plan call) and returns
            // early, so no target connection role is needed for the remaining plan types here.
            None,
            session,
            plan,
            Some(target_cluster_id),
            resolved_ids,
            sql_impl_ids,
        )?;

        if let Some(wait_future) =
            coord::appends::waiting_on_startup_appends(&*catalog, session, plan)
        {
            wait_future.await;
        }

        let (depends_on, contains_temporal) = match &query_plan {
            QueryPlan::Select(s) | QueryPlan::CopyTo(s, _) => {
                (s.source.depends_on(), s.source.contains_temporal())
            }
            QueryPlan::Subscribe(s) => (s.from.depends_on(), s.from.contains_temporal()),
            QueryPlan::ExplainTimestamp(p) => {
                // The timestamp depends on what the locally optimized query reads: folding can
                // remove dependencies that the unoptimized query has.
                let mut optimizer = optimize::view::Optimizer::new(
                    optimize::OptimizerConfig::from(catalog.system_config()),
                    None,
                );
                let raw_plan = p.raw_plan.clone();
                // HIR ⇒ MIR lowering and MIR ⇒ MIR optimization (local)
                let optimized = mz_ore::task::spawn_blocking(
                    || "optimize explain timestamp",
                    move || optimizer.catch_unwind_optimize(raw_plan),
                )
                .await?;
                (optimized.depends_on(), optimized.contains_temporal())
            }
        };

        let max_query_result_size = Some(session.vars().max_query_result_size());

        let compute_instance_snapshot =
            ComputeInstanceSnapshot::new_without_collections(cluster.id());

        let optimizer_config = optimize::OptimizerConfig::from(catalog.system_config())
            .override_from(&catalog.get_cluster(cluster.id()).config.features())
            // A cluster-scoped LaunchDarkly rule beats a manual `FEATURES` pin.
            .override_from(
                &catalog
                    .state()
                    .cluster_scoped_optimizer_overrides(cluster.id()),
            )
            .override_from(&explain_ctx);

        if cluster.replicas().next().is_none() && explain_ctx.needs_cluster() {
            return Err(AdapterError::NoClusterReplicasAvailable {
                name: cluster.name.clone(),
                is_managed: cluster.is_managed(),
            });
        }

        let (_, view_id) = self.transient_id_gen.allocate_id();
        let (_, index_id) = self.transient_id_gen.allocate_id();

        let target_replica_name = session.vars().cluster_replica();
        let mut target_replica = target_replica_name
            .map(|name| {
                cluster
                    .replica_id(name)
                    .ok_or(AdapterError::UnknownClusterReplica {
                        cluster_name: cluster.name.clone(),
                        replica_name: name.to_string(),
                    })
            })
            .transpose()?;

        let source_ids = depends_on;
        // TODO(peek-seq): validate_timeline_context can be expensive in real scenarios (not in
        // simple benchmarks), because it traverses transitive dependencies even of indexed views and
        // materialized views (also traversing their MIR plans).
        let mut timeline_context = catalog.validate_timeline_context(source_ids.iter().copied())?;
        if matches!(timeline_context, TimelineContext::TimestampIndependent) && contains_temporal {
            // If the source IDs are timestamp independent but the query contains temporal functions,
            // then the timeline context needs to be upgraded to timestamp dependent. This is
            // required because `source_ids` doesn't contain functions.
            timeline_context = TimelineContext::TimestampDependent;
        }

        if explain_ctx.checks_log_reads() {
            let notices = check_log_reads(
                &catalog,
                cluster,
                &source_ids,
                &mut target_replica,
                session.vars(),
            )?;
            session.add_notices(notices);
        }

        let isolation_level = session.vars().transaction_isolation().clone();
        let timeline = Coordinator::get_timeline(&timeline_context);
        let needs_linearized_read_ts =
            Coordinator::needs_linearized_read_ts(&isolation_level, when);

        let oracle_read_ts = match timeline {
            Some(timeline) if needs_linearized_read_ts => {
                let oracle = self.ensure_oracle(timeline).await?;
                let oracle_read_ts = oracle.read_ts().await;
                #[cfg(debug_assertions)]
                fail::fail_point!("frontend_peek_after_oracle_read");
                Some(oracle_read_ts)
            }
            Some(_) | None => None,
        };

        let vars = session.vars();
        let real_time_recency_ts: Option<Timestamp> = if vars.real_time_recency()
            && vars.transaction_isolation() == &IsolationLevel::StrictSerializable
            && !session.contains_read_timestamp()
        {
            // Only call the coordinator when we actually need real-time recency
            self.call_coordinator(|tx| Command::DetermineRealTimeRecentTimestamp {
                source_ids: source_ids.clone(),
                real_time_recency_timeout: *vars.real_time_recency_timeout(),
                tx,
            })
            .await??
        } else {
            None
        };

        let dataflow_builder =
            DataflowBuilder::new(catalog.state(), compute_instance_snapshot.clone());
        let input_id_bundle = dataflow_builder.sufficient_collections(source_ids.clone());

        // Warning: This will be false for AS OF queries, even if we are otherwise inside a
        // multi-statement transaction. (It's also false for FreshestTableWrite, which is currently
        // only read-then-write queries, which can't be part of multi-statement transactions, so
        // FreshestTableWrite doesn't matter.)
        //
        // TODO(peek-seq): It's not totally clear to me what the intended semantics are for AS OF
        // queries inside a transaction: We clearly can't use the transaction timestamp, and we don't
        // do timedomain validation for AS OF queries, which seems natural. But I'm thinking that it
        // would be the cleanest to just simply disallow AS OF queries inside transactions.
        let in_immediate_multi_stmt_txn = session.transaction().in_immediate_multi_stmt_txn(when)
            && !matches!(query_plan, QueryPlan::Subscribe { .. });

        // Fetch or generate a timestamp for this query and fetch or acquire read holds.
        let (determination, read_holds) = match session.get_transaction_timestamp_determination() {
            // Use the transaction's timestamp if it exists and this isn't an AS OF query.
            // (`in_immediate_multi_stmt_txn` is false for AS OF queries.)
            Some(
                determination @ TimestampDetermination {
                    timestamp_context: TimestampContext::TimelineTimestamp { .. },
                    ..
                },
            ) if in_immediate_multi_stmt_txn => {
                // This is a subsequent (non-AS OF, non-constant) query in a multi-statement
                // transaction. We now:
                // - Validate that the query only accesses collections within the transaction's
                //   timedomain (which we know from the stored read holds).
                // - Use the transaction's stored timestamp determination.
                // - Use the (relevant subset of the) transaction's read holds.

                let txn_read_holds_opt = self
                    .call_coordinator(|tx| Command::GetTransactionReadHoldsBundle {
                        conn_id: session.conn_id().clone(),
                        tx,
                    })
                    .await?;

                if let Some(txn_read_holds) = txn_read_holds_opt {
                    let allowed_id_bundle = txn_read_holds.id_bundle();
                    let outside = input_id_bundle.difference(&allowed_id_bundle);

                    // Queries without a timestamp and timeline can belong to any existing timedomain.
                    if determination.timestamp_context.contains_timestamp() && !outside.is_empty() {
                        let valid_names =
                            allowed_id_bundle.resolve_names(&*catalog, session.conn_id());
                        let invalid_names = outside.resolve_names(&*catalog, session.conn_id());
                        return Err(AdapterError::RelationOutsideTimeDomain {
                            relations: invalid_names,
                            names: valid_names,
                        });
                    }

                    // Extract the subset of read holds for the collections this query accesses.
                    let read_holds = txn_read_holds.subset(&input_id_bundle);

                    (determination, read_holds)
                } else {
                    // This should never happen: we're in a subsequent query of a multi-statement
                    // transaction (we have a transaction timestamp), but the coordinator has no
                    // transaction read holds stored. This indicates a bug in the transaction
                    // handling.
                    return Err(AdapterError::Internal(
                        "Missing transaction read holds for multi-statement transaction"
                            .to_string(),
                    ));
                }
            }
            _ => {
                // There is no timestamp determination yet for this transaction. Either:
                // - We are not in a multi-statement transaction.
                // - This is the first (non-AS OF) query in a multi-statement transaction.
                // - This is an AS OF query.
                // - This is a constant query (`TimestampContext::NoTimestamp`).

                let timedomain_bundle;
                let determine_bundle = if in_immediate_multi_stmt_txn {
                    // This is the first (non-AS OF) query in a multi-statement transaction.
                    // Determine a timestamp that will be valid for anything in any schema
                    // referenced by the first query.
                    timedomain_bundle = timedomain_for(
                        &*catalog,
                        &dataflow_builder,
                        &source_ids,
                        &timeline_context,
                        session.conn_id(),
                        target_cluster_id,
                    )?;
                    &timedomain_bundle
                } else {
                    // Simply use the inputs of the current query.
                    &input_id_bundle
                };
                let (determination, read_holds) = self
                    .determine_timestamp(
                        session,
                        determine_bundle,
                        when,
                        target_cluster_id,
                        &timeline_context,
                        oracle_read_ts,
                        real_time_recency_ts,
                    )
                    .await?;

                // If this query pins the timestamp of a multi-statement transaction, store
                // the read holds in the coordinator, so subsequent queries can validate
                // against them. The stored holds define the transaction's timedomain, so
                // only the statement that determines the transaction timestamp may establish
                // them, over the same id bundle. A timestamp-less determination (e.g. a
                // constant query) doesn't pin the transaction timestamp, so its holds must
                // not be stored.
                if in_immediate_multi_stmt_txn
                    && determination.timestamp_context.contains_timestamp()
                {
                    session.require_coordinator_completion();
                    self.call_coordinator(|tx| Command::StoreTransactionReadHolds {
                        conn_id: session.conn_id().clone(),
                        read_holds: read_holds.clone(),
                        tx,
                    })
                    .await?;
                }

                (determination, read_holds)
            }
        };

        {
            // Assert that we have a read hold for all the collections in our `input_id_bundle`.
            for id in input_id_bundle.iter() {
                let s = read_holds.storage_holds.contains_key(&id);
                let c = read_holds
                    .compute_ids()
                    .map(|(_instance, coll)| coll)
                    .contains(&id);
                soft_assert_or_log!(
                    s || c,
                    "missing read hold for collection {} in `input_id_bundle`; (in_immediate_multi_stmt_txn: {})",
                    id,
                    in_immediate_multi_stmt_txn,
                );
            }

            // Assert that each part of the `input_id_bundle` corresponds to the right part of
            // `read_holds`.
            for id in input_id_bundle.storage_ids.iter() {
                soft_assert_or_log!(
                    read_holds.storage_holds.contains_key(id),
                    "missing storage read hold for collection {} in `input_id_bundle`; (in_immediate_multi_stmt_txn: {})",
                    id,
                    in_immediate_multi_stmt_txn,
                );
            }
            for id in input_id_bundle
                .compute_ids
                .iter()
                .flat_map(|(_instance, colls)| colls)
            {
                soft_assert_or_log!(
                    read_holds
                        .compute_ids()
                        .map(|(_instance, coll)| coll)
                        .contains(id),
                    "missing compute read hold for collection {} in `input_id_bundle`; (in_immediate_multi_stmt_txn: {})",
                    id,
                    in_immediate_multi_stmt_txn,
                );
            }
        }

        if let (Some(logging_id), Some(timestamp), true) = (
            logging.id(),
            determination.timestamp_context.timestamp(),
            query_plan.logs_execution_timestamp(&explain_ctx),
        ) {
            self.log_set_timestamp(logging_id, *timestamp);
        }

        // TODO: Checking for only `InTransaction` and not `Implied` (also `Started`?) seems
        // arbitrary and we don't recall why we did it (possibly an error!). Change this to always
        // set the transaction ops. Decide and document what our policy should be on AS OF queries.
        // Maybe they shouldn't be allowed in transactions at all because it's hard to explain
        // what's going on there. This should probably get a small design document.

        // We only track the peeks in the session if the query doesn't use AS
        // OF or we're inside an explicit transaction. The latter case is
        // necessary to support PG's `BEGIN` semantics, whose behavior can
        // depend on whether or not reads have occurred in the txn.
        let requires_linearization = (&explain_ctx).into();
        let mut transaction_determination = determination.clone();
        match &query_plan {
            QueryPlan::Subscribe { .. } => {
                if when.is_transactional() && explain_ctx.needs_cluster() {
                    session.add_transaction_ops(TransactionOps::Subscribe)?;
                }
            }
            QueryPlan::Select(..) | QueryPlan::CopyTo(..) | QueryPlan::ExplainTimestamp(..) => {
                if when.is_transactional() {
                    session.add_transaction_ops(TransactionOps::Peeks {
                        determination: transaction_determination,
                        cluster_id: target_cluster_id,
                        requires_linearization,
                    })?;
                } else if matches!(session.transaction(), &TransactionStatus::InTransaction(_)) {
                    // If the query uses AS OF, then ignore the timestamp.
                    transaction_determination.timestamp_context = TimestampContext::NoTimestamp;
                    session.add_transaction_ops(TransactionOps::Peeks {
                        determination: transaction_determination,
                        cluster_id: target_cluster_id,
                        requires_linearization,
                    })?;
                }
            }
        }

        // EXPLAIN TIMESTAMP is done once its timestamp is determined.
        let query_plan = match query_plan {
            QueryPlan::Select(select_plan) => OptimizerInput::Select(select_plan),
            QueryPlan::CopyTo(select_plan, copy_to_ctx) => {
                OptimizerInput::CopyTo(select_plan, copy_to_ctx)
            }
            QueryPlan::Subscribe(plan) => OptimizerInput::Subscribe(plan),
            QueryPlan::ExplainTimestamp(explain_timestamp_plan) => {
                // Test-only synchronization point: parks the statement before the coordinator
                // looks up the frontiers of `input_id_bundle`, so a test can drop one of its
                // collections in between.
                fail::fail_point!("explain_timestamp_before_dispatch");
                let explanation = self
                    .call_coordinator(|tx| Command::ExplainTimestamp {
                        conn_id: session.conn_id().clone(),
                        session_wall_time: session.pcx().wall_time,
                        cluster_id: target_cluster_id,
                        id_bundle: input_id_bundle.clone(),
                        determination,
                        tx,
                    })
                    .await??;
                let s = match explain_timestamp_plan.format {
                    ExplainFormat::Json => serde_json::to_string_pretty(&explanation)
                        .expect("failed to serialize explanation"),
                    // `AS DOT` is rejected before any work, when the plan is matched.
                    ExplainFormat::Text | ExplainFormat::Dot => explanation.to_string(),
                };
                let rows = vec![Row::pack_slice(&[Datum::from(s.as_str())])];
                return Ok(Some(Coordinator::send_immediate_rows(rows)));
            }
        };

        // The cached plan of a statement that has no parameters and ran as a fast path.
        let cached_fast_path = match cached.as_deref() {
            Some(PlanCacheEntry::FastPath {
                cluster_id,
                plan,
                df_meta,
                typ,
                ..
            }) if *cluster_id == target_cluster_id => {
                Some((plan.clone(), df_meta.clone(), typ.clone()))
            }
            _ => None,
        };
        // The cached local plan of a statement with parameters.
        let cached_local_plan = match cached.as_deref() {
            Some(PlanCacheEntry::Local {
                cluster_id,
                local_mir_plan,
                ..
            }) if *cluster_id == target_cluster_id => Some(Arc::clone(local_mir_plan)),
            _ => None,
        };
        let plan_cache_hit = cached_fast_path.is_some() || cached_local_plan.is_some();
        let lookup_templates = PLAN_CACHE_LOOKUP_TEMPLATES.get(catalog.system_config().dyncfgs());
        // The plan of a statement with parameters whose cached lookup template these values fit.
        let cached_fast_path = match (cached_fast_path, cached.as_deref()) {
            (Some(cached_fast_path), _) => Some(cached_fast_path),
            (
                None,
                Some(PlanCacheEntry::Local {
                    cluster_id,
                    lookup: Some(lookup),
                    ..
                }),
            ) if lookup_templates && *cluster_id == target_cluster_id => {
                lookup.instantiate_plan(&params)?
            }
            _ => None,
        };
        let served_by_template = cached_fast_path.is_some()
            && matches!(cached.as_deref(), Some(PlanCacheEntry::Local { .. }));
        if let Some(explain) = &explain_execute
            && plan_cache_hit
        {
            explain.check_stage_on_hit(cached_fast_path.is_some())?;
        }

        /// What the optimizer of a `SELECT` starts from.
        enum LocalPlanInput {
            /// The HIR, which contains the parameter values.
            Hir,
            /// The HIR with the statement's parameters left in, the cached local plan if there
            /// is one, and the values to put in.
            Parameterized {
                cached: Option<Arc<optimize::peek::LocalMirPlan>>,
                params: Params,
            },
        }
        let local_plan_input = match &parameterized_finishing {
            Some(_) => LocalPlanInput::Parameterized {
                cached: cached_local_plan,
                params: params.clone(),
            },
            None => LocalPlanInput::Hir,
        };
        let serve_slow_path = PLAN_CACHE_SERVE_SLOW_PATH.get(catalog.system_config().dyncfgs());
        // The finishing of a statement with parameters, with this execution's values.
        let bound_finishing = match (&parameterized_finishing, &query_plan) {
            (Some(finishing), OptimizerInput::Select(select_plan)) => {
                let (limit, offset) = mz_sql::plan::bind_finishing(
                    Some(session.pcx()),
                    &catalog.for_session(session),
                    finishing,
                    &params,
                )?;
                Some(RowSetFinishing {
                    limit,
                    offset,
                    ..select_plan.finishing.clone()
                })
            }
            _ => None,
        };

        let optimization_result =
            'optimization: {
                if let (Some((plan, df_meta, typ)), OptimizerInput::Select(select_plan)) =
                    (cached_fast_path, &query_plan)
                {
                    if let ExplainContext::Plan(explain_ctx) = explain_ctx {
                        let optimizer = optimize::peek::Optimizer::new(
                            Arc::clone(&catalog),
                            compute_instance_snapshot,
                            select_plan.finishing.clone(),
                            view_id,
                            index_id,
                            optimizer_config,
                            self.optimizer_metrics.clone(),
                        );
                        break 'optimization explain_prepared::explain_cached_final_plan(
                            optimizer,
                            explain_ctx,
                            &select_plan.source,
                            &plan,
                            df_meta,
                            &typ,
                        );
                    }
                    break 'optimization Execution::Peek {
                        local_mir_plan: None,
                        lookup_template: None,
                        plan_cache_declined: false,
                        global_lir_plan: optimize::peek::GlobalLirPlan::from_fast_path(
                            plan, df_meta, typ,
                        ),
                        optimization_finished_at: (catalog.config().now)(),
                        plan_insights_optimizer_trace: None,
                        finishing: bound_finishing.unwrap_or_else(|| select_plan.finishing.clone()),
                        copy_to: select_plan.copy_to.clone(),
                        insights_ctx: None,
                    };
                }

                let stats = statistics_oracle(
                    session,
                    &source_ids,
                    &determination.timestamp_context.antichain(),
                    true,
                    catalog.system_config(),
                    &*self.storage_collections,
                )
                .await
                .unwrap_or_else(|_| Box::new(EmptyStatisticsOracle));

                // Generate data structures that can be moved to another task where we will perform possibly
                // expensive optimizations.
                let timestamp_context = determination.timestamp_context.clone();
                let subscribe_as_of = determination.subscribe_as_of();
                let session_meta = session.meta();
                let now = catalog.config().now.clone();
                let target_cluster_name = target_cluster_name.clone();
                let needs_plan_insights = explain_ctx.needs_plan_insights();
                let determination_for_pushdown = if matches!(explain_ctx, ExplainContext::Pushdown)
                {
                    // This is a hairy data structure, so avoid this clone if we are not in
                    // EXPLAIN FILTER PUSHDOWN.
                    Some(determination.clone())
                } else {
                    None
                };

                let span = Span::current();

                // Prepare data for plan insights if needed
                let catalog_for_insights = if needs_plan_insights {
                    Some(Arc::clone(&catalog))
                } else {
                    None
                };
                let mut compute_instances = BTreeMap::new();
                if needs_plan_insights {
                    for user_cluster in catalog.user_clusters() {
                        let snapshot =
                            ComputeInstanceSnapshot::new_without_collections(user_cluster.id);
                        compute_instances.insert(user_cluster.name.clone(), snapshot);
                    }
                }

                let source_ids_for_closure = source_ids.clone();

                let optimization_future: JoinHandle<Result<_, AdapterError>> =
                    match query_plan {
                        OptimizerInput::CopyTo(select_plan, mut copy_to_ctx) => {
                            let raw_expr = select_plan.source.clone();

                            // COPY TO path: calculate output_batch_count and create copy_to optimizer
                            let worker_counts = cluster.replicas().map(|r| {
                                let loc = &r.config.location;
                                loc.workers().unwrap_or_else(|| loc.num_processes())
                            });
                            let max_worker_count = match worker_counts.max() {
                                Some(count) => u64::cast_from(count),
                                None => {
                                    return Err(AdapterError::NoClusterReplicasAvailable {
                                        name: cluster.name.clone(),
                                        is_managed: cluster.is_managed(),
                                    });
                                }
                            };
                            copy_to_ctx.output_batch_count = Some(max_worker_count);

                            let mut optimizer = optimize::copy_to::Optimizer::new(
                                Arc::clone(&catalog),
                                compute_instance_snapshot,
                                view_id,
                                copy_to_ctx,
                                optimizer_config,
                                self.optimizer_metrics.clone(),
                            );

                            mz_ore::task::spawn_blocking(
                                || "optimize copy-to",
                                move || {
                                    span.in_scope(|| {
                                        let _dispatch_guard = explain_ctx.dispatch_guard();

                                        // COPY TO path: HIR ⇒ local MIR ⇒ resolve ⇒ global LIR.
                                        let global_lir_plan = optimize::optimize_oneshot(
                                            &mut optimizer,
                                            raw_expr.clone(),
                                            |local_mir_plan| {
                                                local_mir_plan.resolve(
                                                    timestamp_context.clone(),
                                                    &session_meta,
                                                    stats,
                                                )
                                            },
                                        )?;
                                        Ok(Execution::CopyToS3 {
                                            global_lir_plan,
                                            source_ids: source_ids_for_closure,
                                        })
                                    })
                                },
                            )
                        }
                        OptimizerInput::Select(select_plan) => {
                            let mut select_plan = select_plan.clone();
                            if let Some(finishing) = bound_finishing {
                                select_plan.finishing = finishing;
                            }
                            let raw_expr = select_plan.source.clone();

                            // SELECT/EXPLAIN path: create peek optimizer
                            let mut optimizer = optimize::peek::Optimizer::new(
                                Arc::clone(&catalog),
                                compute_instance_snapshot,
                                select_plan.finishing.clone(),
                                view_id,
                                index_id,
                                optimizer_config,
                                self.optimizer_metrics.clone(),
                            );

                            mz_ore::task::spawn_blocking(
                                || "optimize peek",
                                move || {
                                    fail::fail_point!("peek_before_optimize");
                                    span.in_scope(|| {
                            let _dispatch_guard = explain_ctx.dispatch_guard();

                            // SELECT/EXPLAIN path: HIR ⇒ local MIR ⇒ resolve ⇒
                            // global LIR. We capture the result (rather than
                            // propagating with `?`) so that a failure can still be
                            // routed to `EXPLAIN BROKEN` below.
                            let mut new_local_plan = None;
                            let mut new_lookup_template = None;
                            let mut plan_cache_declined = false;
                            if let (
                                ExplainContext::Plan(_),
                                LocalPlanInput::Parameterized {
                                    cached: Some(cached),
                                    ..
                                },
                            ) = (&explain_ctx, &local_plan_input)
                            {
                                // An EXPLAIN shows the cached plans that the execution uses.
                                optimizer.trace_cached_plans(&raw_expr, Some(&**cached), None);
                            }
                            let global_lir_plan_result = match local_plan_input {
                                LocalPlanInput::Hir => optimize::optimize_oneshot(
                                    &mut optimizer,
                                    raw_expr.clone(),
                                    |local_mir_plan| {
                                        local_mir_plan.resolve(
                                            timestamp_context.clone(),
                                            &session_meta,
                                            stats,
                                        )
                                    },
                                ),
                                LocalPlanInput::Parameterized { cached, params } => optimizer
                                    .optimize_with_parameters(
                                        &raw_expr,
                                        cached.as_deref(),
                                        &params,
                                        serve_slow_path,
                                        lookup_templates,
                                        // The session setting that asks for statistics makes the
                                        // execution bypass the plan cache.
                                        |local_mir_plan| {
                                            local_mir_plan.resolve(
                                                timestamp_context.clone(),
                                                &session_meta,
                                                Box::new(EmptyStatisticsOracle),
                                            )
                                        },
                                    )
                                    .map(|optimized| {
                                        new_local_plan = optimized.new_local_mir_plan;
                                        new_lookup_template = optimized.new_lookup_template;
                                        plan_cache_declined = optimized.declined;
                                        optimized.global_lir_plan
                                    }),
                            }
                            .map_err(AdapterError::from);
                            let optimization_finished_at = now();

                            let create_insights_ctx =
                                |optimizer: &optimize::peek::Optimizer,
                                 is_notice: bool|
                                 -> Option<Box<PlanInsightsContext>> {
                                    if !needs_plan_insights {
                                        return None;
                                    }

                                    let catalog = catalog_for_insights.as_ref()?;

                                    let enable_re_optimize = if needs_plan_insights {
                                        // Disable any plan insights that use the optimizer if we only want the
                                        // notice and plan optimization took longer than the threshold. This is
                                        // to prevent a situation where optimizing takes a while and there are
                                        // lots of clusters, which would delay peek execution by the product of
                                        // those.
                                        //
                                        // (This heuristic doesn't work well, see #9492.)
                                        let dyncfgs = catalog.system_config().dyncfgs();
                                        let opt_limit = mz_adapter_types::dyncfgs
                                        ::PLAN_INSIGHTS_NOTICE_FAST_PATH_CLUSTERS_OPTIMIZE_DURATION
                                            .get(dyncfgs);
                                        !(is_notice && optimizer.duration() > opt_limit)
                                    } else {
                                        false
                                    };

                                    Some(Box::new(PlanInsightsContext {
                                        stmt: select_plan
                                            .select
                                            .as_deref()
                                            .map(Clone::clone)
                                            .map(Statement::Select),
                                        raw_expr: raw_expr.clone(),
                                        catalog: Arc::clone(catalog),
                                        compute_instances,
                                        target_instance: target_cluster_name,
                                        metrics: optimizer.metrics().clone(),
                                        finishing: optimizer.finishing().clone(),
                                        optimizer_config: optimizer.config().clone(),
                                        session: session_meta,
                                        timestamp_context,
                                        view_id: optimizer.select_id(),
                                        index_id: optimizer.index_id(),
                                        enable_re_optimize,
                                    }))
                                };

                            let global_lir_plan = match global_lir_plan_result {
                                Ok(plan) => plan,
                                Err(err) => {
                                    let result = if let ExplainContext::Plan(explain_ctx) =
                                        explain_ctx
                                        && explain_ctx.broken
                                    {
                                        // EXPLAIN BROKEN: log error and continue with defaults
                                        tracing::error!(
                                            "error while handling EXPLAIN statement: {}",
                                            err
                                        );
                                        Ok(Execution::ExplainPlan {
                                            df_meta: Default::default(),
                                            explain_ctx,
                                            optimizer,
                                            insights_ctx: None,
                                            facts: Default::default(),
                                        })
                                    } else {
                                        Err(err)
                                    };
                                    return result;
                                }
                            };

                            match explain_ctx {
                                // EXPLAIN TIMESTAMP is done before optimization.
                                ExplainContext::Timestamp => {
                                    soft_panic_or_log!(
                                        "EXPLAIN TIMESTAMP reached peek optimization"
                                    );
                                    Err(AdapterError::Internal(
                                        "EXPLAIN TIMESTAMP reached peek optimization".into(),
                                    ))
                                }
                                ExplainContext::Plan(explain_ctx) => {
                                    let (peek_plan, df_meta, _) = global_lir_plan.unapply();
                                    let insights_ctx = create_insights_ctx(&optimizer, false);
                                    Ok(Execution::ExplainPlan {
                                        df_meta,
                                        explain_ctx,
                                        optimizer,
                                        insights_ctx,
                                        facts: explain_prepared::OptimizationFacts {
                                            declined: plan_cache_declined,
                                            made_local_plan: new_local_plan.is_some(),
                                            fast_path: matches!(peek_plan, PeekPlan::FastPath(_)),
                                        },
                                    })
                                }
                                ExplainContext::None => Ok(Execution::Peek {
                                    local_mir_plan: new_local_plan,
                                    lookup_template: new_lookup_template,
                                    plan_cache_declined,
                                    global_lir_plan,
                                    optimization_finished_at,
                                    plan_insights_optimizer_trace: None,
                                    finishing: select_plan.finishing,
                                    copy_to: select_plan.copy_to,
                                    insights_ctx: None,
                                }),
                                ExplainContext::PlanInsightsNotice(optimizer_trace) => {
                                    let insights_ctx = create_insights_ctx(&optimizer, true);
                                    Ok(Execution::Peek {
                                        local_mir_plan: None,
                                        lookup_template: None,
                                        plan_cache_declined: false,
                                        global_lir_plan,
                                        optimization_finished_at,
                                        plan_insights_optimizer_trace: Some(optimizer_trace),
                                        finishing: select_plan.finishing,
                                        copy_to: select_plan.copy_to,
                                        insights_ctx,
                                    })
                                }
                                ExplainContext::Pushdown => {
                                    let (plan, _, _) = global_lir_plan.unapply();
                                    let imports = match plan {
                                        PeekPlan::SlowPath(plan) => plan
                                            .desc
                                            .source_imports
                                            .into_iter()
                                            .filter_map(|(id, import)| {
                                                import
                                                    .desc
                                                    .arguments
                                                    .operators
                                                    .map(|plan| (id, plan))
                                            })
                                            .collect(),
                                        PeekPlan::FastPath(_) => {
                                            std::collections::BTreeMap::default()
                                        }
                                    };
                                    Ok(Execution::ExplainPushdown {
                                        imports,
                                        determination: determination_for_pushdown
                                            .expect("it's present for the ExplainPushdown case"),
                                    })
                                }
                            }
                        })
                                },
                            )
                        }
                        OptimizerInput::Subscribe(plan) => {
                            let plan = plan.clone();
                            let catalog: Arc<Catalog> = Arc::clone(&catalog);
                            let debug_name = format!("subscribe-{}", index_id);
                            let mut optimizer = optimize::subscribe::Optimizer::new(
                                catalog,
                                compute_instance_snapshot.clone(),
                                view_id,
                                index_id,
                                plan.with_snapshot,
                                plan.up_to,
                                debug_name,
                                optimizer_config,
                                self.optimizer_metrics.clone(),
                            );
                            mz_ore::task::spawn_blocking(
                                || "optimize subscribe",
                                move || {
                                    span.in_scope(|| {
                            let _dispatch_guard = explain_ctx.dispatch_guard();

                            let global_mir_plan = optimizer.catch_unwind_optimize(plan.clone())?;
                            let as_of = subscribe_as_of;

                            if let Some(up_to) = optimizer.up_to() {
                                if as_of > up_to {
                                    return Err(AdapterError::AbsurdSubscribeBounds {
                                        as_of,
                                        up_to,
                                    });
                                }
                            }
                            let local_mir_plan =
                                global_mir_plan.resolve(Antichain::from_elem(as_of));

                            let global_lir_plan = optimizer.catch_unwind_optimize(local_mir_plan);
                            if let ExplainContext::Plan(explain_ctx) = explain_ctx {
                                let df_meta = match global_lir_plan {
                                    Ok(global_lir_plan) => global_lir_plan.unapply().1,
                                    // EXPLAIN BROKEN: log the error and continue with defaults.
                                    Err(err) if explain_ctx.broken => {
                                        tracing::error!(
                                            "error while handling EXPLAIN statement: {}",
                                            err
                                        );
                                        Default::default()
                                    }
                                    Err(err) => return Err(err.into()),
                                };
                                return Ok(Execution::ExplainSubscribe {
                                    df_meta,
                                    explain_ctx,
                                    sink_id: optimizer.sink_id(),
                                    cluster_id: optimizer.cluster_id(),
                                    features: optimizer.config().features.clone(),
                                    equal_bounds: optimizer.up_to().filter(|up_to| *up_to == as_of),
                                });
                            }
                            let global_lir_plan = global_lir_plan?;
                            let optimization_finished_at = now();

                            let (df_desc, df_meta) = global_lir_plan.unapply();
                            Ok(Execution::Subscribe {
                                subscribe_plan: plan,
                                df_desc,
                                df_meta,
                                optimization_finished_at,
                            })
                        })
                                },
                            )
                        }
                    };

                let mut optimization_timeout = *session.vars().statement_timeout();
                // Timeout of 0 is equivalent to "off", meaning we will wait "forever."
                if optimization_timeout == Duration::ZERO {
                    optimization_timeout = Duration::MAX;
                }
                // Note: spawn_blocking tasks cannot be cancelled, so on timeout, or when the caller drops
                // this future because the client canceled or went away, we stop waiting but the
                // optimization task continues running in the background until completion. See
                // https://github.com/MaterializeInc/database-issues/issues/8644 for properly cancelling
                // optimizer runs.
                let optimization_wait =
                    tokio::time::timeout(optimization_timeout, optimization_future).await;
                match optimization_wait {
                    Ok(Ok(result)) => result,
                    Ok(Err(AdapterError::Optimizer(err))) => {
                        return Err(AdapterError::Internal(format!(
                            "internal error in optimizer: {}",
                            err
                        )));
                    }
                    Ok(Err(err)) => {
                        return Err(err);
                    }
                    Err(_elapsed) => {
                        warn!("optimize peek timed out after {:?}", optimization_timeout);
                        return Err(AdapterError::StatementTimeout);
                    }
                }
            };

        // Log optimization finished
        if let Some(logging_id) = logging.id() {
            self.log_lifecycle_event(logging_id, StatementLifecycleEvent::OptimizationFinished);
        }

        // Assert that read holds are correct for the execution plan
        Self::assert_read_holds_correct(
            &read_holds,
            &optimization_result,
            &determination,
            target_cluster_id,
            in_immediate_multi_stmt_txn,
        );

        // Handle the optimization result: either generate EXPLAIN output or continue with execution
        match optimization_result {
            Execution::ExplainPlan {
                df_meta,
                explain_ctx,
                optimizer,
                insights_ctx,
                facts,
            } => {
                let mut rows = explain_plan_inner(
                    session,
                    &catalog,
                    df_meta,
                    explain_ctx,
                    optimizer,
                    insights_ctx,
                )
                .await?;
                if let Some(explain) = &explain_execute {
                    // What the execution would do with the cache, decided as in the
                    // `Execution::Peek` arm below.
                    let uncacheable = final_plan_uncacheable(
                        &planned.plan,
                        facts.fast_path,
                        &params.expected_types,
                    );
                    let update = PlanCacheUpdate::decide(
                        declined_now || facts.declined,
                        cached.is_some(),
                        parameterized_finishing.is_some() && facts.made_local_plan,
                        uncacheable.is_none(),
                    );
                    let line = explain_prepared::plan_cache_line_for_execute(
                        plan_cache_bypass,
                        declined,
                        cached.as_deref(),
                        plan_cache_hit,
                        update,
                        uncacheable,
                    );
                    rows = explain.footer(rows, line);
                }

                Ok(Some(ExecuteResponse::SendingRowsImmediate {
                    rows: Box::new(rows.into_row_iter()),
                }))
            }
            Execution::ExplainSubscribe {
                df_meta,
                explain_ctx,
                sink_id,
                cluster_id,
                features,
                equal_bounds,
            } => {
                if let Some(bound) = equal_bounds {
                    session.add_notice(AdapterNotice::EqualSubscribeBounds { bound });
                }
                let rows = explain_subscribe_inner(
                    session,
                    &catalog,
                    df_meta,
                    explain_ctx,
                    sink_id,
                    cluster_id,
                    &features,
                )
                .await?;

                Ok(Some(ExecuteResponse::SendingRowsImmediate {
                    rows: Box::new(rows.into_row_iter()),
                }))
            }
            Execution::ExplainPushdown {
                imports,
                determination,
            } => {
                let as_of = determination.timestamp_context.antichain();
                let mz_now = determination
                    .timestamp_context
                    .timestamp()
                    .map(|t| ResultSpec::value(Datum::MzTimestamp(*t)))
                    .unwrap_or_else(ResultSpec::value_all);

                Ok(Some(
                    coord::sequencer::explain_pushdown_future_inner(
                        session,
                        &*catalog,
                        &self.storage_collections,
                        as_of,
                        mz_now,
                        imports,
                    )
                    .await
                    .await?,
                ))
            }
            Execution::Peek {
                local_mir_plan,
                lookup_template,
                plan_cache_declined,
                global_lir_plan,
                optimization_finished_at: _optimization_finished_at,
                plan_insights_optimizer_trace,
                finishing,
                copy_to,
                insights_ctx,
            } => {
                // Continue with normal execution

                let execution_specific = global_lir_plan.is_execution_specific();
                // The typ here was generated from the HIR SQL type and simply stored in LIR.
                let (peek_plan, df_meta, typ) = global_lir_plan.unapply();

                if let Some(key) = plan_cache_key {
                    let dyncfgs = catalog.system_config().dyncfgs();
                    let update = PlanCacheUpdate::decide(
                        declined_now || plan_cache_declined,
                        cached.is_some(),
                        parameterized_finishing.is_some() && local_mir_plan.is_some(),
                        // A view that the statement reads may call an unmaterializable function,
                        // which only the optimizer sees.
                        !execution_specific
                            && final_plan_uncacheable(
                                &planned.plan,
                                matches!(peek_plan, PeekPlan::FastPath(_)),
                                &params.expected_types,
                            )
                            .is_none(),
                    );
                    let new_entry =
                        match (update, parameterized_finishing, local_mir_plan, &peek_plan) {
                            (PlanCacheUpdate::Decline, ..) => Some(PlanCacheEntry::Declined),
                            (
                                PlanCacheUpdate::StoreLocalPlan,
                                Some(finishing),
                                Some(local_mir_plan),
                                _,
                            ) => Some(PlanCacheEntry::Local {
                                planned: Arc::clone(&planned),
                                cluster_id: target_cluster_id,
                                finishing,
                                local_mir_plan: Arc::new(local_mir_plan),
                                lookup: lookup_template,
                            }),
                            (PlanCacheUpdate::StoreFinalPlan, _, _, PeekPlan::FastPath(plan)) => {
                                Some(PlanCacheEntry::FastPath {
                                    planned: Arc::clone(&planned),
                                    cluster_id: target_cluster_id,
                                    plan: plan.clone(),
                                    df_meta: df_meta.clone(),
                                    typ: typ.clone(),
                                })
                            }
                            _ => None,
                        };
                    if let Some(entry) = new_entry {
                        let capacity = PLAN_CACHE_MAX_ENTRIES.get(dyncfgs);
                        catalog.plan_cache().insert(key, entry, capacity);
                    }
                    self.metrics()
                        .plan_cache
                        .with_label_values(&[if served_by_template {
                            "template"
                        } else {
                            update.metric_label(plan_cache_hit)
                        }])
                        .inc();
                }

                if !explain_analyze {
                    crate::query_policy::check_query_policies(
                        &catalog,
                        session,
                        target_cluster_id,
                        &peek_plan,
                    )?;
                }

                // The execution that planned the statement has sent its notices.
                if !plan_cache_hit || plan_cache_declined {
                    coord::sequencer::emit_optimizer_notices(
                        &*catalog,
                        session,
                        &df_meta.optimizer_notices,
                    );
                }

                // Generate plan insights notice if needed
                if let Some(trace) = plan_insights_optimizer_trace {
                    let target_cluster = catalog.get_cluster(target_cluster_id);
                    let features = OptimizerFeatures::from(catalog.system_config())
                        .override_from(&target_cluster.config.features())
                        // A cluster-scoped LaunchDarkly rule beats a manual
                        // `FEATURES` pin.
                        .override_from(
                            &catalog
                                .state()
                                .cluster_scoped_optimizer_overrides(target_cluster_id),
                        );
                    let insights = trace
                        .into_plan_insights(
                            &features,
                            &catalog.for_session(session),
                            Some(finishing.clone()),
                            Some(target_cluster),
                            df_meta.clone(),
                            insights_ctx,
                        )
                        .await?;
                    session.add_notice(AdapterNotice::PlanInsights(insights));
                }

                let watch_set = logging.id().and_then(|logging_id| {
                    self.dependency_watch_set(
                        logging_id,
                        catalog.state(),
                        &input_id_bundle,
                        &determination,
                    )
                });

                let max_result_size = catalog.system_config().max_result_size();

                // Clone determination if we need it for emit_timestamp_notice, since it may be
                // moved into Command::ExecuteSlowPathPeek.
                let determination_for_notice = if session.vars().emit_timestamp_notice() {
                    Some(determination.clone())
                } else {
                    None
                };

                let response = match peek_plan {
                    PeekPlan::FastPath(fast_path_plan) => {
                        let row_set_finishing_seconds =
                            session.metrics().row_set_finishing_seconds().clone();

                        let peek_stash_read_batch_size_bytes =
                            mz_compute_types::dyncfgs::PEEK_RESPONSE_STASH_READ_BATCH_SIZE_BYTES
                                .get(catalog.system_config().dyncfgs());
                        let peek_stash_read_memory_budget_bytes =
                            mz_compute_types::dyncfgs::PEEK_RESPONSE_STASH_READ_MEMORY_BUDGET_BYTES
                                .get(catalog.system_config().dyncfgs());

                        self.implement_fast_path_peek_plan(
                            fast_path_plan,
                            determination.timestamp_context.timestamp_or_default(),
                            finishing,
                            target_cluster_id,
                            target_replica,
                            typ,
                            max_result_size,
                            max_query_result_size,
                            row_set_finishing_seconds,
                            read_holds,
                            peek_stash_read_batch_size_bytes,
                            peek_stash_read_memory_budget_bytes,
                            session.conn_id().clone(),
                            source_ids,
                            watch_set,
                            logging,
                            Arc::clone(&catalog),
                            cancellation_epoch,
                        )
                        .await?
                    }
                    PeekPlan::SlowPath(dataflow_plan) => {
                        session.require_coordinator_completion();
                        if let Some(logging_id) = logging.id() {
                            self.log_set_transient_index_id(logging_id, dataflow_plan.id);
                        }

                        let peek = self
                            .register_peek(
                                target_cluster_id,
                                source_ids,
                                Arc::clone(&catalog),
                                cancellation_epoch,
                                logging,
                                false,
                            )
                            .await?;

                        let response = self
                            .call_coordinator(|tx| Command::ExecuteSlowPathPeek {
                                peek,
                                dataflow_plan: Box::new(dataflow_plan),
                                determination,
                                finishing,
                                compute_instance: target_cluster_id,
                                target_replica,
                                intermediate_result_type: typ,
                                conn_id: session.conn_id().clone(),
                                max_result_size,
                                max_query_result_size,
                                watch_set,
                                tx,
                            })
                            .await??;
                        response
                    }
                };

                // Add timestamp notice if emit_timestamp_notice is enabled
                if let Some(determination) = determination_for_notice {
                    self.add_timestamp_notice(
                        session,
                        target_cluster_id,
                        input_id_bundle.clone(),
                        determination,
                    )
                    .await?;
                }

                Ok(Some(match copy_to {
                    None => response,
                    // COPY TO STDOUT
                    Some(format) => ExecuteResponse::CopyTo {
                        format,
                        resp: Box::new(response),
                    },
                }))
            }
            Execution::Subscribe {
                subscribe_plan,
                df_desc,
                df_meta,
                optimization_finished_at: _optimization_finished_at,
            } => {
                cancel_safety.delegate_side_effect();
                session.require_coordinator_completion();
                crate::query_policy::check_query_policies(
                    &catalog,
                    session,
                    target_cluster_id,
                    &df_desc,
                )?;
                if df_desc.as_of.as_ref().expect("as of set") == &df_desc.until {
                    session.add_notice(AdapterNotice::EqualSubscribeBounds {
                        bound: *df_desc.until.as_option().expect("as of set"),
                    });
                }
                coord::sequencer::emit_optimizer_notices(
                    &*catalog,
                    session,
                    &df_meta.optimizer_notices,
                );

                // Test-only synchronization point: parks a subscribe between
                // sequencing and dispatch, so a test can land a concurrent DROP
                // of a dependency in this window. Used by
                // workflow_test_drop_index_during_subscribe_sequencing.
                fail::fail_point!("subscribe_before_dispatch");

                let response = self
                    .call_coordinator(|tx| Command::ExecuteSubscribe {
                        df_desc,
                        dependency_ids: subscribe_plan.from.depends_on(),
                        cluster_id: target_cluster_id,
                        replica_id: target_replica,
                        conn_id: session.conn_id().clone(),
                        session_uuid: session.uuid(),
                        read_holds,
                        plan: subscribe_plan,
                        statement_logging_id: logging.id(),
                        tx,
                    })
                    .await??;
                // On success the `Subscribing` response carries the
                // coordinator-side logging guard and the protocol layer logs
                // the end when the subscribe terminates. On error the
                // coordinator logs nothing (`implement_subscribe` creates its
                // guard only for the response), so the guard stays armed and
                // the caller logs the error.
                logging.defuse();
                Ok(Some(response))
            }
            Execution::CopyToS3 {
                global_lir_plan,
                source_ids,
            } => {
                cancel_safety.delegate_side_effect();
                let (df_desc, df_meta) = global_lir_plan.unapply();

                crate::query_policy::check_query_policies(
                    &catalog,
                    session,
                    target_cluster_id,
                    &df_desc,
                )?;

                coord::sequencer::emit_optimizer_notices(
                    &*catalog,
                    session,
                    &df_meta.optimizer_notices,
                );

                // Extract S3 sink connection info for preflight check
                let sink_id = df_desc.sink_id();
                let sinks = &df_desc.sink_exports;
                if sinks.len() != 1 {
                    return Err(AdapterError::Internal(
                        "expected exactly one copy to s3 sink".into(),
                    ));
                }
                let (_, sink_desc) = sinks
                    .first_key_value()
                    .expect("known to be exactly one copy to s3 sink");
                let s3_sink_connection = match &sink_desc.connection {
                    mz_compute_types::sinks::ComputeSinkConnection::CopyToS3Oneshot(conn) => {
                        conn.clone()
                    }
                    _ => {
                        return Err(AdapterError::Internal(
                            "expected copy to s3 oneshot sink".into(),
                        ));
                    }
                };

                // Perform S3 preflight check in background task (via coordinator).
                // This runs slow S3 operations without blocking the coordinator's main task.
                session.require_coordinator_completion();
                self.call_coordinator(|tx| Command::CopyToPreflight {
                    s3_sink_connection,
                    sink_id,
                    tx,
                })
                .await??;

                // Preflight succeeded, now execute the actual COPY TO dataflow
                let watch_set = logging.id().and_then(|logging_id| {
                    self.dependency_watch_set(
                        logging_id,
                        catalog.state(),
                        &input_id_bundle,
                        &determination,
                    )
                });

                // We keep ownership of end-of-execution logging:
                // `implement_copy_to` logs nothing, and the final response,
                // success or error, comes back through this command and is
                // logged by the caller.
                let response = self
                    .call_coordinator(|tx| Command::ExecuteCopyTo {
                        df_desc: Box::new(df_desc),
                        compute_instance: target_cluster_id,
                        target_replica,
                        source_ids,
                        conn_id: session.conn_id().clone(),
                        watch_set,
                        tx,
                    })
                    .await??;

                Ok(Some(response))
            }
        }
    }

    /// Determines the timestamp for a query, acquires read holds that ensure the
    /// query remains executable at that time, and returns those.
    /// The caller is responsible for eventually dropping those read holds.
    ///
    /// Note: self is taken &mut because of the lazy fetching in `get_compute_instance_client`.
    pub(crate) async fn determine_timestamp(
        &mut self,
        session: &Session,
        id_bundle: &CollectionIdBundle,
        when: &QueryWhen,
        compute_instance: ComputeInstanceId,
        timeline_context: &TimelineContext,
        oracle_read_ts: Option<Timestamp>,
        real_time_recency_ts: Option<Timestamp>,
    ) -> Result<(TimestampDetermination, ReadHolds), AdapterError> {
        let isolation_level = session.vars().transaction_isolation();

        let (read_holds, upper) = self
            .acquire_read_holds_and_least_valid_write(id_bundle)
            .await
            .map_err(|err| {
                AdapterError::concurrent_dependency_drop_from_collection_lookup_error(
                    err,
                    compute_instance,
                )
            })?;
        let (det, read_holds) = <Coordinator as TimestampProvider>::determine_timestamp_for_inner(
            session,
            id_bundle,
            when,
            timeline_context,
            oracle_read_ts,
            real_time_recency_ts,
            isolation_level,
            read_holds,
            upper.clone(),
        )?;

        session
            .metrics()
            .by_cluster()
            .determine_timestamp(
                compute_instance,
                det.respond_immediately(),
                *isolation_level,
            )
            .inc();
        if !det.respond_immediately()
            && isolation_level.is_bounded_staleness()
            && real_time_recency_ts.is_none()
        {
            // Note down the difference between BoundedStaleness and Serializable into a metric.
            if let Some(bs_ts) = det.timestamp_context.timestamp() {
                let (serializable_det, _tmp_read_holds) =
                    <Coordinator as TimestampProvider>::determine_timestamp_for_inner(
                        session,
                        id_bundle,
                        when,
                        timeline_context,
                        oracle_read_ts,
                        real_time_recency_ts,
                        &IsolationLevel::Serializable,
                        read_holds.clone(),
                        upper,
                    )?;
                if let Some(serializable) = serializable_det.timestamp_context.timestamp() {
                    session
                        .metrics()
                        .by_cluster()
                        .timestamp_difference_for_bounded_staleness_ms(compute_instance)
                        .observe(f64::cast_lossy(u64::from(
                            serializable.saturating_sub(*bs_ts),
                        )));
                }
            }
        }

        Ok((det, read_holds))
    }

    fn assert_read_holds_correct(
        read_holds: &ReadHolds,
        execution: &Execution,
        determination: &TimestampDetermination,
        target_cluster_id: ClusterId,
        in_immediate_multi_stmt_txn: bool,
    ) {
        // Extract source_imports, index_imports, as_of, and execution_name based on Execution variant
        let (source_imports, index_imports, as_of, execution_name): (
            Vec<GlobalId>,
            Vec<GlobalId>,
            Timestamp,
            &str,
        ) = match execution {
            Execution::Peek {
                global_lir_plan, ..
            } => match global_lir_plan.peek_plan() {
                PeekPlan::FastPath(fast_path_plan) => {
                    let (sources, indexes) = match fast_path_plan {
                        FastPathPlan::Constant(..) => (vec![], vec![]),
                        FastPathPlan::PeekExisting(_coll_id, idx_id, ..) => (vec![], vec![*idx_id]),
                        FastPathPlan::PeekPersist(global_id, ..) => (vec![*global_id], vec![]),
                    };
                    (
                        sources,
                        indexes,
                        determination.timestamp_context.timestamp_or_default(),
                        "FastPath",
                    )
                }
                PeekPlan::SlowPath(dataflow_plan) => {
                    let as_of = dataflow_plan
                        .desc
                        .as_of
                        .clone()
                        .expect("dataflow has an as_of")
                        .into_element();
                    (
                        dataflow_plan.desc.source_imports.keys().cloned().collect(),
                        dataflow_plan.desc.index_imports.keys().cloned().collect(),
                        as_of,
                        "SlowPath",
                    )
                }
            },
            Execution::CopyToS3 {
                global_lir_plan, ..
            } => {
                let df_desc = global_lir_plan.df_desc();
                let as_of = df_desc
                    .as_of
                    .clone()
                    .expect("dataflow has an as_of")
                    .into_element();
                (
                    df_desc.source_imports.keys().cloned().collect(),
                    df_desc.index_imports.keys().cloned().collect(),
                    as_of,
                    "CopyToS3",
                )
            }
            Execution::ExplainPlan { .. }
            | Execution::ExplainSubscribe { .. }
            | Execution::ExplainPushdown { .. } => {
                // No read holds assertions needed for EXPLAIN variants
                return;
            }
            Execution::Subscribe { df_desc, .. } => {
                let as_of = df_desc
                    .as_of
                    .clone()
                    .expect("dataflow has an as_of")
                    .into_element();
                (
                    df_desc.source_imports.keys().cloned().collect(),
                    df_desc.index_imports.keys().cloned().collect(),
                    as_of,
                    "Subscribe",
                )
            }
        };

        // Assert that we have some read holds for all the imports of the dataflow.
        for id in source_imports.iter() {
            soft_assert_or_log!(
                read_holds.storage_holds.contains_key(id),
                "[{}] missing read hold for the source import {}; (in_immediate_multi_stmt_txn: {})",
                execution_name,
                id,
                in_immediate_multi_stmt_txn,
            );
        }
        for id in index_imports.iter() {
            soft_assert_or_log!(
                read_holds
                    .compute_ids()
                    .map(|(_instance, coll)| coll)
                    .contains(id),
                "[{}] missing read hold for the index import {}; (in_immediate_multi_stmt_txn: {})",
                execution_name,
                id,
                in_immediate_multi_stmt_txn,
            );
        }

        // Also check the holds against the as_of.
        for (id, h) in read_holds.storage_holds.iter() {
            soft_assert_or_log!(
                h.since().less_equal(&as_of),
                "[{}] storage read hold at {:?} for collection {} is not enough for as_of {:?}, determination: {:?}; (in_immediate_multi_stmt_txn: {})",
                execution_name,
                h.since(),
                id,
                as_of,
                determination,
                in_immediate_multi_stmt_txn,
            );
        }
        for ((instance, id), h) in read_holds.compute_holds.iter() {
            soft_assert_eq_or_log!(
                *instance,
                target_cluster_id,
                "[{}] the read hold on {} is on the wrong cluster; (in_immediate_multi_stmt_txn: {})",
                execution_name,
                id,
                in_immediate_multi_stmt_txn,
            );
            soft_assert_or_log!(
                h.since().less_equal(&as_of),
                "[{}] compute read hold at {:?} for collection {} is not enough for as_of {:?}, determination: {:?}; (in_immediate_multi_stmt_txn: {})",
                execution_name,
                h.since(),
                id,
                as_of,
                determination,
                in_immediate_multi_stmt_txn,
            );
        }
    }
}

/// Enum for branching among various execution steps after optimization
enum Execution {
    Peek {
        /// The local plan of a statement with parameters, if this execution made it.
        local_mir_plan: Option<optimize::peek::LocalMirPlan>,
        /// The index lookup that `local_mir_plan` amounts to, if it is one.
        lookup_template: Option<optimize::peek::LookupTemplate>,
        /// Whether the plan cache must stop serving the statement, because this execution
        /// could not use a plan made without the parameter values.
        plan_cache_declined: bool,
        global_lir_plan: optimize::peek::GlobalLirPlan,
        optimization_finished_at: EpochMillis,
        plan_insights_optimizer_trace: Option<OptimizerTrace>,
        finishing: RowSetFinishing,
        copy_to: Option<plan::CopyFormat>,
        insights_ctx: Option<Box<PlanInsightsContext>>,
    },
    Subscribe {
        subscribe_plan: SubscribePlan,
        df_desc: mz_compute_types::dataflows::LirDataflowDescription,
        df_meta: DataflowMetainfo,
        optimization_finished_at: EpochMillis,
    },
    CopyToS3 {
        global_lir_plan: optimize::copy_to::GlobalLirPlan,
        source_ids: BTreeSet<GlobalId>,
    },
    ExplainPlan {
        df_meta: DataflowMetainfo,
        explain_ctx: ExplainPlanContext,
        optimizer: optimize::peek::Optimizer,
        insights_ctx: Option<Box<PlanInsightsContext>>,
        /// What an `EXPLAIN EXECUTE` says about the plan cache needs these.
        facts: explain_prepared::OptimizationFacts,
    },
    ExplainSubscribe {
        df_meta: DataflowMetainfo,
        explain_ctx: ExplainPlanContext,
        sink_id: GlobalId,
        cluster_id: ComputeInstanceId,
        features: OptimizerFeatures,
        equal_bounds: Option<Timestamp>,
    },
    ExplainPushdown {
        imports:
            BTreeMap<GlobalId, mz_expr::MfpPlan<mz_compute_types::plan::scalar::LirScalarExpr>>,
        determination: TimestampDetermination,
    },
}

/// Evaluates a COPY TO target URI expression and validates it.
fn eval_copy_to_uri(
    to: HirScalarExpr,
    session: &Session,
    catalog_state: &CatalogState,
) -> Result<Uri, AdapterError> {
    let style = ExprPrepOneShot {
        logical_time: EvalTime::NotAvailable,
        session,
        catalog_state,
    };
    let mut to = to.lower_uncorrelated(catalog_state.system_config())?;
    style.prep_scalar_expr(&mut to)?;
    let temp_storage = RowArena::new();
    let evaled = to.eval_constant_foldable(&temp_storage)?;
    if evaled == Datum::Null {
        coord_bail!("COPY TO target value can not be null");
    }
    let to_url = match Uri::from_str(evaled.unwrap_str()) {
        Ok(url) => {
            if url.scheme_str() != Some("s3") && url.scheme_str() != Some("gs") {
                coord_bail!("only 's3://...' and 'gs://...' urls are supported as COPY TO target");
            }
            url
        }
        Err(e) => coord_bail!("could not parse COPY TO target url: {}", e),
    };
    Ok(to_url)
}

/// Generates EXPLAIN PLAN output.
async fn explain_plan_inner(
    session: &Session,
    catalog: &Catalog,
    df_meta: DataflowMetainfo,
    explain_ctx: ExplainPlanContext,
    optimizer: peek::Optimizer,
    insights_ctx: Option<Box<PlanInsightsContext>>,
) -> Result<Vec<Row>, AdapterError> {
    let ExplainPlanContext {
        config,
        format,
        stage,
        desc,
        optimizer_trace,
        ..
    } = explain_ctx;

    let desc = desc.expect("RelationDesc for SelectPlan in EXPLAIN mode");

    let session_catalog = catalog.for_session(session);
    let expr_humanizer = {
        let transient_items = btreemap! {
            optimizer.select_id() => TransientItem::new(
                Some(vec![GlobalId::Explain.to_string()]),
                Some(desc.iter_names().map(|c| c.to_string()).collect()),
            )
        };
        ExprHumanizerExt::new(transient_items, &session_catalog)
    };

    let finishing = if optimizer.finishing().is_trivial(desc.arity()) {
        None
    } else {
        Some(optimizer.finishing().clone())
    };

    let target_cluster = catalog.get_cluster(optimizer.cluster_id());
    let features = optimizer.config().features.clone();

    let rows = optimizer_trace
        .into_rows(
            format,
            &config,
            &features,
            &expr_humanizer,
            finishing,
            Some(target_cluster),
            df_meta,
            stage,
            plan::ExplaineeStatementKind::Select,
            insights_ctx,
        )
        .await?;

    Ok(rows)
}

/// Renders the rows of an `EXPLAIN ... SUBSCRIBE` from its optimizer trace.
///
/// `features` are the optimizer features the `SUBSCRIBE` was optimized with.
async fn explain_subscribe_inner(
    session: &Session,
    catalog: &Catalog,
    df_meta: DataflowMetainfo,
    explain_ctx: ExplainPlanContext,
    sink_id: GlobalId,
    cluster_id: ComputeInstanceId,
    features: &OptimizerFeatures,
) -> Result<Vec<Row>, AdapterError> {
    let ExplainPlanContext {
        config,
        format,
        stage,
        desc,
        optimizer_trace,
        ..
    } = explain_ctx;

    let session_catalog = catalog.for_session(session);
    let expr_humanizer = {
        let transient_items = btreemap! {
            sink_id => TransientItem::new(
                Some(vec![GlobalId::Explain.to_string()]),
                desc.map(|d| d.iter_names().map(|c| c.to_string()).collect()),
            )
        };
        ExprHumanizerExt::new(transient_items, &session_catalog)
    };

    let target_cluster = catalog.get_cluster(cluster_id);

    let rows = optimizer_trace
        .into_rows(
            format,
            &config,
            features,
            &expr_humanizer,
            None,
            Some(target_cluster),
            df_meta,
            stage,
            plan::ExplaineeStatementKind::Subscribe,
            None,
        )
        .await?;

    Ok(rows)
}

/// Creates a statistics oracle for query optimization.
async fn statistics_oracle(
    session: &Session,
    source_ids: &BTreeSet<GlobalId>,
    query_as_of: &Antichain<Timestamp>,
    is_oneshot: bool,
    system_config: &vars::SystemVars,
    storage_collections: &dyn StorageCollections,
) -> Result<Box<dyn StatisticsOracle>, AdapterError> {
    if !session.vars().enable_session_cardinality_estimates() {
        let stats: Box<dyn StatisticsOracle> = Box::new(EmptyStatisticsOracle);
        return Ok(stats);
    }

    let timeout = if is_oneshot {
        // TODO(mgree): ideally, we would shorten the timeout even more if we think the query could take the fast path
        system_config.optimizer_oneshot_stats_timeout()
    } else {
        system_config.optimizer_stats_timeout()
    };

    let cached_stats = mz_ore::future::timeout(
        timeout,
        CachedStatisticsOracle::new(source_ids, query_as_of, storage_collections),
    )
    .await;

    match cached_stats {
        Ok(stats) => Ok(Box::new(stats)),
        Err(mz_ore::future::TimeoutError::DeadlineElapsed) => {
            warn!(
                is_oneshot = is_oneshot,
                "optimizer statistics collection timed out after {}ms",
                timeout.as_millis()
            );

            Ok(Box::new(EmptyStatisticsOracle))
        }
        Err(mz_ore::future::TimeoutError::Inner(e)) => Err(AdapterError::Storage(e)),
    }
}

/// Checks whether we should emit diagnostic
/// information associated with reading per-replica sources.
///
/// If an unrecoverable error is found (today: an untargeted read on a
/// cluster with a non-1 number of replicas), return that.  Otherwise,
/// return a list of associated notices (today: we always emit exactly
/// one notice if there are any per-replica log dependencies and if
/// `emit_introspection_query_notice` is set, and none otherwise.)
fn check_log_reads(
    catalog: &Catalog,
    cluster: &Cluster,
    source_ids: &BTreeSet<GlobalId>,
    target_replica: &mut Option<ReplicaId>,
    vars: &SessionVars,
) -> Result<impl IntoIterator<Item = AdapterNotice>, AdapterError>
where
{
    let log_names = source_ids
        .iter()
        .map(|gid| catalog.resolve_item_id(gid))
        .flat_map(|item_id| catalog.introspection_dependencies(item_id))
        .map(|item_id| catalog.get_entry(&item_id).name().item.clone())
        .collect::<Vec<_>>();

    if log_names.is_empty() {
        return Ok(None);
    }

    // Reading from log sources on replicated clusters is only allowed if a
    // target replica is selected. Otherwise, we have no way of knowing which
    // replica we read the introspection data from.
    let num_replicas = cluster.replicas().count();
    if target_replica.is_none() {
        if num_replicas == 1 {
            *target_replica = cluster.replicas().map(|r| r.replica_id).next();
        } else {
            return Err(AdapterError::UntargetedLogRead { log_names });
        }
    }

    // Ensure that logging is initialized for the target replica, lest
    // we try to read from a non-existing arrangement.
    let replica_id = target_replica.expect("set to `Some` above");
    let replica = &cluster.replica(replica_id).expect("Replica must exist");
    if !replica.config.compute.logging.enabled() {
        return Err(AdapterError::IntrospectionDisabled { log_names });
    }

    Ok(vars
        .emit_introspection_query_notice()
        .then_some(AdapterNotice::PerReplicaLogRead { log_names }))
}

#[derive(Debug)]
struct CachedStatisticsOracle {
    cache: BTreeMap<GlobalId, usize>,
}

impl CachedStatisticsOracle {
    pub async fn new(
        ids: &BTreeSet<GlobalId>,
        as_of: &Antichain<Timestamp>,
        storage_collections: &dyn StorageCollections,
    ) -> Result<Self, StorageError> {
        let mut cache = BTreeMap::new();

        for id in ids {
            let stats = storage_collections.snapshot_stats(*id, as_of.clone()).await;

            match stats {
                Ok(stats) => {
                    cache.insert(*id, stats.num_updates);
                }
                Err(StorageError::IdentifierMissing(id)) => {
                    ::tracing::debug!("no statistics for {id}")
                }
                Err(e) => return Err(e),
            }
        }

        Ok(Self { cache })
    }
}

impl StatisticsOracle for CachedStatisticsOracle {
    fn cardinality_estimate(&self, id: GlobalId) -> Option<usize> {
        self.cache.get(&id).map(|estimate| *estimate)
    }

    fn as_map(&self) -> BTreeMap<GlobalId, usize> {
        self.cache.clone()
    }
}
