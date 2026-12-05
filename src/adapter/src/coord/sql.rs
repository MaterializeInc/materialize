// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Various utility methods used by the [`Coordinator`]. Ideally these are all
//! put in more meaningfully named modules.

use std::sync::Arc;

use itertools::Itertools;
use mz_adapter_types::connection::ConnectionId;
use mz_ore::now::EpochMillis;
use mz_repr::{Diff, GlobalId, SqlScalarType};
use mz_sql::names::{Aug, ResolvedIds};
use mz_sql::plan::{Params, StatementDesc};
use mz_sql::session::metadata::SessionMetadata;
use mz_sql_parser::ast::{Raw, Statement};

use crate::active_compute_sink::{ActiveComputeSink, ActiveComputeSinkRetireReason};
use crate::catalog::Catalog;
use crate::coord::Coordinator;
use crate::coord::appends::{BuiltinTableAppendCompletion, BuiltinTableAppendNotify};
use crate::plan_cache::PlanCache;
use crate::session::{Session, StateRevision, TransactionStatus};
use crate::util::describe;
use crate::{AdapterError, ExecuteContext, ExecuteResponse, metrics};

impl Coordinator {
    /// Plans a statement and returns the plan along with any resolved IDs
    /// discovered inside SQL-implemented function bodies. The extra IDs should
    /// only be used for the `restrict_to_user_objects` RBAC check.
    pub(crate) fn plan_statement(
        &self,
        session: &Session,
        stmt: mz_sql::ast::Statement<Aug>,
        params: &mz_sql::plan::Params,
        resolved_ids: &ResolvedIds,
    ) -> Result<(mz_sql::plan::Plan, ResolvedIds), AdapterError> {
        let pcx = session.pcx();
        let catalog = self.catalog().for_session(session);
        let (plan, sql_impl_ids) =
            mz_sql::plan::plan(Some(pcx), &catalog, stmt, params, resolved_ids)?;
        Ok((plan, sql_impl_ids))
    }

    pub(crate) fn declare(
        &self,
        mut ctx: ExecuteContext,
        name: String,
        stmt: Statement<Raw>,
        sql: String,
        params: Params,
    ) {
        let catalog = self.owned_catalog();
        let now = self.now();
        mz_ore::task::spawn(|| "coord::declare", async move {
            let result =
                Self::declare_inner(ctx.session_mut(), &catalog, name, stmt, sql, params, now)
                    .map(|()| ExecuteResponse::DeclaredCursor);
            ctx.retire(result);
        });
    }

    fn declare_inner(
        session: &mut Session,
        catalog: &Catalog,
        name: String,
        stmt: Statement<Raw>,
        sql: String,
        params: Params,
        now: EpochMillis,
    ) -> Result<(), AdapterError> {
        let param_types = params
            .execute_types
            .iter()
            .map(|ty| Some(ty.clone()))
            .collect::<Vec<_>>();
        let desc = describe(catalog, stmt.clone(), &param_types, session)?;
        session.retain_description(stmt.clone(), param_types, desc.clone());
        let params = params
            .datums
            .into_iter()
            .zip_eq(params.execute_types)
            .collect();
        let result_formats = vec![mz_pgwire_common::Format::Text; desc.arity()];
        let logging = session.mint_logging(sql, Some(&stmt), now);
        let state_revision = StateRevision {
            catalog_revision: catalog.transient_revision(),
            session_state_revision: session.state_revision(),
        };
        session.set_portal(
            name,
            desc,
            Some(stmt),
            logging,
            params,
            result_formats,
            state_revision,
        )?;
        Ok(())
    }

    #[mz_ore::instrument(level = "debug")]
    pub(crate) fn describe(
        catalog: &Catalog,
        session: &mut Session,
        stmt: Option<Statement<Raw>>,
        param_types: Vec<Option<SqlScalarType>>,
    ) -> Result<StatementDesc, AdapterError> {
        if let Some(stmt) = stmt {
            let desc = describe(catalog, stmt.clone(), &param_types, session)?;
            session.retain_description(stmt, param_types, desc.clone());
            Ok(desc)
        } else {
            Ok(StatementDesc::new(None))
        }
    }

    /// Verify a prepared statement is still valid. This will return an error if
    /// the catalog's revision has changed and the statement now produces a
    /// different type than its original.
    pub(crate) fn verify_prepared_statement(
        catalog: &Catalog,
        session: &mut Session,
        name: &str,
    ) -> Result<(), AdapterError> {
        let ps = match session.get_prepared_statement_unverified(name) {
            Some(ps) => ps,
            None => return Err(AdapterError::UnknownPreparedStatement(name.to_string())),
        };
        let current_state_revision = StateRevision {
            catalog_revision: catalog.transient_revision(),
            session_state_revision: session.state_revision(),
        };
        if ps.state_revision == current_state_revision {
            return Ok(());
        }
        let stmt = ps.stmt().cloned();
        let desc = ps.desc().clone();
        let revision = ps.state_revision;
        if let Some(new_revision) =
            Self::verify_statement_revision(catalog, session, stmt.as_ref(), &desc, revision)?
        {
            let ps = session
                .get_prepared_statement_mut_unverified(name)
                .expect("known to exist");
            ps.state_revision = new_revision;
        }

        Ok(())
    }

    /// Verify a portal is still valid.
    pub(crate) fn verify_portal(
        catalog: &Catalog,
        session: &mut Session,
        name: &str,
    ) -> Result<(), AdapterError> {
        let portal = match session.get_portal_unverified(name) {
            Some(portal) => portal,
            None => return Err(AdapterError::UnknownCursor(name.to_string())),
        };
        let current_state_revision = StateRevision {
            catalog_revision: catalog.transient_revision(),
            session_state_revision: session.state_revision(),
        };
        if portal.state_revision == current_state_revision {
            return Ok(());
        }
        let stmt = portal.stmt.as_deref().cloned();
        let desc = portal.desc.clone();
        let revision = portal.state_revision;
        if let Some(new_revision) =
            Self::verify_statement_revision(catalog, session, stmt.as_ref(), &desc, revision)?
        {
            let portal = session
                .get_portal_unverified_mut(name)
                .expect("known to exist");
            *portal.state_revision = new_revision;
        }
        Ok(())
    }

    /// If the current catalog/session revisions don't match the given revisions, re-describe the
    /// statement and ensure its result type has not changed. Return `Some((c, s))` with the new
    /// (valid) catalog and session state revisions if its plan has changed. Return `None` if the
    /// revisions match. Return an error if the plan has changed.
    fn verify_statement_revision(
        catalog: &Catalog,
        session: &mut Session,
        stmt: Option<&Statement<Raw>>,
        desc: &StatementDesc,
        old_state_revision: StateRevision,
    ) -> Result<Option<StateRevision>, AdapterError> {
        let current_state_revision = StateRevision {
            catalog_revision: catalog.transient_revision(),
            session_state_revision: session.state_revision(),
        };
        if old_state_revision != current_state_revision {
            // What a SELECT's description depends on is the plan cache's key, so every session
            // with that key can take it from there until the catalog changes.
            // The key needs its own copy of the statement, which is not worth making while the
            // cache is off.
            let enabled = mz_adapter_types::dyncfgs::ENABLE_PLAN_CACHE
                .get(catalog.system_config().dyncfgs());
            let key = stmt.filter(|_| enabled).and_then(|stmt| {
                PlanCache::key_for(catalog, session, &Arc::new(stmt.clone()), &desc.param_types)
            });
            let cached = key
                .as_ref()
                .and_then(|key| catalog.plan_cache().get_description(key));
            let param_types = || desc.param_types.iter().cloned().map(Some).collect();
            let current_desc = match (cached, stmt) {
                (Some(cached), Some(stmt)) => {
                    session.retain_description(stmt.clone(), param_types(), (*cached).clone());
                    cached
                }
                _ => {
                    let current = Self::describe(catalog, session, stmt.cloned(), param_types())?;
                    if let Some(key) = key {
                        let capacity = mz_adapter_types::dyncfgs::PLAN_CACHE_MAX_ENTRIES
                            .get(catalog.system_config().dyncfgs());
                        catalog
                            .plan_cache()
                            .insert_description(key, current.clone(), capacity);
                    }
                    Arc::new(current)
                }
            };
            if &*current_desc != desc {
                Err(AdapterError::ChangedResultType)
            } else {
                Ok(Some(current_state_revision))
            }
        } else {
            Ok(None)
        }
    }

    /// Handle removing in-progress transaction state regardless of the end action
    /// of the transaction.
    ///
    /// Returns a notify that resolves once any `mz_subscriptions` retractions
    /// caused by cleanup are durable.
    pub(crate) async fn clear_transaction(
        &mut self,
        session: &mut Session,
    ) -> (TransactionStatus, BuiltinTableAppendCompletion) {
        // This function is *usually* called when transactions end, but it can fail to be called in
        // some cases (for example if the session's role id was dropped, then we return early and
        // don't go through the normal sequence_end_transaction path). The `Command::Commit` handler
        // and `SessionClient::end_transaction` protect against this by each executing their parts
        // of this function. Keep session cleanup in sync with those paths and frontend transaction
        // completion. New coordinator resources also require transferring completion ownership
        // through `Session::require_coordinator_completion`.
        let retire_notify = self.clear_connection(session.conn_id()).await;
        (session.clear_transaction(), retire_notify)
    }

    /// Clears coordinator state for a connection.
    ///
    /// Returns a notify that resolves once any `mz_subscriptions` retractions
    /// caused by cleanup are durable.
    pub(crate) async fn clear_connection(
        &mut self,
        conn_id: &ConnectionId,
    ) -> BuiltinTableAppendCompletion {
        self.connection_cancel_watches.remove(conn_id);
        let retire_notify = self
            .retire_compute_sinks_for_conn(conn_id, ActiveComputeSinkRetireReason::Finished)
            .await;

        // Release this transaction's compaction hold on collections.
        if let Some(txn_reads) = self.txn_read_holds.remove(conn_id) {
            tracing::debug!(?txn_reads, "releasing txn read holds");

            // Make it explicit that we're dropping these read holds. Dropping
            // them will release them at the Coordinator.
            drop(txn_reads);
        }

        if let Some(guard) = self
            .active_conns
            .get_mut(conn_id)
            .expect("must exist for active session")
            .deferred_lock
            .take()
        {
            self.release_ddl_lock(guard);
        }

        retire_notify
    }

    /// Adds coordinator bookkeeping for an active compute sink.
    ///
    /// This is a low-level method. The caller is responsible for installing the
    /// sink in the controller.
    pub(crate) fn add_active_compute_sink(
        &mut self,
        id: GlobalId,
        active_sink: ActiveComputeSink,
    ) -> BuiltinTableAppendNotify {
        let session_type = match active_sink.connection_id() {
            Some(conn_id) => {
                let session_type =
                    metrics::session_type_label_value(self.active_conns()[conn_id].user());
                self.active_conns
                    .get_mut(conn_id)
                    .expect("must exist for active sessions")
                    .drop_sinks
                    .insert(id);
                session_type
            }
            None => "system",
        };

        let ret_fut: BuiltinTableAppendNotify = match &active_sink {
            ActiveComputeSink::Subscribe(active_subscribe) => {
                match active_subscribe.introspection_session_uuid() {
                    // An internal subscribe writes no `mz_subscriptions` row, so
                    // it stays out of the public `mz_active_subscribes` gauge
                    // too. Counting it there would report subscribes that
                    // introspection deliberately shows nothing of. It gets its
                    // own internal gauge instead, since it is still a dataflow
                    // holding cluster resources.
                    None => {
                        self.metrics
                            .active_internal_subscribes
                            .with_label_values(&[session_type])
                            .inc();

                        Box::pin(std::future::ready(()))
                    }
                    Some(session_uuid) => {
                        let update = self.catalog().state().pack_subscribe_update(
                            id,
                            active_subscribe,
                            session_uuid,
                            Diff::ONE,
                        );
                        let update = self.catalog().state().resolve_builtin_table_update(update);

                        self.metrics
                            .active_subscribes
                            .with_label_values(&[session_type])
                            .inc();

                        // Defer the introspection-row write to a group commit instead of
                        // committing it inline. An inline `execute` would block the coordinator
                        // loop on a timestamp-oracle round trip and stall every other session.
                        // `implement_subscribe` waits for this write before returning the
                        // `SUBSCRIBE` response to the subscribing session.
                        self.builtin_table_update().defer(vec![update])
                    }
                }
            }
            ActiveComputeSink::CopyTo(_) => {
                self.metrics
                    .active_copy_tos
                    .with_label_values(&[session_type])
                    .inc();
                Box::pin(std::future::ready(()))
            }
        };
        self.active_compute_sinks.insert(id, active_sink);
        ret_fut
    }

    /// Removes coordinator bookkeeping for an active compute sink.
    ///
    /// Returns the removed sink together with a notify that resolves once the
    /// `mz_subscriptions` retraction is durable. The retraction is deferred to a group
    /// commit rather than committed inline, which would block the coordinator loop on a
    /// timestamp-oracle round trip. Callers that expose completion of the retirement
    /// should wait on the notify off the coordinator loop before responding. The notify is
    /// already
    /// resolved for sinks that write no introspection row (internal subscribes and COPY TO).
    ///
    /// This is a low-level method. The caller is responsible for dropping the
    /// sink from the controller. Consider calling `drop_compute_sink` or
    /// `retire_compute_sinks` instead.
    #[mz_ore::instrument(level = "debug")]
    pub(crate) async fn remove_active_compute_sink(
        &mut self,
        id: GlobalId,
    ) -> Option<(ActiveComputeSink, BuiltinTableAppendNotify)> {
        if let Some(sink) = self.active_compute_sinks.remove(&id) {
            let session_type = match sink.connection_id() {
                Some(conn_id) => {
                    let session_type =
                        metrics::session_type_label_value(self.active_conns()[conn_id].user());
                    self.active_conns
                        .get_mut(conn_id)
                        .expect("must exist for active compute sink")
                        .drop_sinks
                        .remove(&id);
                    session_type
                }
                None => "system",
            };

            let write_notify: BuiltinTableAppendNotify = match &sink {
                ActiveComputeSink::Subscribe(active_subscribe) => {
                    match active_subscribe.introspection_session_uuid() {
                        // No introspection row to retract, see
                        // `add_active_compute_sink`. The internal gauge is
                        // decremented here to stay symmetric with it.
                        None => {
                            self.metrics
                                .active_internal_subscribes
                                .with_label_values(&[session_type])
                                .dec();

                            Box::pin(std::future::ready(()))
                        }
                        Some(session_uuid) => {
                            let update = self.catalog().state().pack_subscribe_update(
                                id,
                                active_subscribe,
                                session_uuid,
                                Diff::MINUS_ONE,
                            );
                            let update =
                                self.catalog().state().resolve_builtin_table_update(update);

                            self.metrics
                                .active_subscribes
                                .with_label_values(&[session_type])
                                .dec();

                            // Defer the retraction to a group commit, for the same reason we
                            // defer the insert (see `add_active_compute_sink`): committing inline
                            // would block the coordinator loop. Callers that expose the
                            // retirement wait on the notify off the coordinator loop
                            // before responding.
                            self.builtin_table_update().defer(vec![update])
                        }
                    }
                }
                ActiveComputeSink::CopyTo(_) => {
                    self.metrics
                        .active_copy_tos
                        .with_label_values(&[session_type])
                        .dec();

                    Box::pin(std::future::ready(()))
                }
            };
            Some((sink, write_notify))
        } else {
            None
        }
    }
}
