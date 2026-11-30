// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! This module encapsulates all of the [`Coordinator`]'s logic for creating, dropping,
//! and altering objects.
//!
//! Preparation phase histograms span scheduling and cache waits until a result or
//! cancellation reaches the waiter. Their counts include canceled attempts, whose
//! blocking optimizer work can continue beyond the recorded interval.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use fail::fail_point;
use maplit::{btreemap, btreeset};
use mz_adapter_types::compaction::SINCE_GRANULARITY;
use mz_adapter_types::connection::ConnectionId;
use mz_audit_log::VersionedEvent;
use mz_catalog::SYSTEM_CONN_ID;
use mz_catalog::memory::objects::Sink;
use mz_cluster_client::ReplicaId;
use mz_controller_types::ClusterId;
use mz_ore::cast::CastFrom;
use mz_ore::instrument;
use mz_ore::metrics::MetricsFutureExt;
use mz_ore::retry::Retry;
use mz_ore::task;
use mz_ore::tracing::OpenTelemetryContext;
use mz_repr::adt::numeric::Numeric;
use mz_repr::{CatalogItemId, GlobalId, Timestamp};
use mz_sql::session::metadata::SessionMetadata;
use mz_sql::session::vars::{self, DEFAULT_TIMESTAMP_INTERVAL, SystemVars, Var};
use mz_storage_client::controller::{CollectionDescription, DataSource, ExportDescription};
use mz_storage_types::connections::inline::IntoInlineConnection;
use mz_storage_types::read_policy::ReadPolicy;
use mz_storage_types::sources::SourceConnection;
use mz_storage_types::sources::kafka::KAFKA_PROGRESS_DESC;
use serde_json::json;
use tracing::{Instrument, Level, event, info_span, warn};

use crate::active_compute_sink::{ActiveComputeSink, ActiveComputeSinkRetireReason};
use crate::catalog::command::materialized_view;
use crate::catalog::{DropObjectInfo, Op, TransactionResult};
use crate::coord::appends::{BuiltinTableAppendCompletion, BuiltinTableAppendNotify};
use crate::coord::catalog_implications::parsed_state_updates::ParsedStateUpdate;
use crate::coord::{Coordinator, Message, PendingTxn};
use crate::session::{Session, TransactionOps};
use crate::telemetry::{EventDetails, SegmentClientExt};
use crate::util::ResultExt;
use crate::{AdapterError, ExecuteContext, catalog, flags};

#[derive(Debug)]
pub struct PendingStorageStatement {
    ctx: ExecuteContext,
    statement: catalog::command::storage_statement::StorageStatement,
    cancellation: tokio::sync::watch::Receiver<bool>,
}

#[derive(Debug)]
pub struct PendingDdlCommit {
    context: DdlCommitContext,
    commands: Vec<catalog::command::CatalogCommand>,
    responses: BTreeMap<usize, catalog::CommandResponse>,
    // Telemetry only. Command positions retain their identity across replay attempts.
    preparations_started: BTreeSet<usize>,
    cancellation: Option<tokio::sync::watch::Receiver<bool>>,
}

#[derive(Debug)]
enum DdlCommitContext {
    Transaction(PendingTxn),
    Statement {
        ctx: ExecuteContext,
        response: crate::ExecuteResponse,
    },
}

impl PendingDdlCommit {
    pub(super) fn conn_id(&self) -> &ConnectionId {
        match &self.context {
            DdlCommitContext::Transaction(txn) => txn.ctx.session().conn_id(),
            DdlCommitContext::Statement { ctx, response: _ } => ctx.session().conn_id(),
        }
    }

    pub(super) fn transaction(
        txn: PendingTxn,
        commands: Vec<catalog::command::CatalogCommand>,
    ) -> Self {
        Self {
            context: DdlCommitContext::Transaction(txn),
            commands,
            responses: BTreeMap::new(),
            preparations_started: BTreeSet::new(),
            cancellation: None,
        }
    }

    pub(super) fn statement(
        ctx: ExecuteContext,
        response: crate::ExecuteResponse,
        commands: Vec<catalog::command::CatalogCommand>,
    ) -> Self {
        Self {
            context: DdlCommitContext::Statement { ctx, response },
            commands,
            responses: BTreeMap::new(),
            preparations_started: BTreeSet::new(),
            cancellation: None,
        }
    }
}

impl DdlCommitContext {
    fn context_mut(&mut self) -> &mut ExecuteContext {
        match self {
            Self::Transaction(txn) => &mut txn.ctx,
            Self::Statement { ctx, .. } => ctx,
        }
    }

    fn finish(self, result: Result<(), AdapterError>) {
        match self {
            Self::Transaction(mut txn) => {
                if let Err(error) = result {
                    txn.response = Err(error);
                    txn.action = crate::session::EndTransactionAction::Rollback;
                }
                txn.finish();
            }
            Self::Statement { ctx, response } => ctx.retire(result.map(|()| response)),
        }
    }
}

/// Waits while a test configures the named failpoint with a `return` action.
async fn catalog_preparation_test_pause(name: &'static str) {
    let paused = || {
        fail::fail_point!(name, |_| true);
        false
    };
    // Clearing the failpoint requires coordinator and runtime progress.
    while paused() {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

impl Coordinator {
    /// Sets allowed responses and checks read-only and execution-cluster restrictions.
    pub(super) fn prepare_command_execution(
        &self,
        ctx: &mut ExecuteContext,
        plan: &mz_sql::plan::Plan,
    ) -> Result<(), AdapterError> {
        ctx.tx_mut()
            .set_allowed(crate::ExecuteResponse::generated_from(
                &mz_sql::plan::PlanKind::from(plan),
            ));
        if self.controller.read_only() && !plan.allowed_in_read_only() {
            return Err(AdapterError::ReadOnly);
        }
        self.prepare_plan_execution(ctx, plan)?;
        Ok(())
    }

    pub(super) fn sequence_catalog_result_command(
        &self,
        mut ctx: ExecuteContext,
        statement: Arc<mz_sql::ast::Statement<mz_sql::ast::Raw>>,
        params: mz_sql::plan::Params,
    ) {
        let prepared = {
            let catalog = self.catalog().for_session(ctx.session());
            catalog::command::CatalogResultCommand::prepare(
                catalog.state(),
                statement,
                params,
                ctx.session().meta(),
            )
        };
        let (command, plan) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => return ctx.retire(Err(error)),
        };
        if let Err(error) = self.prepare_command_execution(&mut ctx, &plan) {
            return ctx.retire(Err(error));
        }
        let row = match catalog::command::CatalogResultCommand::result(&plan) {
            Ok(row) => row,
            Err(error) => return ctx.retire(Err(error)),
        };
        let command = Arc::new(command);
        self.emit_command_notices(
            ctx.session(),
            &catalog::command::CatalogCommand::CatalogResult(Arc::clone(&command)),
        );
        ctx.session_mut().retain_catalog_result(command);
        ctx.retire(Ok(Self::send_immediate_rows(row)));
    }

    pub(super) async fn sequence_rotate_keys_command(
        &mut self,
        mut ctx: ExecuteContext,
        statement: Arc<mz_sql::ast::Statement<mz_sql::ast::Raw>>,
        params: mz_sql::plan::Params,
    ) {
        ctx.finish_ddl_on_coordinator = true;
        let command = catalog::command::connection::rotation::RotateKeysStatement::new(
            statement,
            params,
            ctx.session().meta(),
        );
        let plan = match command.plan(self.catalog().state()) {
            Ok(plan) => plan,
            Err(error) => return ctx.retire(Err(error)),
        };
        if let Err(error) = self.prepare_command_execution(&mut ctx, &plan) {
            return ctx.retire(Err(error));
        }
        self.sequence_ddl_commit(PendingDdlCommit::statement(
            ctx,
            crate::ExecuteResponse::AlteredObject(mz_sql::catalog::ObjectType::Connection),
            vec![catalog::command::CatalogCommand::RotateKeys(Arc::new(
                command,
            ))],
        ))
        .await;
    }

    pub(super) async fn sequence_create_secret_command(
        &mut self,
        mut ctx: ExecuteContext,
        statement: Arc<mz_sql::ast::Statement<mz_sql::ast::Raw>>,
        params: mz_sql::plan::Params,
    ) {
        ctx.finish_ddl_on_coordinator = true;
        let mut command =
            catalog::command::secret::SecretStatement::new(statement, params, ctx.session().meta());
        let plan = match command.compile_create(self.catalog().state()) {
            Ok(plan) => mz_sql::plan::Plan::CreateSecret(plan),
            Err(error) => return ctx.retire(Err(error)),
        };
        if let Err(error) = self.prepare_command_execution(&mut ctx, &plan) {
            return ctx.retire(Err(error));
        }
        let mz_sql::plan::Plan::CreateSecret(mut plan) = plan else {
            unreachable!("CREATE SECRET plan")
        };
        let payload = match self.extract_secret(ctx.session(), &mut plan.secret.secret_as) {
            Ok(payload) => payload,
            Err(error) => return ctx.retire(Err(error)),
        };
        let id = match self.allocate_user_id().await {
            Ok(id) => id,
            Err(error) => return ctx.retire(Err(error)),
        };
        command.allocate_create(id, payload);
        self.sequence_ddl_commit(PendingDdlCommit::statement(
            ctx,
            crate::ExecuteResponse::CreatedSecret,
            vec![catalog::command::CatalogCommand::CreateSecret(Arc::new(
                command,
            ))],
        ))
        .await;
    }

    pub(super) async fn sequence_create_connection_command(
        &mut self,
        mut ctx: ExecuteContext,
        statement: Arc<mz_sql::ast::Statement<mz_sql::ast::Raw>>,
        params: mz_sql::plan::Params,
    ) {
        let mut command = catalog::command::connection::ConnectionStatement::new(
            statement,
            params,
            ctx.session().meta(),
        );
        let compiled = match command.compile_create(self.catalog().state()) {
            Ok(compiled) => compiled,
            Err(error) => return ctx.retire(Err(error)),
        };
        let plan = mz_sql::plan::Plan::CreateConnection(compiled.plan);
        if let Err(error) = self.prepare_command_execution(&mut ctx, &plan) {
            return ctx.retire(Err(error));
        }
        let id = match self.allocate_user_id().await {
            Ok(id) => id,
            Err(error) => return ctx.retire(Err(error)),
        };
        command.allocate_create(id);
        self.sequence_ddl_commit(PendingDdlCommit::statement(
            ctx,
            crate::ExecuteResponse::CreatedConnection,
            vec![catalog::command::CatalogCommand::CreateConnection(
                Arc::new(command),
            )],
        ))
        .await;
    }

    #[instrument]
    pub(super) async fn sequence_create_view_command(
        &mut self,
        mut ctx: ExecuteContext,
        statement: Arc<mz_sql::ast::Statement<mz_sql::ast::Raw>>,
        params: mz_sql::plan::Params,
    ) {
        ctx.finish_ddl_on_coordinator = true;
        let mut command =
            catalog::command::view::ViewStatement::new(statement, params, ctx.session().meta());
        let compiled = match command.compile_create(self.catalog().state()) {
            Ok(compiled) => compiled,
            Err(error) => return ctx.retire(Err(error)),
        };
        if let Err(error) = self.prepare_command_execution(
            &mut ctx,
            &mz_sql::plan::Plan::CreateView(compiled.plan.clone()),
        ) {
            return ctx.retire(Err(error));
        }
        let id = match self.allocate_user_id().await {
            Ok(id) => id,
            Err(error) => return ctx.retire(Err(error)),
        };
        command.allocate_create(id);
        let request = command.preparation(self.catalog().state(), &compiled);
        let conn_id = ctx.session().conn_id().clone();
        let (tx, rx) = tokio::sync::watch::channel(false);
        if let Some((_, previous)) = self
            .connection_cancel_watches
            .insert(conn_id, (tx, rx.clone()))
        {
            if *previous.borrow() {
                return ctx.retire(Err(AdapterError::Canceled));
            }
        }
        let mut pending = PendingDdlCommit::statement(
            ctx,
            crate::ExecuteResponse::CreatedView,
            vec![catalog::command::CatalogCommand::CreateView(Arc::new(
                command,
            ))],
        );
        pending.cancellation = Some(rx);
        self.prepare_view_command(pending, 0, request);
    }

    pub(super) async fn sequence_drop_objects_command(
        &mut self,
        mut ctx: ExecuteContext,
        statement: Arc<mz_sql::ast::Statement<mz_sql::ast::Raw>>,
        params: mz_sql::plan::Params,
    ) {
        ctx.finish_ddl_on_coordinator = true;
        let mut command =
            catalog::command::drop::DropStatement::new(statement, params, ctx.session().meta());
        let plan = match command.plan(self.catalog().state()) {
            Ok(plan) => plan,
            Err(error) => {
                ctx.session()
                    .add_notices(command.notices().iter().cloned().map(Into::into));
                return ctx.retire(Err(error));
            }
        };
        let response = match &plan {
            mz_sql::plan::Plan::DropObjects(plan) => {
                crate::ExecuteResponse::DroppedObject(plan.object_type)
            }
            mz_sql::plan::Plan::DropOwned(_) => crate::ExecuteResponse::DroppedOwned,
            _ => unreachable!("drop plan validated"),
        };
        if let Err(error) = self.prepare_command_execution(&mut ctx, &plan) {
            ctx.session()
                .add_notices(command.notices().iter().cloned().map(Into::into));
            return ctx.retire(Err(error));
        }
        self.sequence_ddl_commit(PendingDdlCommit::statement(
            ctx,
            response,
            vec![catalog::command::CatalogCommand::DropObjects(Arc::new(
                command,
            ))],
        ))
        .await;
    }

    pub(super) async fn sequence_create_table_command(
        &mut self,
        mut ctx: ExecuteContext,
        statement: Arc<mz_sql::ast::Statement<mz_sql::ast::Raw>>,
        params: mz_sql::plan::Params,
    ) {
        ctx.finish_ddl_on_coordinator = true;
        let mut command =
            catalog::command::table::TableStatement::new(statement, params, ctx.session().meta());
        let compiled = match command.compile_create(self.catalog().state()) {
            Ok(compiled) => compiled,
            Err(error) => return ctx.retire(Err(error)),
        };
        if let Err(error) = self
            .prepare_command_execution(&mut ctx, &mz_sql::plan::Plan::CreateTable(compiled.plan))
        {
            return ctx.retire(Err(error));
        }
        let id = match self.allocate_user_id().await {
            Ok(id) => id,
            Err(error) => return ctx.retire(Err(error)),
        };
        command.allocate_create(id);
        self.sequence_ddl_commit(PendingDdlCommit::statement(
            ctx,
            crate::ExecuteResponse::CreatedTable,
            vec![catalog::command::CatalogCommand::CreateTable(Arc::new(
                command,
            ))],
        ))
        .await;
    }

    pub(super) async fn sequence_create_webhook_command(
        &mut self,
        mut ctx: ExecuteContext,
        statement: Arc<mz_sql::ast::Statement<mz_sql::ast::Raw>>,
        params: mz_sql::plan::Params,
    ) {
        ctx.finish_ddl_on_coordinator = true;
        let mut command = catalog::command::webhook::WebhookStatement::new(
            statement,
            params,
            ctx.session().meta(),
        );
        let admission = command
            .plan(self.catalog().state())
            .and_then(|(plan, _)| self.prepare_command_execution(&mut ctx, &plan));
        if let Err(error) = admission {
            ctx.session()
                .add_notices(command.notices().iter().cloned().map(Into::into));
            return ctx.retire(Err(error));
        }
        let id = match self.allocate_user_id().await {
            Ok(id) => id,
            Err(error) => {
                ctx.session()
                    .add_notices(command.notices().iter().cloned().map(Into::into));
                return ctx.retire(Err(error));
            }
        };
        command.allocate_create(id);
        let response = if command.is_table() {
            crate::ExecuteResponse::CreatedTable
        } else {
            crate::ExecuteResponse::CreatedSource
        };
        self.sequence_ddl_commit(PendingDdlCommit::statement(
            ctx,
            response,
            vec![catalog::command::CatalogCommand::CreateWebhook(Arc::new(
                command,
            ))],
        ))
        .await;
    }

    fn prepare_webhook_command(
        &self,
        mut pending: PendingDdlCommit,
        index: usize,
        request: Box<mz_sql::plan::WebhookValidation>,
    ) {
        let failures = self.metrics.webhook_validation_reduce_failures.clone();
        let tx = self.internal_cmd_tx.clone();
        let otel_ctx = OpenTelemetryContext::obtain();
        task::spawn(
            || "ddl_webhook_preparation",
            async move {
                let mut cancellation = pending
                    .cancellation
                    .clone()
                    .expect("webhook preparation is cancelable");
                tokio::select! {
                    response = async {
                        let mut validation = (*request).clone();
                        let expression = validation.reduce_expression().await
                            .map(|()| validation.expression);
                        if let Err(reason) = &expression {
                            failures.with_label_values(&[reason]).inc();
                        }
                        fail::fail_point!("catalog_webhook_preparation_complete");
                    catalog_preparation_test_pause("catalog_webhook_preparation_ready").await;
                        catalog::command::webhook::WebhookResponse { request: *request, expression }
                    } => {
                        pending.responses.insert(
                            index, catalog::CommandResponse::Webhook(Box::new(response)),
                        );
                    }
                    _ = cancellation.wait_for(|canceled| *canceled) => {}
                }
                if let Err(error) = tx.send(Message::DdlCommandsReady {
                    pending,
                    otel_ctx,
                    enqueued_at: Instant::now(),
                }) {
                    warn!(
                        "internal_cmd_rx dropped before webhook preparation completed: {error:?}"
                    );
                }
            }
            .instrument(tracing::Span::current()),
        );
    }

    pub(super) async fn sequence_apply_replacement_command(
        &mut self,
        mut ctx: ExecuteContext,
        statement: Arc<mz_sql::ast::Statement<mz_sql::ast::Raw>>,
        params: mz_sql::plan::Params,
    ) {
        ctx.finish_ddl_on_coordinator = true;
        let mut command = catalog::command::replacement::ReplacementStatement::new(
            statement,
            params,
            ctx.session().meta(),
        );
        let plan = match command.plan(self.catalog().state()) {
            Ok(plan) => plan,
            Err(error) => {
                ctx.session().add_notices(
                    command
                        .notices()
                        .iter()
                        .cloned()
                        .map(crate::AdapterNotice::PlanNotice),
                );
                return ctx.retire(Err(error));
            }
        };
        if let Err(error) = self.prepare_command_execution(&mut ctx, &plan) {
            ctx.session().add_notices(
                command
                    .notices()
                    .iter()
                    .cloned()
                    .map(crate::AdapterNotice::PlanNotice),
            );
            return ctx.retire(Err(error));
        }
        self.sequence_ddl_commit(PendingDdlCommit::statement(
            ctx,
            crate::ExecuteResponse::AlteredObject(mz_sql::catalog::ObjectType::MaterializedView),
            vec![catalog::command::CatalogCommand::ApplyReplacement(
                Arc::new(command),
            )],
        ))
        .await;
    }

    pub(super) async fn sequence_alter_sink_command(
        &mut self,
        mut ctx: ExecuteContext,
        statement: Arc<mz_sql::ast::Statement<mz_sql::ast::Raw>>,
        params: mz_sql::plan::Params,
    ) {
        ctx.finish_ddl_on_coordinator = true;
        let mut command = catalog::command::sink::AlterSinkStatement::new(
            statement,
            params,
            ctx.session().meta(),
        );
        let plan = match command.plan(self.catalog().state()) {
            Ok(plan) => plan,
            Err(error) => {
                ctx.session().add_notices(
                    command
                        .notices()
                        .iter()
                        .cloned()
                        .map(crate::AdapterNotice::PlanNotice),
                );
                return ctx.retire(Err(error));
            }
        };
        if let Err(error) = self.prepare_command_execution(&mut ctx, &plan) {
            ctx.session().add_notices(
                command
                    .notices()
                    .iter()
                    .cloned()
                    .map(crate::AdapterNotice::PlanNotice),
            );
            return ctx.retire(Err(error));
        }
        self.sequence_ddl_commit(PendingDdlCommit::statement(
            ctx,
            crate::ExecuteResponse::AlteredObject(mz_sql::catalog::ObjectType::Sink),
            vec![catalog::command::CatalogCommand::AlterSink(Arc::new(
                command,
            ))],
        ))
        .await;
    }

    #[instrument]
    pub(super) async fn sequence_metadata_command(
        &mut self,
        mut ctx: ExecuteContext,
        statement: Arc<mz_sql::ast::Statement<mz_sql::ast::Raw>>,
        params: mz_sql::plan::Params,
    ) {
        ctx.finish_ddl_on_coordinator = true;
        let mut command = catalog::command::metadata::MetadataStatement::new(
            statement,
            params,
            ctx.session().meta(),
        );
        let (plan, _, _) = match command.plan(self.catalog().state()) {
            Ok(compiled) => compiled,
            Err(error) => return ctx.retire(Err(error)),
        };
        if let Err(error) = self.prepare_command_execution(&mut ctx, &plan) {
            return ctx.retire(Err(error));
        }
        // An ADD COLUMN no-op can become a mutation when replay sees a new table.
        if command.requires_ids() {
            let ids = match self.allocate_user_id().await {
                Ok(ids) => ids,
                Err(error) => return ctx.retire(Err(error)),
            };
            command.allocate_ids(ids);
        }
        let response = match plan {
            mz_sql::plan::Plan::CreateRole(_) => crate::ExecuteResponse::CreatedRole,
            mz_sql::plan::Plan::AlterRole(_) => crate::ExecuteResponse::AlteredRole,
            mz_sql::plan::Plan::GrantRole(_) => crate::ExecuteResponse::GrantedRole,
            mz_sql::plan::Plan::RevokeRole(_) => crate::ExecuteResponse::RevokedRole,
            mz_sql::plan::Plan::AlterOwner(plan) => {
                crate::ExecuteResponse::AlteredObject(plan.object_type)
            }
            mz_sql::plan::Plan::ReassignOwned(_) => crate::ExecuteResponse::ReassignOwned,
            mz_sql::plan::Plan::GrantPrivileges(_) => crate::ExecuteResponse::GrantedPrivilege,
            mz_sql::plan::Plan::RevokePrivileges(_) => crate::ExecuteResponse::RevokedPrivilege,
            mz_sql::plan::Plan::AlterDefaultPrivileges(_) => {
                crate::ExecuteResponse::AlteredDefaultPrivileges
            }
            mz_sql::plan::Plan::AlterSystemSet(_)
            | mz_sql::plan::Plan::AlterSystemReset(_)
            | mz_sql::plan::Plan::AlterSystemResetAll(_) => {
                crate::ExecuteResponse::AlteredSystemConfiguration
            }
            mz_sql::plan::Plan::AlterRetainHistory(plan) => {
                crate::ExecuteResponse::AlteredObject(plan.object_type)
            }
            mz_sql::plan::Plan::AlterNoop(plan) => {
                crate::ExecuteResponse::AlteredObject(plan.object_type)
            }
            mz_sql::plan::Plan::Comment(_) => crate::ExecuteResponse::Comment,
            mz_sql::plan::Plan::CreateType(_) => crate::ExecuteResponse::CreatedType,
            mz_sql::plan::Plan::AlterTableAddColumn(_) => {
                crate::ExecuteResponse::AlteredObject(mz_sql::catalog::ObjectType::Table)
            }
            mz_sql::plan::Plan::CreateQueryPolicy(_) => crate::ExecuteResponse::CreatedQueryPolicy,
            mz_sql::plan::Plan::AlterQueryPolicy(_) => {
                crate::ExecuteResponse::AlteredObject(mz_sql::catalog::ObjectType::QueryPolicy)
            }
            mz_sql::plan::Plan::CreateNetworkPolicy(_) => {
                crate::ExecuteResponse::CreatedNetworkPolicy
            }
            mz_sql::plan::Plan::AlterNetworkPolicy(_) => {
                crate::ExecuteResponse::AlteredObject(mz_sql::catalog::ObjectType::NetworkPolicy)
            }
            _ => unreachable!("metadata plan validated"),
        };
        self.sequence_ddl_commit(PendingDdlCommit::statement(
            ctx,
            response,
            vec![catalog::command::CatalogCommand::Metadata(Arc::new(
                command,
            ))],
        ))
        .await;
    }

    #[instrument]
    pub(super) async fn sequence_alter_cluster_command(
        &mut self,
        mut ctx: ExecuteContext,
        statement: Arc<mz_sql::ast::Statement<mz_sql::ast::Raw>>,
        params: mz_sql::plan::Params,
    ) {
        ctx.finish_ddl_on_coordinator = true;
        let mut command = catalog::command::cluster::alter::AlterClusterStatement::new(
            statement,
            params,
            ctx.session().meta(),
        );
        let prepared = command
            .plan(self.catalog().state())
            .and_then(|plan| self.prepare_command_execution(&mut ctx, &plan));
        if let Err(error) = prepared {
            ctx.session().add_notices(
                command
                    .notices()
                    .iter()
                    .cloned()
                    .map(crate::AdapterNotice::PlanNotice),
            );
            return ctx.retire(Err(error));
        }
        self.sequence_ddl_commit(PendingDdlCommit::statement(
            ctx,
            crate::ExecuteResponse::AlteredObject(mz_sql::catalog::ObjectType::Cluster),
            vec![catalog::command::CatalogCommand::AlterCluster(Arc::new(
                command,
            ))],
        ))
        .await;
    }

    pub(super) async fn sequence_create_cluster_command(
        &mut self,
        mut ctx: ExecuteContext,
        statement: Arc<mz_sql::ast::Statement<mz_sql::ast::Raw>>,
        params: mz_sql::plan::Params,
    ) {
        ctx.finish_ddl_on_coordinator = true;
        let mut command = catalog::command::cluster::ClusterStatement::new(
            statement,
            params,
            ctx.session().meta(),
        );
        let prepared = async {
            let plan = command.plan(self.catalog().state())?;
            self.prepare_command_execution(&mut ctx, &plan)?;
            let response = match plan {
                mz_sql::plan::Plan::CreateCluster(_) => {
                    let ts = self.get_catalog_write_ts().await;
                    command.allocate_cluster(self.catalog().allocate_user_cluster_id(ts).await?);
                    crate::ExecuteResponse::CreatedCluster
                }
                mz_sql::plan::Plan::CreateClusterReplica(_) => {
                    crate::ExecuteResponse::CreatedClusterReplica
                }
                _ => unreachable!("cluster plan validated"),
            };
            Ok::<_, AdapterError>(response)
        }
        .await;
        let response = match prepared {
            Ok(response) => response,
            Err(error) => {
                ctx.session().add_notices(
                    command
                        .notices()
                        .iter()
                        .cloned()
                        .map(crate::AdapterNotice::PlanNotice),
                );
                return ctx.retire(Err(error));
            }
        };
        self.sequence_ddl_commit(PendingDdlCommit::statement(
            ctx,
            response,
            vec![catalog::command::CatalogCommand::CreateCluster(Arc::new(
                command,
            ))],
        ))
        .await;
    }

    #[instrument]
    pub(super) async fn sequence_create_namespace_command(
        &mut self,
        mut ctx: ExecuteContext,
        statement: Arc<mz_sql::ast::Statement<mz_sql::ast::Raw>>,
        params: mz_sql::plan::Params,
    ) {
        ctx.finish_ddl_on_coordinator = true;
        let command = catalog::command::namespace::NamespaceStatement::new(
            statement,
            params,
            ctx.session().meta(),
        );
        let (plan, _) = match command.plan(self.catalog().state()) {
            Ok(compiled) => compiled,
            Err(error) => return ctx.retire(Err(error)),
        };
        if let Err(error) = self.prepare_command_execution(&mut ctx, &plan) {
            return ctx.retire(Err(error));
        }
        let response = match plan {
            mz_sql::plan::Plan::CreateDatabase(_) => crate::ExecuteResponse::CreatedDatabase,
            mz_sql::plan::Plan::CreateSchema(_) => crate::ExecuteResponse::CreatedSchema,
            _ => unreachable!("namespace plan validated"),
        };
        self.sequence_ddl_commit(PendingDdlCommit::statement(
            ctx,
            response,
            vec![catalog::command::CatalogCommand::CreateNamespace(Arc::new(
                command,
            ))],
        ))
        .await;
    }

    #[instrument]
    pub(super) async fn sequence_create_compute_command(
        &mut self,
        mut ctx: ExecuteContext,
        statement: Arc<mz_sql::ast::Statement<mz_sql::ast::Raw>>,
        params: mz_sql::plan::Params,
    ) {
        ctx.finish_ddl_on_coordinator = true;
        let mut command = catalog::command::compute::ComputeStatement::new(
            statement,
            params,
            ctx.session().meta(),
        );
        let compiled = match command.compile_create(self.catalog().state()) {
            Ok(compiled) => compiled,
            Err(error) => return ctx.retire(Err(error)),
        };
        let response = match &compiled.plan {
            mz_sql::plan::Plan::CreateIndex(_) => crate::ExecuteResponse::CreatedIndex,
            mz_sql::plan::Plan::CreateMetricSink(_) => crate::ExecuteResponse::CreatedMetricSink,
            _ => unreachable!("validated compute statement"),
        };
        if let Err(error) = self.prepare_command_execution(&mut ctx, &compiled.plan) {
            return ctx.retire(Err(error));
        }
        let ids = match self.allocate_user_id().await {
            Ok(ids) => ids,
            Err(error) => return ctx.retire(Err(error)),
        };
        command.allocate_create(ids);
        let request = match command.initial_preparation(
            self.catalog().state(),
            &self.controller.compute,
            &compiled,
        ) {
            Ok(request) => request,
            Err(error) => return ctx.retire(Err(error)),
        };
        let (tx, rx) = tokio::sync::watch::channel(false);
        if let Some((_, previous)) = self
            .connection_cancel_watches
            .insert(ctx.session().conn_id().clone(), (tx, rx.clone()))
        {
            if *previous.borrow() {
                return ctx.retire(Err(AdapterError::Canceled));
            }
        }
        let mut pending = PendingDdlCommit::statement(
            ctx,
            response,
            vec![catalog::command::CatalogCommand::CreateCompute(Arc::new(
                command,
            ))],
        );
        pending.cancellation = Some(rx);
        self.prepare_compute_command(pending, 0, request);
    }

    pub(super) async fn sequence_create_materialized_view_command(
        &mut self,
        mut ctx: ExecuteContext,
        mut command: materialized_view::MaterializedViewStatement,
    ) {
        ctx.finish_ddl_on_coordinator = true;
        let compiled = match command.compile_create(self.catalog().state()) {
            Ok(compiled) => compiled,
            Err(error) => return ctx.retire(Err(error)),
        };
        if let Err(error) = self.prepare_command_execution(
            &mut ctx,
            &mz_sql::plan::Plan::CreateMaterializedView(compiled.plan.clone()),
        ) {
            return ctx.retire(Err(error));
        }
        let ids = match self.allocate_user_id().await {
            Ok(ids) => ids,
            Err(error) => return ctx.retire(Err(error)),
        };
        command.allocate_create(ids);
        let work = match command.initial_preparation(
            self.catalog().state(),
            &self.controller.compute,
            &compiled,
        ) {
            Ok(work) => work,
            Err(error) => return ctx.retire(Err(error)),
        };
        let (tx, rx) = tokio::sync::watch::channel(false);
        if let Some((_, previous)) = self
            .connection_cancel_watches
            .insert(ctx.session().conn_id().clone(), (tx, rx.clone()))
        {
            if *previous.borrow() {
                return ctx.retire(Err(AdapterError::Canceled));
            }
        }
        let mut pending = PendingDdlCommit::statement(
            ctx,
            crate::ExecuteResponse::CreatedMaterializedView,
            vec![catalog::command::CatalogCommand::CreateMaterializedView(
                Arc::new(command),
            )],
        );
        pending.cancellation = Some(rx);
        self.prepare_materialized_view_command(pending, 0, work);
    }

    fn finalize_materialized_view_command(
        &mut self,
        pending: &PendingDdlCommit,
        work: &materialized_view::MaterializedViewFinalization,
    ) -> Result<materialized_view::MaterializedViewFrontiers, AdapterError> {
        // Finalization reads live controllers, so it cannot finalize a candidate
        // containing earlier, unpublished commands. MV creation is single-statement.
        assert!(matches!(
            pending.context,
            DdlCommitContext::Statement { .. }
        ));
        assert_eq!(pending.commands.len(), 1);
        if let Some(id) = work.plan.materialized_view.replacement_target {
            let entry = self.catalog().get_entry(&id);
            let target = entry.materialized_view().ok_or_else(|| {
                AdapterError::internal(
                    "create materialized view",
                    "replacement target is not a materialized view",
                )
            })?;
            if self.materialized_view_sealed(entry) {
                return Err(AdapterError::ReplaceMaterializedViewSealed {
                    name: entry.name().item.clone(),
                });
            }
            let diff = target.desc.latest().diff(&work.desc);
            if !diff.is_empty() {
                return Err(AdapterError::ReplacementSchemaMismatch(diff));
            }
        }
        let mut holds = self
            .txn_read_holds
            .get(pending.conn_id())
            .map(|holds| holds.subset(&work.imports))
            .unwrap_or_default();
        let missing = work.imports.difference(&holds.id_bundle());
        let additional = self.acquire_read_holds(&missing);
        holds.storage_holds.extend(additional.storage_holds);
        holds.compute_holds.extend(additional.compute_holds);
        let schedule = work.plan.materialized_view.refresh_schedule.as_ref();
        if let Some(schedule) = schedule {
            let since = holds.least_valid_read();
            for timestamp in &schedule.ats {
                if !since.less_equal(timestamp) {
                    return Err(AdapterError::InputNotReadableAtRefreshAtTime(
                        *timestamp, since,
                    ));
                }
            }
        }
        let (dataflow_as_of, storage_as_of, until) =
            self.select_timestamps(work.imports.clone(), schedule, &holds)?;
        // Acquire the new input holds before releasing obsolete ones. Transaction
        // cleanup owns these capabilities through publication or cancellation.
        self.txn_read_holds.insert(pending.conn_id().clone(), holds);
        Ok(materialized_view::MaterializedViewFrontiers {
            dataflow_as_of,
            storage_as_of,
            until,
        })
    }

    fn prepare_materialized_view_command(
        &self,
        mut pending: PendingDdlCommit,
        index: usize,
        request: materialized_view::MaterializedViewWork,
    ) {
        let repeated = !pending.preparations_started.insert(index);
        let phase = if request.prepared.is_some() {
            "materialized_view_notice_refresh"
        } else if repeated {
            "materialized_view_repreparation"
        } else {
            "materialized_view_preparation"
        };
        let canceled_phase = "materialized_view_preparation_canceled";
        let duration = self
            .metrics
            .catalog_transact_phase_seconds
            .with_label_values(&[phase]);
        let canceled = self
            .metrics
            .catalog_transact_phase_seconds
            .with_label_values(&[canceled_phase]);
        let started = Instant::now();
        let future = request.execute(
            self.catalog(),
            self.optimizer_metrics(),
            Arc::clone(&self.transient_id_gen),
            pending.conn_id().clone(),
        );
        let tx = self.internal_cmd_tx.clone();
        let otel_ctx = OpenTelemetryContext::obtain();
        task::spawn(
            || "ddl_materialized_view_preparation",
            async move {
                let mut cancellation = pending
                    .cancellation
                    .clone()
                    .expect("materialized view preparation is cancelable");
                tokio::select! {
                    response = future => {
                        pending.responses.insert(
                            index, catalog::CommandResponse::MaterializedView(
                                materialized_view::MaterializedViewResponse::Prepared(response),
                            ),
                        );
                    }
                    _ = cancellation.wait_for(|canceled| *canceled) => {
                        canceled.observe(started.elapsed().as_secs_f64());
                    }
                }
                duration.observe(started.elapsed().as_secs_f64());
                if let Err(error) = tx.send(Message::DdlCommandsReady {
                    pending,
                    otel_ctx,
                    enqueued_at: Instant::now(),
                }) {
                    warn!(
                        "internal_cmd_rx dropped before materialized view preparation completed: {error:?}"
                    );
                }
            }
            .instrument(tracing::Span::current()),
        );
    }

    fn prepare_compute_command(
        &self,
        mut pending: PendingDdlCommit,
        index: usize,
        request: catalog::command::compute::ComputeWork,
    ) {
        let repeated = !pending.preparations_started.insert(index);
        let (phase, canceled_phase) = request.phases(repeated);
        let duration = self
            .metrics
            .catalog_transact_phase_seconds
            .with_label_values(&[phase]);
        let canceled = self
            .metrics
            .catalog_transact_phase_seconds
            .with_label_values(&[canceled_phase]);
        let started = Instant::now();
        let future = request.execute(
            self.catalog(),
            self.optimizer_metrics(),
            Arc::clone(&self.transient_id_gen),
        );
        let tx = self.internal_cmd_tx.clone();
        let otel_ctx = OpenTelemetryContext::obtain();
        task::spawn(
            || "ddl_compute_preparation",
            async move {
                let mut cancellation = pending
                    .cancellation
                    .clone()
                    .expect("compute preparation is cancelable");
                tokio::select! {
                    response = future => {
                        pending.responses.insert(
                            index, catalog::CommandResponse::Compute(response),
                        );
                    }
                    _ = cancellation.wait_for(|canceled| *canceled) => {
                        canceled.observe(started.elapsed().as_secs_f64());
                    }
                }
                duration.observe(started.elapsed().as_secs_f64());
                if let Err(error) = tx.send(Message::DdlCommandsReady {
                    pending,
                    otel_ctx,
                    enqueued_at: Instant::now(),
                }) {
                    warn!(
                        "internal_cmd_rx dropped before compute preparation completed: {error:?}"
                    );
                }
            }
            .instrument(tracing::Span::current()),
        );
    }

    fn prepare_view_command(
        &self,
        mut pending: PendingDdlCommit,
        index: usize,
        request: catalog::command::view::ViewPreparation,
    ) {
        let phase = if pending.preparations_started.insert(index) {
            "view_preparation"
        } else {
            "view_repreparation"
        };
        let duration = self
            .metrics
            .catalog_transact_phase_seconds
            .with_label_values(&[phase]);
        let canceled = self
            .metrics
            .catalog_transact_phase_seconds
            .with_label_values(&["view_preparation_canceled"]);
        let started = Instant::now();
        let future = request.execute(self.catalog(), self.optimizer_metrics());
        let tx = self.internal_cmd_tx.clone();
        let otel_ctx = OpenTelemetryContext::obtain();
        task::spawn(
            || "ddl_view_preparation",
            async move {
                let mut cancellation = pending
                    .cancellation
                    .clone()
                    .expect("view preparation is cancelable");
                tokio::select! {
                    response = async {
                        let response = future.await;
                        catalog_preparation_test_pause("catalog_view_preparation_ready").await;
                        response
                    } => {
                        pending.responses.insert(index, catalog::CommandResponse::View(response));
                    }
                    _ = cancellation.wait_for(|canceled| *canceled) => {
                        canceled.observe(started.elapsed().as_secs_f64());
                    }
                }
                duration.observe(started.elapsed().as_secs_f64());
                if let Err(error) = tx.send(Message::DdlCommandsReady {
                    pending,
                    otel_ctx,
                    enqueued_at: Instant::now(),
                }) {
                    warn!("internal_cmd_rx dropped before view preparation completed: {error:?}");
                }
            }
            .instrument(tracing::Span::current()),
        );
    }

    pub(super) async fn sequence_alter_connection_command(
        &mut self,
        mut ctx: ExecuteContext,
        statement: Arc<mz_sql::ast::Statement<mz_sql::ast::Raw>>,
        params: mz_sql::plan::Params,
    ) {
        let command = catalog::command::connection::ConnectionStatement::new(
            statement,
            params,
            ctx.session().meta(),
        );
        let compiled = match command.compile_alter(self.catalog().state()) {
            Ok(compiled) => compiled,
            Err(error) => return ctx.retire(Err(error)),
        };
        if let Err(error) = self.prepare_command_execution(&mut ctx, &compiled.plan) {
            return ctx.retire(Err(error));
        }
        self.sequence_ddl_commit(PendingDdlCommit::statement(
            ctx,
            crate::ExecuteResponse::AlteredObject(mz_sql::catalog::ObjectType::Connection),
            vec![catalog::command::CatalogCommand::AlterConnection(Arc::new(
                command,
            ))],
        ))
        .await;
    }

    pub(super) async fn sequence_storage_statement(
        &mut self,
        mut ctx: ExecuteContext,
        statement: Arc<mz_sql::ast::Statement<mz_sql::ast::Raw>>,
        params: mz_sql::plan::Params,
    ) {
        ctx.finish_ddl_on_coordinator = true;
        let statement = catalog::command::storage_statement::StorageStatement::new(
            statement,
            params,
            ctx.session().meta(),
            (self.catalog().config().now)(),
        );
        let (_, cancellation) = self
            .connection_cancel_watches
            .entry(ctx.session().conn_id().clone())
            .or_insert_with(|| tokio::sync::watch::channel(false));
        let pending = PendingStorageStatement {
            ctx,
            statement,
            cancellation: cancellation.clone(),
        };
        self.sequence_storage_statement_ready(pending, None).await;
    }

    pub(super) async fn sequence_storage_statement_ready(
        &mut self,
        mut pending: PendingStorageStatement,
        mut response: Option<mz_sql::pure::StoragePreparationResponse>,
    ) {
        use catalog::command::storage_statement::{StorageCommand, StorageResolution};
        if *pending.cancellation.borrow() || pending.cancellation.has_changed().is_err() {
            return pending.ctx.retire(Err(AdapterError::Canceled));
        }
        if self.controller.read_only() {
            return pending.ctx.retire(Err(AdapterError::ReadOnly));
        }
        let compiled = loop {
            let state = pending
                .ctx
                .session()
                .transaction()
                .catalog_state()
                .unwrap_or_else(|| self.catalog().state());
            let result = match response.take() {
                Some(response) => pending.statement.finish(state, response),
                None => pending.statement.resolve(state),
            };
            match result {
                Err(error) => return pending.ctx.retire(Err(error)),
                Ok(StorageResolution::Ready(compiled)) => break compiled,
                Ok(StorageResolution::Allocate(keys)) => {
                    let ids = match self.allocate_user_ids(u64::cast_from(keys.len())).await {
                        Ok(ids) => ids,
                        Err(error) => return pending.ctx.retire(Err(error)),
                    };
                    pending.statement.record_ids(keys, ids);
                }
                Ok(StorageResolution::Prepare(request)) => {
                    let conn_id = pending.ctx.session().conn_id().clone();
                    let config = self.controller.storage.config().clone();
                    let tx = self.internal_cmd_tx.clone();
                    let otel_ctx = OpenTelemetryContext::obtain();
                    task::spawn(|| "ddl_statement_preparation", async move {
                        let response = request.execute(&config).await;
                        tracing::debug!(
                            target: "mz_adapter::catalog_preparation",
                            %conn_id, kind = "purification", "catalog preparation complete"
                        );
                        catalog_preparation_test_pause("catalog_purification_ready").await;
                        if let Err(error) = tx.send(Message::StorageStatementReady {
                            pending, response, otel_ctx,
                        }) {
                            warn!("internal_cmd_rx dropped before source preparation completed: {error:?}");
                        }
                    }.instrument(tracing::Span::current()));
                    return;
                }
            }
        };
        let mut ctx = pending.ctx;
        if let Err(error) = self.prepare_command_execution(&mut ctx, &compiled.plan) {
            return ctx.retire(Err(error));
        }
        let response = match &compiled.plan {
            mz_sql::plan::Plan::CreateSources(_) => crate::ExecuteResponse::CreatedSource,
            mz_sql::plan::Plan::CreateSink(_) => crate::ExecuteResponse::CreatedSink,
            mz_sql::plan::Plan::CreateTable(_) => crate::ExecuteResponse::CreatedTable,
            mz_sql::plan::Plan::AlterSource(_)
            | mz_sql::plan::Plan::AlterSourceTimestampInterval(_) => {
                crate::ExecuteResponse::AlteredObject(mz_sql::catalog::ObjectType::Source)
            }
            mz_sql::plan::Plan::AlterNoop(plan) => {
                crate::ExecuteResponse::AlteredObject(plan.object_type)
            }
            _ => unreachable!("source command plan"),
        };
        if ctx.session().transaction().is_ddl() {
            let ts = self.get_local_write_ts().await.timestamp;
            let TransactionOps::DDL {
                commands: _,
                state,
                snapshot,
            } = &ctx
                .session()
                .transaction()
                .inner()
                .expect("DDL transaction")
                .ops
            else {
                unreachable!("DDL transaction")
            };
            let staged = match self
                .catalog()
                .stage_storage_statement(
                    pending.statement,
                    *compiled,
                    (state, snapshot),
                    self.active_conns.get(ctx.session().conn_id()),
                    ts,
                )
                .await
            {
                Ok(staged) => staged,
                Err(error) => return ctx.retire(Err(error)),
            };
            let command = catalog::command::CatalogCommand::Storage(Arc::new(staged.command));
            if let Err(error) = ctx
                .session_mut()
                .transaction_mut()
                .add_ops(TransactionOps::DDL {
                    commands: vec![command.clone()],
                    state: staged.state,
                    snapshot: staged.snapshot,
                })
            {
                return ctx.retire(Err(error));
            }
            self.emit_command_notices(ctx.session(), &command);
            ctx.retire(Ok(response));
        } else {
            let command = catalog::command::CatalogCommand::Storage(Arc::new(
                StorageCommand::unobserved(pending.statement, *compiled),
            ));
            self.sequence_ddl_commit(PendingDdlCommit::statement(ctx, response, vec![command]))
                .await;
        }
    }

    fn emit_command_notices(&self, session: &Session, command: &catalog::command::CatalogCommand) {
        session.add_notices(command.notices().iter().cloned().map(Into::into));
        if let catalog::command::CatalogCommand::Metadata(command) = command {
            session.add_notices(command.compilation_notices().iter().cloned());
            session.add_notices(command.adapter_notices().iter().cloned());
        }
        if let catalog::command::CatalogCommand::DropObjects(command) = command {
            session.add_notices(command.adapter_notices().iter().cloned());
        }
        if let catalog::command::CatalogCommand::CreateCompute(command) = command {
            if let Some(name) = command.skipped_name() {
                session.add_notice(crate::AdapterNotice::ObjectAlreadyExists {
                    name: name.to_owned(),
                    ty: command.object_type(),
                });
            } else {
                crate::coord::sequencer::emit_optimizer_notices(
                    &*self.catalog,
                    session,
                    command.optimizer_notices(),
                );
            }
        }
        if let catalog::command::CatalogCommand::CreateMaterializedView(command) = command {
            if let Some(name) = command.skipped_name() {
                session.add_notice(crate::AdapterNotice::ObjectAlreadyExists {
                    name: name.to_owned(),
                    ty: "materialized view",
                });
            } else {
                crate::coord::sequencer::emit_optimizer_notices(
                    &*self.catalog,
                    session,
                    command.optimizer_notices(),
                );
            }
        }
        if let catalog::command::CatalogCommand::AlterCluster(command) = command {
            session.add_notices(command.success_notices().iter().cloned());
        }
        if let catalog::command::CatalogCommand::CreateCluster(command) = command {
            if let Some(notice) = command.skipped_notice() {
                session.add_notice(notice);
            } else if let Some(cluster_id) = command.replica_cluster() {
                self.notify_single_replica_sources(
                    session,
                    self.catalog().get_cluster(cluster_id),
                    None,
                );
            }
        }
        if let catalog::command::CatalogCommand::CreateNamespace(command) = command {
            if let Some(notice) = command.skipped_notice() {
                session.add_notice(notice);
            }
        }
        if let catalog::command::CatalogCommand::CreateWebhook(command) = command {
            if let Some(name) = command.skipped_name() {
                session.add_notice(crate::AdapterNotice::ObjectAlreadyExists {
                    name: name.to_owned(),
                    ty: if command.is_table() {
                        "table"
                    } else {
                        "source"
                    },
                });
            } else if let Some(id) = command.created_id()
                && let Some(url) = self.catalog().state().try_get_webhook_url(&id)
            {
                session.add_notice(crate::AdapterNotice::WebhookSourceCreated { url });
            }
        }
        if let catalog::command::CatalogCommand::CreateTable(command) = command {
            if let Some(name) = command.skipped_name() {
                session.add_notice(crate::AdapterNotice::ObjectAlreadyExists {
                    name: name.to_owned(),
                    ty: "table",
                });
            }
        }
        if let catalog::command::CatalogCommand::CreateView(command) = command {
            if let Some(name) = command.skipped_name() {
                session.add_notice(crate::AdapterNotice::ObjectAlreadyExists {
                    name: name.to_owned(),
                    ty: "view",
                });
            }
        }
        if let catalog::command::CatalogCommand::CreateSecret(command) = command {
            if let Some(name) = command.skipped_name() {
                session.add_notice(crate::AdapterNotice::ObjectAlreadyExists {
                    name: name.to_owned(),
                    ty: "secret",
                });
            }
        }
        if let catalog::command::CatalogCommand::CreateConnection(command) = command {
            if let Some(name) = command.skipped_name() {
                session.add_notice(crate::AdapterNotice::ObjectAlreadyExists {
                    name: name.to_owned(),
                    ty: "connection",
                });
            }
        }
        let catalog::command::CatalogCommand::Storage(command) = command else {
            return;
        };
        if let Some(notice) = command.skipped_notice() {
            session.add_notice(notice);
            return;
        }
        let state = session
            .transaction()
            .catalog_state()
            .unwrap_or_else(|| self.catalog().state());
        for id in command.item_ids() {
            let Some(entry) = state.try_get_entry(&id) else {
                continue;
            };
            let Some(source) = entry.source() else {
                continue;
            };
            use mz_catalog::memory::objects::DataSourceDesc;
            let cluster_id = match &source.data_source {
                DataSourceDesc::Ingestion { desc, cluster_id }
                | DataSourceDesc::OldSyntaxIngestion {
                    desc, cluster_id, ..
                } if desc.connection.prefers_single_replica() => cluster_id,
                _ => continue,
            };
            let Some(cluster) = self.catalog().try_get_cluster(*cluster_id) else {
                continue;
            };
            let name = state.resolve_full_name(entry.name(), None);
            self.notify_single_replica_sources(session, cluster, Some(&name));
        }
    }

    pub(super) async fn sequence_rename_command(
        &mut self,
        mut ctx: ExecuteContext,
        statement: Arc<mz_sql::ast::Statement<mz_sql::ast::Raw>>,
        params: mz_sql::plan::Params,
    ) {
        let prepared = {
            let catalog = self.catalog().for_session(ctx.session());
            catalog::command::RenameCommand::prepare(
                catalog.state(),
                statement,
                params,
                ctx.session().meta(),
            )
        };
        let (command, plan) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => return ctx.retire(Err(error)),
        };
        if let Err(error) = self.prepare_command_execution(&mut ctx, &plan) {
            return ctx.retire(Err(error));
        }
        let command = Arc::new(command);
        if !ctx.session().transaction().is_ddl() {
            let response = crate::ExecuteResponse::AlteredObject(command.object_type());
            self.sequence_ddl_commit(PendingDdlCommit::statement(
                ctx,
                response,
                vec![catalog::command::CatalogCommand::Rename(command)],
            ))
            .await;
            return;
        }
        let TransactionOps::DDL {
            state, snapshot, ..
        } = &ctx
            .session()
            .transaction()
            .inner()
            .expect("DDL transaction")
            .ops
        else {
            unreachable!("standalone command handled above")
        };
        let state = state.clone();
        let snapshot = snapshot.clone();
        let ts = self.get_local_write_ts().await.timestamp;
        let result = Box::pin(self.catalog().transact_incremental_dry_run(
            &state,
            vec![Op::RenameCommand(Arc::clone(&command))],
            self.active_conns.get(ctx.session().conn_id()),
            Some(snapshot),
            ts,
        ))
        .await
        .and_then(|(state, snapshot)| {
            ctx.session_mut()
                .transaction_mut()
                .add_ops(TransactionOps::DDL {
                    commands: vec![catalog::command::CatalogCommand::Rename(Arc::clone(
                        &command,
                    ))],
                    state,
                    snapshot,
                })
        });
        match result {
            Ok(()) => {
                ctx.session()
                    .add_notices(command.notices().iter().cloned().map(Into::into));
                ctx.retire(Ok(crate::ExecuteResponse::AlteredObject(
                    command.object_type(),
                )));
            }
            Err(error) => ctx.retire(Err(error)),
        }
    }

    /// Same as [`Self::catalog_transact_with_context`] but takes a [`Session`].
    #[instrument(name = "coord::catalog_transact")]
    pub(crate) async fn catalog_transact(
        &mut self,
        session: Option<&Session>,
        ops: Vec<catalog::Op>,
    ) -> Result<(), AdapterError> {
        if session.is_some_and(|session| session.transaction().is_ddl()) {
            return Err(AdapterError::Unsupported(
                "raw operations in a DDL command transaction",
            ));
        }
        let start = Instant::now();
        let result = self
            .catalog_transact_with_context(session.map(|session| session.conn_id()), None, ops)
            .await;
        self.metrics
            .catalog_transact_seconds
            .with_label_values(&["catalog_transact"])
            .observe(start.elapsed().as_secs_f64());
        result
    }

    /// Same as [`Self::catalog_transact_inner`] but takes an execution context
    /// or connection ID and runs builtin table updates concurrently with any
    /// catalog implications that are generated as part of applying the given
    /// `ops` (e.g. creating collections).
    ///
    /// This will use a connection ID if provided and otherwise fall back to
    /// getting a connection ID from the execution context.
    #[instrument(name = "coord::catalog_transact_with_context")]
    pub(crate) async fn catalog_transact_with_context(
        &mut self,
        conn_id: Option<&ConnectionId>,
        ctx: Option<&mut ExecuteContext>,
        ops: Vec<catalog::Op>,
    ) -> Result<(), AdapterError> {
        if ctx
            .as_ref()
            .is_some_and(|ctx| ctx.session().transaction().is_ddl())
        {
            return Err(AdapterError::Unsupported(
                "raw operations in a DDL command transaction",
            ));
        }
        let start = Instant::now();

        let conn_id = conn_id.or_else(|| ctx.as_ref().map(|ctx| ctx.session().conn_id()));

        let (table_updates, catalog_updates) =
            Box::pin(self.catalog_transact_inner(conn_id, ops)).await?;

        self.finish_catalog_transaction(ctx, Some(table_updates), catalog_updates)
            .await;

        self.metrics
            .catalog_transact_seconds
            .with_label_values(&["catalog_transact_with_context"])
            .observe(start.elapsed().as_secs_f64());

        Ok(())
    }

    pub(super) fn finish_ddl_statement(
        &self,
        mut ctx: ExecuteContext,
        result: Result<crate::ExecuteResponse, AdapterError>,
    ) {
        fail::fail_point!("ddl_statement_retiring");
        if let Some(visibility) = self.pending_catalog_visibility() {
            let start = Instant::now();
            let metric = self
                .metrics
                .catalog_transact_phase_seconds
                .with_label_values(&["response_visibility_wait"]);
            ctx.delay_response_until(BuiltinTableAppendCompletion::new(Box::pin(async move {
                visibility.wait().await;
                metric.observe(start.elapsed().as_secs_f64());
            })));
        }
        ctx.retire(result);
    }

    pub(super) async fn sequence_ddl_commit(&mut self, mut pending: PendingDdlCommit) {
        if pending.cancellation.is_none() {
            let (_, rx) = self
                .connection_cancel_watches
                .entry(pending.conn_id().clone())
                .or_insert_with(|| tokio::sync::watch::channel(false));
            pending.cancellation = Some(rx.clone());
        }
        // Cancellation can abandon preparation, but must not interrupt publication
        // after this handler starts durable commit.
        let secret_effect_started = pending.commands.iter().any(|command| match command {
            catalog::command::CatalogCommand::CreateSecret(command) => command.effect_started(),
            catalog::command::CatalogCommand::RotateKeys(command) => command.effect_started(),
            _ => false,
        });
        if pending
            .cancellation
            .as_ref()
            .is_some_and(|rx| (!secret_effect_started && *rx.borrow()) || rx.has_changed().is_err())
        {
            self.finish_ddl_commit(pending, Err(AdapterError::Canceled))
                .await;
            return;
        }
        if let Some(visibility) = self.pending_catalog_visibility() {
            pending
                .context
                .context_mut()
                .delay_response_until(BuiltinTableAppendCompletion::new(Box::pin(
                    visibility.wait(),
                )));
        }
        let result = loop {
            match self
                .catalog_transact_commands(
                    pending.context.context_mut(),
                    &mut pending.commands,
                    &mut pending.responses,
                )
                .await
            {
                Ok(()) => break Ok(()),
                Err(catalog::CommandExecutionError::Error(error)) => break Err(error),
                Err(catalog::CommandExecutionError::CompleteWithoutCommit { index }) => {
                    assert!(matches!(
                        pending.context,
                        DdlCommitContext::Statement { .. }
                    ));
                    assert_eq!(pending.commands.len(), 1);
                    assert_eq!(index, 0);
                    break Ok(());
                }

                Err(catalog::CommandExecutionError::Pending { index, work }) => match work {
                    catalog::CommandWork::ReplacementFrontier(request) => {
                        assert!(matches!(
                            pending.context,
                            DdlCommitContext::Statement { .. }
                        ));
                        assert_eq!(pending.commands.len(), 1);
                        let upper = self
                            .controller
                            .compute
                            .collection_frontiers(
                                request.replacement.write_id(),
                                Some(request.replacement.cluster_id),
                            )
                            .expect("replacement materialized view exists")
                            .write_frontier;
                        let Some(upper) = upper.into_option() else {
                            break Err(AdapterError::ReplaceMaterializedViewSealed {
                                name: self
                                    .catalog()
                                    .get_entry(&request.target.id)
                                    .name()
                                    .item
                                    .clone(),
                            });
                        };
                        // Watch completion is strictly greater than this timestamp.
                        let threshold = upper.step_back().unwrap_or(Timestamp::MIN);
                        let (wake, wait) = tokio::sync::oneshot::channel();
                        self.install_storage_watch_set(
                            pending.conn_id().clone(),
                            BTreeSet::from([request.target.write_id()]),
                            threshold,
                            super::WatchSetResponse::ReplacementFrontier { wake },
                        )
                        .expect("target materialized view exists");
                        let tx = self.internal_cmd_tx.clone();
                        let otel_ctx = OpenTelemetryContext::obtain();
                        task::spawn(|| "ddl_replacement_frontier", async move {
                            let mut cancellation = pending.cancellation.clone().expect("statement preparation is cancelable");
                            let completed = tokio::select! {
                                result = wait => result.unwrap_or(false),
                                _ = cancellation.wait_for(|canceled| *canceled) => false,
                            };
                            if completed {
                                pending.responses.insert(
                                    index,
                                    catalog::CommandResponse::ReplacementFrontier(request),
                                );
                                fail::fail_point!("catalog_replacement_frontier_complete");
                                catalog_preparation_test_pause("catalog_replacement_frontier_ready").await;
                            }
                            if let Err(error) = tx.send(Message::DdlCommandsReady {
                                pending, otel_ctx, enqueued_at: Instant::now(),
                            }) {
                                warn!("internal_cmd_rx dropped before replacement frontier resumed: {error:?}");
                            }
                        }.instrument(tracing::Span::current()));
                        return;
                    }
                    catalog::CommandWork::SinkFrontier(request) => {
                        assert!(matches!(
                            pending.context,
                            DdlCommitContext::Statement { .. }
                        ));
                        assert_eq!(pending.commands.len(), 1);
                        let inputs = crate::CollectionIdBundle {
                            storage_ids: BTreeSet::from([request.input]),
                            compute_ids: BTreeMap::new(),
                        };
                        let mut holds = self
                            .txn_read_holds
                            .get(pending.conn_id())
                            .map(|holds| holds.subset(&inputs))
                            .unwrap_or_default();
                        let missing = inputs.difference(&holds.id_bundle());
                        let additional = self.acquire_read_holds(&missing);
                        holds.storage_holds.extend(additional.storage_holds);
                        holds.compute_holds.extend(additional.compute_holds);
                        let Some(read_ts) = holds.least_valid_read().into_option() else {
                            break Err(AdapterError::UnreadableSinkCollection);
                        };
                        self.txn_read_holds.insert(pending.conn_id().clone(), holds);
                        let ready = self
                            .controller
                            .storage
                            .export(request.global_id)
                            .expect("candidate sink export exists")
                            .write_frontier
                            .iter()
                            .all(|t| read_ts < *t);
                        if ready {
                            pending
                                .responses
                                .insert(index, catalog::CommandResponse::SinkFrontier(request));
                            continue;
                        }
                        let (wake, wait) = tokio::sync::oneshot::channel();
                        self.install_storage_watch_set(
                            pending.conn_id().clone(),
                            BTreeSet::from([request.global_id]),
                            read_ts,
                            super::WatchSetResponse::DdlFrontier {
                                object_id: request.global_id,
                                wake,
                            },
                        )
                        .expect("candidate sink export exists");
                        let tx = self.internal_cmd_tx.clone();
                        let otel_ctx = OpenTelemetryContext::obtain();
                        task::spawn(|| "ddl_sink_frontier", async move {
                            let mut cancellation = pending.cancellation.clone().expect("statement preparation is cancelable");
                            tokio::select! {
                                _ = wait => {},
                                _ = cancellation.wait_for(|canceled| *canceled) => {},
                            }
                            if let Err(error) = tx.send(Message::DdlCommandsReady {
                                pending,
                                otel_ctx,
                                enqueued_at: Instant::now(),
                            }) {
                                warn!("internal_cmd_rx dropped before sink frontier resumed: {error:?}");
                            }
                        }.instrument(tracing::Span::current()));
                        return;
                    }
                    catalog::CommandWork::MaterializedView(request) => {
                        self.prepare_materialized_view_command(pending, index, *request);
                        return;
                    }
                    catalog::CommandWork::FinalizeMaterializedView(work) => {
                        let frontiers = self.finalize_materialized_view_command(&pending, &work);
                        pending.responses.insert(
                            index,
                            catalog::CommandResponse::MaterializedView(
                                materialized_view::MaterializedViewResponse::Finalized(
                                    materialized_view::MaterializedViewFinalizationResult {
                                        request: work.request,
                                        frontiers,
                                    },
                                ),
                            ),
                        );
                    }
                    catalog::CommandWork::Compute(request) => {
                        self.prepare_compute_command(pending, index, *request);
                        return;
                    }
                    catalog::CommandWork::Webhook(request) => {
                        self.prepare_webhook_command(pending, index, request);
                        return;
                    }
                    catalog::CommandWork::View(request) => {
                        self.prepare_view_command(pending, index, request);
                        return;
                    }
                    catalog::CommandWork::AllocateClusterReplicas { cluster_id, count } => {
                        let ts = self.get_catalog_write_ts().await;
                        let ids = match self
                            .catalog()
                            .allocate_replica_ids(cluster_id, u64::cast_from(count), ts)
                            .await
                        {
                            Ok(ids) => ids,
                            Err(error) => break Err(error.into()),
                        };
                        let catalog::command::CatalogCommand::CreateCluster(command) =
                            &mut pending.commands[index]
                        else {
                            unreachable!("cluster allocation belongs to a cluster command");
                        };
                        Arc::make_mut(command).record_replica_ids(cluster_id, ids);
                    }
                    catalog::CommandWork::Allocate(keys) => {
                        let ids = match self.allocate_user_ids(u64::cast_from(keys.len())).await {
                            Ok(ids) => ids,
                            Err(error) => break Err(error),
                        };
                        match &mut pending.commands[index] {
                            catalog::command::CatalogCommand::Storage(command) => {
                                Arc::make_mut(command).record_ids(keys, ids);
                            }
                            catalog::command::CatalogCommand::Rename(_)
                            | catalog::command::CatalogCommand::CatalogResult(_)
                            | catalog::command::CatalogCommand::Description(_)
                            | catalog::command::CatalogCommand::AlterConnection(_)
                            | catalog::command::CatalogCommand::CreateSecret(_)
                            | catalog::command::CatalogCommand::RotateKeys(_)
                            | catalog::command::CatalogCommand::CreateConnection(_)
                            | catalog::command::CatalogCommand::CreateView(_)
                            | catalog::command::CatalogCommand::CreateTable(_)
                            | catalog::command::CatalogCommand::CreateCompute(_)
                            | catalog::command::CatalogCommand::CreateMaterializedView(_)
                            | catalog::command::CatalogCommand::DropObjects(_)
                            | catalog::command::CatalogCommand::CreateNamespace(_)
                            | catalog::command::CatalogCommand::AlterCluster(_)
                            | catalog::command::CatalogCommand::CreateCluster(_)
                            | catalog::command::CatalogCommand::Metadata(_)
                            | catalog::command::CatalogCommand::AlterSink(_)
                            | catalog::command::CatalogCommand::ApplyReplacement(_)
                            | catalog::command::CatalogCommand::CreateWebhook(_) => {
                                unreachable!("this command does not allocate IDs");
                            }
                        }
                    }
                    catalog::CommandWork::RotationRead(request) => {
                        let controller = Arc::clone(&self.secrets_controller);
                        let tx = self.internal_cmd_tx.clone();
                        let otel_ctx = OpenTelemetryContext::obtain();
                        task::spawn(|| "ddl_rotation_read", async move {
                            let response = request.execute(controller.as_ref()).await;
                            fail::fail_point!("catalog_rotation_read_complete");
                            catalog_preparation_test_pause("catalog_rotation_read_ready").await;
                            pending.responses.insert(
                                index, catalog::CommandResponse::RotationRead(response),
                            );
                            if let Err(error) = tx.send(Message::DdlCommandsReady {
                                pending, otel_ctx, enqueued_at: Instant::now(),
                            }) {
                                warn!("internal_cmd_rx dropped before rotation read completed: {error:?}");
                            }
                        }.instrument(tracing::Span::current()));
                        return;
                    }
                    catalog::CommandWork::SecretWrite(request) => {
                        let controller = Arc::clone(&self.secrets_controller);
                        let secrets = self.caching_secrets_reader.clone();
                        let tx = self.internal_cmd_tx.clone();
                        let otel_ctx = OpenTelemetryContext::obtain();
                        task::spawn(|| "ddl_secret_write", async move {
                            let response = request.execute(controller.as_ref(), &secrets).await;
                            if matches!(
                                &pending.commands[index],
                                catalog::command::CatalogCommand::RotateKeys(_),
                            ) {
                                fail::fail_point!("rotate_keys_between_ensure_and_finish");
                            }
                            fail::fail_point!("catalog_secret_write_complete");
                            catalog_preparation_test_pause("catalog_secret_write_ready").await;
                            pending.responses.insert(
                                index, catalog::CommandResponse::SecretWrite(response),
                            );
                            if let Err(error) = tx.send(Message::DdlCommandsReady {
                                pending,
                                otel_ctx,
                                enqueued_at: Instant::now(),
                            }) {
                                warn!("internal_cmd_rx dropped before secret write completed: {error:?}");
                            }
                        }.instrument(tracing::Span::current()));
                        return;
                    }
                    catalog::CommandWork::Connection(request) => {
                        let conn_id = pending.context.context_mut().session().conn_id().clone();
                        let (kind, failpoint) = match &pending.commands[index] {
                            catalog::command::CatalogCommand::CreateConnection(_) => {
                                ("create_connection", "catalog_create_connection_ready")
                            }
                            catalog::command::CatalogCommand::AlterConnection(_) => {
                                ("alter_connection", "catalog_alter_connection_ready")
                            }
                            _ => unreachable!(
                                "connection preparation belongs to a connection command"
                            ),
                        };
                        let config = self.controller.storage.config().clone();
                        let secrets = self.caching_secrets_reader.clone();
                        let tx = self.internal_cmd_tx.clone();
                        let otel_ctx = OpenTelemetryContext::obtain();
                        task::spawn(|| "ddl_connection_preparation", async move {
                            let response = request.execute(&config, &secrets).await;
                            tracing::debug!(
                                target: "mz_adapter::catalog_preparation",
                                %conn_id, kind, "catalog preparation complete"
                            );
                            catalog_preparation_test_pause(failpoint).await;
                            pending.responses.insert(
                                index, catalog::CommandResponse::Connection(response),
                            );
                            if let Err(error) = tx.send(Message::DdlCommandsReady {
                                pending,
                                otel_ctx,
                                enqueued_at: Instant::now(),
                            }) {
                                warn!("internal_cmd_rx dropped before connection preparation completed: {error:?}");
                            }
                        }.instrument(tracing::Span::current()));
                        return;
                    }
                    catalog::CommandWork::Prepare(request) => {
                        let conn_id = pending.context.context_mut().session().conn_id().clone();
                        let config = self.controller.storage.config().clone();
                        let tx = self.internal_cmd_tx.clone();
                        let otel_ctx = OpenTelemetryContext::obtain();
                        task::spawn(|| "ddl_command_preparation", async move {
                            let response = request.execute(&config).await;
                            tracing::debug!(
                                target: "mz_adapter::catalog_preparation",
                                %conn_id, kind = "purification", "catalog preparation complete"
                            );
                            catalog_preparation_test_pause("catalog_purification_ready").await;
                            pending.responses.insert(
                                index, catalog::CommandResponse::Storage(response),
                            );
                            if let Err(error) = tx.send(Message::DdlCommandsReady {
                                pending,
                                otel_ctx,
                                enqueued_at: Instant::now(),
                            }) {
                                warn!(
                                    "internal_cmd_rx dropped before DDL preparation completed: {error:?}"
                                );
                            }
                        }.instrument(tracing::Span::current()));
                        return;
                    }
                },
            }
        };
        self.finish_ddl_commit(pending, result).await;
    }

    pub(super) async fn finish_ddl_commit(
        &mut self,
        mut pending: PendingDdlCommit,
        result: Result<(), AdapterError>,
    ) {
        let cleanup_ids: Vec<_> = pending
            .commands
            .iter()
            .filter_map(|command| {
                let id = match command {
                    catalog::command::CatalogCommand::CreateConnection(command) => {
                        command.cleanup_secret_id()
                    }
                    catalog::command::CatalogCommand::CreateSecret(command) => {
                        command.cleanup_secret_id()
                    }
                    _ => None,
                };
                id.filter(|id| self.catalog().state().try_get_entry(id).is_none())
            })
            .collect();
        if matches!(pending.context, DdlCommitContext::Statement { .. }) {
            for command in &pending.commands {
                let is_drop = matches!(command, catalog::command::CatalogCommand::DropObjects(_));
                let failed_drop =
                    is_drop && result.is_err() && !matches!(&result, Err(AdapterError::Canceled));
                if result.is_ok() && is_drop {
                    fail::fail_point!("after_sequencer_drop_replica");
                }
                let failed_sink = matches!(command, catalog::command::CatalogCommand::AlterSink(_))
                    && result.is_err()
                    && !matches!(&result, Err(AdapterError::Canceled));
                if (result.is_ok() && !is_drop) || failed_drop || failed_sink {
                    self.emit_command_notices(pending.context.context_mut().session(), command);
                }
                if let catalog::command::CatalogCommand::CreateWebhook(command) = command {
                    if result.is_err() && !matches!(&result, Err(AdapterError::Canceled)) {
                        pending.context.context_mut().session().add_notices(
                            command
                                .notices()
                                .iter()
                                .cloned()
                                .map(crate::AdapterNotice::PlanNotice),
                        );
                    }
                }
                if let catalog::command::CatalogCommand::AlterCluster(command) = command {
                    if result.is_err() {
                        pending.context.context_mut().session().add_notices(
                            command
                                .notices()
                                .iter()
                                .cloned()
                                .map(crate::AdapterNotice::PlanNotice),
                        );
                    }
                }
                if let catalog::command::CatalogCommand::CreateCluster(command) = command {
                    if result.is_err() {
                        pending.context.context_mut().session().add_notices(
                            command
                                .notices()
                                .iter()
                                .cloned()
                                .map(crate::AdapterNotice::PlanNotice),
                        );
                    }
                }
                if let catalog::command::CatalogCommand::Metadata(command) = command {
                    if result.is_err() {
                        pending
                            .context
                            .context_mut()
                            .session()
                            .add_notices(command.compilation_notices().iter().cloned());
                    }

                    if command.creates_role() && !matches!(&result, Err(AdapterError::Canceled)) {
                        let session = pending.context.context_mut().session();
                        if let Some(notice) = self.should_emit_rbac_notice(session) {
                            session.add_notice(notice);
                        }
                    }
                }
            }
        }
        if result.is_ok() {
            let wait = pending.commands.iter().find_map(|command| match command {
                catalog::command::CatalogCommand::AlterCluster(command) => command.wait(),
                _ => None,
            });
            if let Some((cluster_id, target)) = wait {
                assert_eq!(
                    pending.commands.len(),
                    1,
                    "cluster alterations are single-statement only"
                );
                assert!(cleanup_ids.is_empty());
                let DdlCommitContext::Statement { ctx, .. } = pending.context else {
                    unreachable!("cluster alterations are single-statement only");
                };
                // Publication has completed. Cancellation now stops only the waiter.
                if pending
                    .cancellation
                    .as_ref()
                    .is_some_and(|rx| *rx.borrow() || rx.has_changed().is_err())
                {
                    ctx.retire(Err(AdapterError::Canceled));
                    return;
                }
                let validity = super::PlanValidity::new(
                    self.catalog(),
                    BTreeSet::new(),
                    Some(cluster_id),
                    None,
                    ctx.session().role_metadata().clone(),
                );
                let stage = super::ClusterStage::AwaitReconfiguration(
                    super::AlterClusterAwaitReconfiguration {
                        validity,
                        cluster_id,
                        target,
                    },
                );
                Box::pin(self.sequence_staged(ctx, tracing::Span::current(), stage)).await;
                return;
            }
        }
        if cleanup_ids.is_empty() {
            pending.context.finish(result);
        } else {
            let controller = Arc::clone(&self.secrets_controller);
            let secrets = self.caching_secrets_reader.clone();
            task::spawn(
                || "ddl_secret_cleanup",
                async move {
                    for id in cleanup_ids {
                        match controller.delete(id).await {
                            Ok(()) => {
                                secrets.invalidate(id);
                            }
                            Err(error) => {
                                warn!("failed to clean up uncommitted secret: {error}")
                            }
                        }
                    }
                    pending.context.finish(result);
                }
                .instrument(tracing::Span::current()),
            );
        }
    }

    pub(crate) async fn catalog_transact_commands(
        &mut self,
        ctx: &mut ExecuteContext,
        commands: &mut [catalog::command::CatalogCommand],
        responses: &mut BTreeMap<usize, catalog::CommandResponse>,
    ) -> Result<(), catalog::CommandExecutionError> {
        if self.controller.read_only() {
            return Err(AdapterError::ReadOnly.into());
        }
        let start = Instant::now();
        let phase_seconds = self.metrics.catalog_transact_phase_seconds.clone();
        let oracle_write_ts = self
            .get_catalog_write_ts()
            .wall_time()
            .observe(phase_seconds.with_label_values(&["write_ts"]))
            .await;
        let conn_id = ctx.session().conn_id();
        let Coordinator {
            catalog,
            active_conns,
            controller,
            scoped_frontend,
            ..
        } = self;
        let conn = active_conns.get(conn_id).expect("connection must exist");
        let copy_start = Instant::now();
        let catalog = Arc::make_mut(catalog);
        phase_seconds
            .with_label_values(&["catalog_copy"])
            .observe(copy_start.elapsed().as_secs_f64());
        if commands
            .iter()
            .any(catalog::command::CatalogCommand::creates_temporary_item)
            && !catalog.state().has_temporary_namespace(conn.conn_id())
        {
            catalog.register_temporary_namespace(conn.conn_id(), conn.uuid());
        }
        let storage_collections = Arc::clone(&controller.storage_collections);
        let TransactionResult {
            builtin_table_updates,
            catalog_updates,
            audit_events,
        } = Box::pin(catalog.transact_commands(
            Some(&mut controller.storage_collections),
            catalog::command::CommandContext {
                compute: Some(&controller.compute),
                storage_collections: Some(storage_collections.as_ref()),
                scoped_frontend: scoped_frontend.as_deref(),
            },
            oracle_write_ts,
            Some(conn),
            commands,
            responses,
        ))
        .wall_time()
        .observe(phase_seconds.with_label_values(&["transact"]))
        .await?;

        // Drop implications retire transient readers and remove their ownership records.
        for command in commands.iter() {
            if let catalog::command::CatalogCommand::DropObjects(drop) = command {
                self.emit_command_notices(ctx.session(), command);
                ctx.session()
                    .add_notices(drop.committed_notices().iter().cloned());
                self.emit_command_index_drop_notices(ctx.session(), drop.index_notices().clone());
            }
        }
        self.track_catalog_audit_events(Some(conn_id), audit_events);
        let stage_start = Instant::now();
        let table_updates = self
            .builtin_table_update()
            .execute_catalog(builtin_table_updates);
        phase_seconds
            .with_label_values(&["stage_builtin"])
            .observe(stage_start.elapsed().as_secs_f64());
        self.finish_catalog_transaction(Some(ctx), Some(table_updates), catalog_updates)
            .await;
        self.metrics
            .catalog_transact_seconds
            .with_label_values(&["catalog_transact_with_context"])
            .observe(start.elapsed().as_secs_f64());
        Ok(())
    }

    /// Commit system catalog operations and apply their implications, returning
    /// the builtin visibility completion that the caller must await before acknowledgement.
    pub(super) async fn catalog_transact_deferred_visibility(
        &mut self,
        ops: Vec<catalog::Op>,
    ) -> Result<BuiltinTableAppendNotify, AdapterError> {
        let start = Instant::now();
        let (table_updates, catalog_updates) =
            Box::pin(self.catalog_transact_inner(None, ops)).await?;
        self.finish_catalog_transaction(None, None, catalog_updates)
            .await;
        self.metrics
            .catalog_transact_seconds
            .with_label_values(&["catalog_transact_deferred_visibility"])
            .observe(start.elapsed().as_secs_f64());
        Ok(table_updates)
    }

    async fn finish_catalog_transaction(
        &mut self,
        ctx: Option<&mut ExecuteContext>,
        table_updates: Option<BuiltinTableAppendNotify>,
        catalog_updates: Vec<ParsedStateUpdate>,
    ) {
        let table_updates_wait = self
            .metrics
            .catalog_transact_phase_seconds
            .with_label_values(&["table_updates_wait"]);
        let defer_visibility = ctx
            .as_ref()
            .is_some_and(|ctx| ctx.finish_ddl_on_coordinator);
        let table_updates = table_updates.filter(|_| !defer_visibility);
        let apply_catalog_implications_fut =
            Box::pin(self.apply_catalog_implications(ctx, catalog_updates));

        // Apply catalog implications concurrently with the table updates.
        let (combined_apply_res, ()) = futures::future::join(
            apply_catalog_implications_fut.instrument(info_span!(
                "coord::catalog_transact_with_context::side_effects_fut"
            )),
            async move {
                if let Some(table_updates) = table_updates {
                    table_updates
                        .wall_time()
                        .observe(table_updates_wait)
                        .instrument(info_span!(
                            "coord::catalog_transact_with_context::table_updates"
                        ))
                        .await;
                }
            },
        )
        .await;

        // We would get into an inconsistent state if we updated the catalog but
        // then failed to apply implications. Easiest thing to do is panic and
        // let restart/bootstrap handle it.
        combined_apply_res.expect("cannot fail to apply catalog implications");
        self.wake_replacement_frontiers();

        // Consistency checks can scan the catalog but compile out without soft
        // assertions. Keep the timer outside the macro to record both cases.
        let consistency_start = Instant::now();

        mz_ore::soft_assert_eq_no_log!(
            self.check_consistency(),
            Ok(()),
            "coordinator inconsistency detected"
        );

        self.metrics
            .catalog_transact_phase_seconds
            .with_label_values(&["consistency_check"])
            .observe(consistency_start.elapsed().as_secs_f64());
    }

    /// Perform a catalog transaction. [`Coordinator::ship_dataflow`] must be
    /// called after this function successfully returns on any built
    /// [`MirDataflowDescription`](mz_compute_types::dataflows::MirDataflowDescription).
    #[instrument(name = "coord::catalog_transact_inner")]
    pub(crate) async fn catalog_transact_inner(
        &mut self,
        conn_id: Option<&ConnectionId>,
        mut ops: Vec<catalog::Op>,
    ) -> Result<(BuiltinTableAppendNotify, Vec<ParsedStateUpdate>), AdapterError> {
        if self.controller.read_only() {
            return Err(AdapterError::ReadOnly);
        }

        if let Some(scoped_op) = self
            .catalog()
            .state()
            .scoped_overrides_create_op(&ops, self.scoped_frontend.as_deref())
        {
            ops.push(scoped_op);
        }

        event!(Level::TRACE, ops = format!("{:?}", ops));

        let phase_seconds = self.metrics.catalog_transact_phase_seconds.clone();
        let phase_start = Instant::now();

        // Observe before propagating, so a transaction rejected on resource
        // limits still accounts for the op scan it burned on the loop.
        let validate_res = self
            .catalog()
            .state()
            .validate_resource_limits(&ops, conn_id.unwrap_or(&SYSTEM_CONN_ID));
        phase_seconds
            .with_label_values(&["prep"])
            .observe(phase_start.elapsed().as_secs_f64());
        validate_res?;

        // This will produce timestamps that are guaranteed to increase on each
        // call, and also never be behind the system clock. If the system clock
        // hasn't advanced (or has gone backward), it will increment by 1. For
        // the audit log, we need to balance "close (within 10s or so) to the
        // system clock" and "always goes up". We've chosen here to prioritize
        // always going up, and believe we will always be close to the system
        // clock because it is well configured (chrony) and so may only rarely
        // regress or pause for 10s.
        let oracle_write_ts = self
            .get_catalog_write_ts()
            .wall_time()
            .observe(phase_seconds.with_label_values(&["write_ts"]))
            .await;

        let Coordinator {
            catalog,
            active_conns,
            controller,
            ..
        } = self;
        let copy_start = Instant::now();
        let catalog = Arc::make_mut(catalog);
        phase_seconds
            .with_label_values(&["catalog_copy"])
            .observe(copy_start.elapsed().as_secs_f64());
        let conn = conn_id.map(|id| active_conns.get(id).expect("connection must exist"));

        // Register the session as an ephemeral owner (its uuid <-> connection
        // mapping) at its first temporary-item creation.
        if let Some(conn) = conn {
            let creates_temp_item = ops.iter().any(
                |op| matches!(op, catalog::Op::CreateItem { item, .. } if item.is_temporary()),
            );
            if creates_temp_item && !catalog.state().has_temporary_namespace(conn.conn_id()) {
                catalog.register_temporary_namespace(conn.conn_id(), conn.uuid());
            }
        }

        // Durable commit timing includes syncs, and both histograms also observe
        // work outside this phase. They are not disjoint components that can be
        // subtracted to isolate this transaction's in-memory work.
        let TransactionResult {
            builtin_table_updates,
            catalog_updates,
            audit_events,
        } = catalog
            .transact(
                Some(&mut controller.storage_collections),
                oracle_write_ts,
                conn,
                ops,
            )
            .wall_time()
            .observe(phase_seconds.with_label_values(&["transact"]))
            .await?;

        // Append our builtin table updates, then return the notify so we can run other tasks in
        // parallel.
        let stage_start = Instant::now();
        let builtin_update_notify = self
            .builtin_table_update()
            .execute_catalog(builtin_table_updates);
        phase_seconds
            .with_label_values(&["stage_builtin"])
            .observe(stage_start.elapsed().as_secs_f64());

        let finalize_start = Instant::now();

        self.track_catalog_audit_events(conn_id, audit_events);

        phase_seconds
            .with_label_values(&["finalize"])
            .observe(finalize_start.elapsed().as_secs_f64());

        Ok((builtin_update_notify, catalog_updates))
    }

    /// Refreshes runtime configuration from committed parameter changes.
    pub(super) async fn apply_system_configuration_updates(&mut self, names: &BTreeSet<String>) {
        let mut update_metrics_config = false;
        let mut update_tracing_config = false;
        let mut update_controller_config = false;
        let mut update_compute_config = false;
        let mut update_storage_config = false;
        let mut update_timestamp_oracle_config = false;
        let mut update_metrics_retention = false;
        let mut update_secrets_caching_config = false;
        let mut update_cluster_scheduling_config = false;
        let mut update_http_config = false;
        let mut update_advance_timelines_interval = false;
        let mut update_optimizer_e2e_latency_warning_threshold = false;
        let mut reconcile_metric_sinks = false;
        for name in names {
            update_metrics_config |= self
                .catalog
                .state()
                .system_config()
                .is_metrics_config_var(name);
            update_tracing_config |= vars::is_tracing_var(name);
            update_controller_config |= self
                .catalog
                .state()
                .system_config()
                .is_controller_config_var(name);
            update_compute_config |= self
                .catalog
                .state()
                .system_config()
                .is_compute_config_var(name);
            update_storage_config |= self
                .catalog
                .state()
                .system_config()
                .is_storage_config_var(name);
            update_timestamp_oracle_config |= vars::is_timestamp_oracle_config_var(name);
            update_metrics_retention |= name == vars::METRICS_RETENTION.name();
            update_secrets_caching_config |= vars::is_secrets_caching_var(name);
            update_cluster_scheduling_config |= vars::is_cluster_scheduling_var(name);
            update_http_config |= vars::is_http_config_var(name);
            update_advance_timelines_interval |= name == DEFAULT_TIMESTAMP_INTERVAL.name();
            update_optimizer_e2e_latency_warning_threshold |=
                name == vars::OPTIMIZER_E2E_LATENCY_WARNING_THRESHOLD.name();
            reconcile_metric_sinks |= name == vars::DISABLED_METRIC_SINKS.name();
        }
        if update_metrics_config {
            mz_metrics::update_dyncfg(&self.catalog().system_config().dyncfg_updates());
        }
        if update_controller_config {
            self.update_controller_config();
        }
        if update_compute_config {
            self.update_compute_config();
        }
        if update_storage_config {
            self.update_storage_config();
        }
        if update_timestamp_oracle_config {
            self.update_timestamp_oracle_config();
        }
        if update_metrics_retention {
            self.update_metrics_retention();
        }
        if update_tracing_config {
            self.update_tracing_config();
        }
        if update_secrets_caching_config {
            self.update_secrets_caching_config();
        }
        if update_cluster_scheduling_config {
            self.update_cluster_scheduling_config();
        }
        if update_http_config {
            self.update_http_config();
        }
        if update_advance_timelines_interval {
            let new_interval = self.catalog().system_config().default_timestamp_interval();
            if new_interval != self.advance_timelines_interval.period() {
                self.advance_timelines_interval = tokio::time::interval(new_interval);
            }
        }
        if update_optimizer_e2e_latency_warning_threshold {
            let threshold = self
                .catalog()
                .system_config()
                .optimizer_e2e_latency_warning_threshold();
            self.optimizer_metrics
                .set_e2e_optimization_time_log_threshold(threshold);
        }
        if reconcile_metric_sinks {
            self.reconcile_metric_sinks().await;
        }
    }

    fn track_catalog_audit_events(
        &self,
        conn_id: Option<&ConnectionId>,
        audit_events: Vec<VersionedEvent>,
    ) {
        let conn = conn_id.and_then(|id| self.active_conns.get(id));
        if let Some(segment_client) = &self.segment_client {
            for VersionedEvent::V1(event) in audit_events {
                let event_type = format!(
                    "{} {}",
                    event.object_type.as_title_case(),
                    event.event_type.as_title_case()
                );
                segment_client.environment_track(
                    &self.catalog().config().environment_id,
                    event_type,
                    json!({ "details": event.details.as_json() }),
                    EventDetails {
                        user_id: conn
                            .and_then(|c| c.user().external_metadata.as_ref())
                            .map(|m| m.user_id),
                        application_name: conn.map(|c| c.application_name()),
                        ..Default::default()
                    },
                );
            }
        }
    }

    pub(crate) fn drop_replica(&mut self, cluster_id: ClusterId, replica_id: ReplicaId) {
        self.drop_introspection_subscribes(replica_id);
        self.drop_metric_sinks(replica_id);

        self.controller
            .drop_replica(cluster_id, replica_id)
            .expect("dropping replica must not fail");
    }

    /// A convenience method for dropping sources.
    pub(crate) fn drop_sources(&mut self, sources: Vec<(CatalogItemId, GlobalId)>) {
        for (item_id, _gid) in &sources {
            self.active_webhooks.remove(item_id);
        }
        let storage_metadata = self.catalog.state().storage_metadata();
        let source_gids = sources.into_iter().map(|(_id, gid)| gid).collect();
        self.controller
            .storage
            .drop_sources(storage_metadata, source_gids)
            .unwrap_or_terminate("cannot fail to drop sources");
    }

    /// A convenience method for dropping tables.
    pub(crate) async fn drop_tables(&mut self, tables: Vec<(CatalogItemId, GlobalId)>) {
        for (item_id, _gid) in &tables {
            self.active_webhooks.remove(item_id);
        }

        let table_gids: Vec<_> = tables.into_iter().map(|(_id, gid)| gid).collect();

        // FIFO ordering places the forget after every staged append.
        let forget_ids = self
            .controller
            .storage
            .txns_table_ids(table_gids.clone())
            .unwrap_or_terminate("cannot fail to look up txns-registered tables");
        if !forget_ids.is_empty() {
            self.forget_tables_via_committer(forget_ids).await;
        }

        let storage_metadata = self.catalog.state().storage_metadata();
        self.controller
            .storage
            .drop_tables(storage_metadata, table_gids)
            .unwrap_or_terminate("cannot fail to drop tables");
    }

    /// Like `drop_compute_sinks`, but for a single compute sink.
    ///
    /// Returns the controller's state for the compute sink if the identified
    /// sink was known to the controller. It is the caller's responsibility to
    /// retire the returned sink. Consider using `retire_compute_sinks` instead.
    #[must_use]
    pub async fn drop_compute_sink(
        &mut self,
        sink_id: GlobalId,
    ) -> Option<(ActiveComputeSink, BuiltinTableAppendNotify)> {
        self.drop_compute_sinks([sink_id]).await.remove(&sink_id)
    }

    /// Drops a batch of compute sinks.
    ///
    /// For each sink that exists, the coordinator and controller's state
    /// associated with the sink is removed.
    ///
    /// Returns a map from sink id to the controller's state for the sink and a notify that
    /// resolves once the sink's `mz_subscriptions` retraction is durable (see
    /// `remove_active_compute_sink`). It is the caller's responsibility to await the notify
    /// off the coordinator loop and then retire the returned sinks. Consider using
    /// `retire_compute_sinks` instead.
    #[must_use]
    pub async fn drop_compute_sinks(
        &mut self,
        sink_ids: impl IntoIterator<Item = GlobalId>,
    ) -> BTreeMap<GlobalId, (ActiveComputeSink, BuiltinTableAppendNotify)> {
        let mut by_id = BTreeMap::new();
        let mut by_cluster: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for sink_id in sink_ids {
            let (sink, write_notify) = match self.remove_active_compute_sink(sink_id).await {
                None => {
                    // This can happen due to a race condition: an internal
                    // subscribe may be cleaned up via its own message while
                    // session disconnect cleanup is in progress. This is
                    // benign.
                    tracing::debug!(%sink_id, "drop_compute_sinks: sink already removed");
                    continue;
                }
                Some(entry) => entry,
            };

            by_cluster
                .entry(sink.cluster_id())
                .or_default()
                .push(sink_id);
            by_id.insert(sink_id, (sink, write_notify));
        }
        for (cluster_id, ids) in by_cluster {
            let compute = &mut self.controller.compute;
            // A cluster could have been dropped, so verify it exists.
            if compute.instance_exists(cluster_id) {
                compute
                    .drop_collections(cluster_id, ids)
                    .unwrap_or_terminate("cannot fail to drop collections");
            }
        }
        by_id
    }

    /// Retires a batch of sinks with disparate reasons for retirement.
    ///
    /// Each sink identified in `reasons` is dropped (see `drop_compute_sinks`),
    /// then retired with its corresponding reason. Returns a notify that resolves
    /// once all `mz_subscriptions` retractions are durable and the sinks are retired.
    pub async fn retire_compute_sinks(
        &mut self,
        mut reasons: BTreeMap<GlobalId, ActiveComputeSinkRetireReason>,
    ) -> BuiltinTableAppendCompletion {
        let sink_ids = reasons.keys().cloned();
        let to_retire: Vec<_> = self
            .drop_compute_sinks(sink_ids)
            .await
            .into_iter()
            .map(|(id, (sink, write_notify))| {
                let reason = reasons
                    .remove(&id)
                    .expect("all returned IDs are in `reasons`");
                (sink, write_notify, reason)
            })
            .collect();

        if to_retire.is_empty() {
            return BuiltinTableAppendCompletion::completed();
        }

        // Retire off the coordinator loop. We wait for each `mz_subscriptions` retraction
        // before telling the subscribing client that the sink is gone. The returned notify
        // lets statements that caused the retirement also wait before sending their response.
        // The wait must not happen on the coordinator loop, since that would block every
        // other session on the group-commit oracle round trip.
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        task::spawn(|| "retire_compute_sinks", async move {
            for (sink, write_notify, reason) in to_retire {
                write_notify.await;
                sink.retire(reason);
            }
            let _ = done_tx.send(());
        });
        BuiltinTableAppendCompletion::new(Box::pin(async move {
            let _ = done_rx.await;
        }))
    }

    /// Cancels all active compute sinks for the identified connection.
    #[mz_ore::instrument(level = "debug")]
    pub(crate) async fn cancel_compute_sinks_for_conn(
        &mut self,
        conn_id: &ConnectionId,
    ) -> BuiltinTableAppendCompletion {
        self.retire_compute_sinks_for_conn(conn_id, ActiveComputeSinkRetireReason::Canceled)
            .await
    }

    /// Retires all active compute sinks for the identified connection with the
    /// specified reason.
    #[mz_ore::instrument(level = "debug")]
    pub(crate) async fn retire_compute_sinks_for_conn(
        &mut self,
        conn_id: &ConnectionId,
        reason: ActiveComputeSinkRetireReason,
    ) -> BuiltinTableAppendCompletion {
        let drop_sinks = self
            .active_conns
            .get_mut(conn_id)
            .expect("must exist for active session")
            .drop_sinks
            .iter()
            .map(|sink_id| (*sink_id, reason.clone()))
            .collect();
        self.retire_compute_sinks(drop_sinks).await
    }

    pub(crate) fn drop_storage_sinks(&mut self, sink_gids: Vec<GlobalId>) {
        let storage_metadata = self.catalog.state().storage_metadata();
        self.controller
            .storage
            .drop_sinks(storage_metadata, sink_gids)
            .unwrap_or_terminate("cannot fail to drop sinks");
    }

    pub(crate) fn drop_compute_collections(&mut self, collections: Vec<(ClusterId, GlobalId)>) {
        let mut by_cluster: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for (cluster_id, gid) in collections {
            by_cluster.entry(cluster_id).or_default().push(gid);
        }
        for (cluster_id, gids) in by_cluster {
            let compute = &mut self.controller.compute;
            // A cluster could have been dropped, so verify it exists.
            if compute.instance_exists(cluster_id) {
                compute
                    .drop_collections(cluster_id, gids)
                    .unwrap_or_terminate("cannot fail to drop collections");
            }
        }
    }

    pub(crate) fn drop_vpc_endpoints_in_background(&self, vpc_endpoints: Vec<CatalogItemId>) {
        // Match the create path (catalog_implications.rs) which gracefully
        // logs an error when cloud_resource_controller is None, rather than
        // panicking.
        let Some(cloud_resource_controller) = self.cloud_resource_controller.as_ref() else {
            warn!("dropping VPC endpoints without cloud_resource_controller; skipping cleanup");
            return;
        };
        let cloud_resource_controller = Arc::clone(cloud_resource_controller);
        // We don't want to block the coordinator on an external delete api
        // calls, so move the drop vpc_endpoint to a separate task. This does
        // mean that a failed drop won't bubble up to the user as an error
        // message. However, even if it did (and how the code previously
        // worked), mz has already dropped it from our catalog, and so we
        // wouldn't be able to retry anyway. Any orphaned vpc_endpoints will
        // eventually be cleaned during restart via coord bootstrap.
        task::spawn(
            || "drop_vpc_endpoints",
            async move {
                for vpc_endpoint in vpc_endpoints {
                    let _ = Retry::default()
                        .max_duration(Duration::from_secs(60))
                        .retry_async(|_state| async {
                            fail_point!("drop_vpc_endpoint", |r| {
                                Err(anyhow::anyhow!("Fail point error {:?}", r))
                            });
                            match cloud_resource_controller
                                .delete_vpc_endpoint(vpc_endpoint)
                                .await
                            {
                                Ok(_) => Ok(()),
                                Err(e) => {
                                    warn!("Dropping VPC Endpoints has encountered an error: {}", e);
                                    Err(e)
                                }
                            }
                        })
                        .await;
                }
            }
            .instrument(info_span!(
                "coord::catalog_transact_inner::drop_vpc_endpoints"
            )),
        );
    }

    /// Removes all temporary items created by the specified connection, though
    /// not the temporary schema itself.
    pub(crate) async fn drop_temp_items(&mut self, conn_id: &ConnectionId) {
        let temp_items = self.catalog().state().get_temp_items(conn_id).collect();
        let all_items = self.catalog().object_dependents(&temp_items, conn_id);

        if all_items.is_empty() {
            return;
        }
        let op = Op::DropObjects {
            objects: all_items
                .into_iter()
                .map(DropObjectInfo::manual_drop_from_object_id)
                .collect(),
            cascade: false,
        };

        self.catalog_transact_with_context(Some(conn_id), None, vec![op])
            .await
            .expect("unable to drop temporary items for conn_id");
    }

    fn update_cluster_scheduling_config(&self) {
        let config = flags::orchestrator_scheduling_config(self.catalog.system_config());
        self.controller
            .update_orchestrator_scheduling_config(config);
    }

    fn update_secrets_caching_config(&self) {
        let config = flags::caching_config(self.catalog.system_config());
        self.caching_secrets_reader.set_policy(config);
    }

    fn update_tracing_config(&self) {
        let tracing = flags::tracing_config(self.catalog().system_config());
        tracing.apply(&self.tracing_handle);
    }

    fn update_compute_config(&mut self) {
        let config_params = flags::compute_config(self.catalog().system_config());
        self.controller.compute.update_configuration(config_params);
    }

    fn update_storage_config(&mut self) {
        let config_params = flags::storage_config(self.catalog().system_config());
        self.controller.storage.update_parameters(config_params);
    }

    fn update_timestamp_oracle_config(&self) {
        let config_params = flags::timestamp_oracle_config(self.catalog().system_config());
        if let Some(config) = self.timestamp_oracle_config.as_ref() {
            config.apply_parameters(config_params)
        }
    }

    fn update_metrics_retention(&self) {
        let duration = self.catalog().system_config().metrics_retention();
        let policy = ReadPolicy::lag_writes_by(
            Timestamp::new(u64::try_from(duration.as_millis()).unwrap_or_else(|_e| {
                tracing::error!("Absurd metrics retention duration: {duration:?}.");
                u64::MAX
            })),
            SINCE_GRANULARITY,
        );
        let storage_policies = self
            .catalog()
            .entries()
            .filter(|entry| {
                entry.item().is_retained_metrics_object()
                    && entry.item().is_compute_object_on_cluster().is_none()
            })
            .map(|entry| (entry.id(), policy.clone()))
            .collect::<Vec<_>>();
        let compute_policies = self
            .catalog()
            .entries()
            .filter_map(|entry| {
                if let (true, Some(cluster_id)) = (
                    entry.item().is_retained_metrics_object(),
                    entry.item().is_compute_object_on_cluster(),
                ) {
                    Some((cluster_id, entry.id(), policy.clone()))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        self.update_storage_read_policies(storage_policies);
        self.update_compute_read_policies(compute_policies);
    }

    fn update_controller_config(&mut self) {
        let sys_config = self.catalog().system_config();
        self.controller
            .update_configuration(sys_config.dyncfg_updates());
    }

    fn update_http_config(&mut self) {
        let webhook_request_limit = self
            .catalog()
            .system_config()
            .webhook_concurrent_request_limit();
        self.webhook_concurrency_limit
            .set_limit(webhook_request_limit);
    }

    pub(crate) async fn create_storage_export(
        &mut self,
        id: GlobalId,
        sink: &Sink,
    ) -> Result<(), AdapterError> {
        // Validate `sink.from` is in fact a storage collection
        self.controller.storage.check_exists(sink.from)?;

        // The AsOf is used to determine at what time to snapshot reading from
        // the persist collection.  This is primarily relevant when we do _not_
        // want to include the snapshot in the sink.
        //
        // We choose the smallest as_of that is legal, according to the sinked
        // collection's since.
        let id_bundle = crate::CollectionIdBundle {
            storage_ids: btreeset! {sink.from},
            compute_ids: btreemap! {},
        };

        // We're putting in place read holds, such that create_exports, below,
        // which calls update_read_capabilities, can successfully do so.
        // Otherwise, the since of dependencies might move along concurrently,
        // pulling the rug from under us!
        //
        // TODO: Maybe in the future, pass those holds on to storage, to hold on
        // to them and downgrade when possible?
        let read_holds = self.acquire_read_holds(&id_bundle);
        let as_of = read_holds.least_valid_read();

        let storage_sink_from_entry = self.catalog().get_entry_by_global_id(&sink.from);
        let storage_sink_desc = mz_storage_types::sinks::StorageSinkDesc {
            from: sink.from,
            from_desc: storage_sink_from_entry
                .relation_desc()
                .expect("sinks can only be built on items with descs")
                .into_owned(),
            connection: sink
                .connection
                .clone()
                .into_inline_connection(self.catalog().state()),
            envelope: sink.envelope,
            as_of,
            with_snapshot: sink.with_snapshot,
            version: sink.version,
            from_storage_metadata: (),
            to_storage_metadata: (),
            commit_interval: sink.commit_interval,
        };

        let collection_desc = CollectionDescription {
            // TODO(sinks): make generic once we have more than one sink type.
            desc: KAFKA_PROGRESS_DESC.clone(),
            data_source: DataSource::Sink {
                desc: ExportDescription {
                    sink: storage_sink_desc,
                    instance_id: sink.cluster_id,
                },
            },
            since: None,
            timeline: None,
            primary: None,
        };
        let collections = vec![(id, collection_desc)];

        // Create the collections.
        let storage_metadata = self.catalog.state().storage_metadata();
        let res = self
            .controller
            .storage
            .create_collections(storage_metadata, None, collections)
            .await;

        // Drop read holds after the export has been created, at which point
        // storage will have put in its own read holds.
        drop(read_holds);

        Ok(res?)
    }

    /// Publishes a committed sink definition to storage.
    ///
    /// The caller must retain the preparation hold, below the export's write
    /// frontier, until this call returns.
    pub(crate) async fn alter_storage_export(&mut self, sink: &Sink) -> Result<(), AdapterError> {
        let inputs = crate::CollectionIdBundle {
            storage_ids: btreeset! {sink.from},
            compute_ids: btreemap! {},
        };
        // Reacquisition cannot advance beyond the preparation hold, preserving
        // readiness until storage installs the replacement capabilities.
        let holds = self.acquire_read_holds(&inputs);
        let input = self.catalog().get_entry_by_global_id(&sink.from);
        let description = mz_storage_types::sinks::StorageSinkDesc {
            from: sink.from,
            from_desc: input
                .relation_desc()
                .expect("sink input has a description")
                .into_owned(),
            connection: sink
                .connection
                .clone()
                .into_inline_connection(self.catalog().state()),
            envelope: sink.envelope,
            as_of: holds.least_valid_read(),
            with_snapshot: sink.with_snapshot,
            version: sink.version,
            from_storage_metadata: (),
            to_storage_metadata: (),
            commit_interval: sink.commit_interval,
        };
        self.controller
            .storage
            .alter_export(
                sink.global_id,
                ExportDescription {
                    sink: description,
                    instance_id: sink.cluster_id,
                },
            )
            .await?;
        drop(holds);
        Ok(())
    }

    pub(crate) fn validate_resource_limit_numeric<F>(
        &self,
        current_amount: Numeric,
        new_amount: Numeric,
        resource_limit: F,
        resource_type: &str,
        limit_name: &str,
    ) -> Result<(), AdapterError>
    where
        F: Fn(&SystemVars) -> Numeric,
    {
        self.catalog().state().validate_resource_limit_numeric(
            || current_amount,
            new_amount,
            resource_limit,
            resource_type,
            limit_name,
        )
    }
}
