// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Webhook definitions are revalidated before accepting CHECK reduction results.

use std::sync::Arc;

use mz_catalog::memory::objects::{CatalogItem, Source, Table};
use mz_expr::MirScalarExpr;
use mz_repr::{CatalogItemId, GlobalId};
use mz_sql::ast::{Raw, Statement};
use mz_sql::names::ResolvedIds;
use mz_sql::plan::{DataSourceDesc, Params, Plan, PlanNotice, WebhookValidation};
use mz_sql::session::metadata::SessionMetadata;

use crate::AdapterError;
use crate::catalog::{CatalogState, Op};
use crate::session::SessionMeta;

use super::CommandExecution;

#[derive(Clone, Debug)]
pub struct WebhookStatement {
    statement: Arc<Statement<Raw>>,
    params: Params,
    session: Arc<SessionMeta>,
    create_id: Option<(CatalogItemId, GlobalId)>,
    notices: Vec<PlanNotice>,
    skipped_name: Option<String>,
}

#[derive(Debug)]
pub(crate) struct WebhookResponse {
    pub request: WebhookValidation,
    pub expression: Result<MirScalarExpr, &'static str>,
}

pub(super) enum WebhookResolution<'a> {
    Pending(Box<WebhookValidation>),
    Ready(CommandExecution<'a>),
}

impl WebhookStatement {
    pub(crate) fn new(
        statement: Arc<Statement<Raw>>,
        params: Params,
        session: SessionMeta,
    ) -> Self {
        Self {
            statement,
            params,
            session: Arc::new(session),
            create_id: None,
            notices: Vec::new(),
            skipped_name: None,
        }
    }

    pub(crate) fn allocate_create(&mut self, id: (CatalogItemId, GlobalId)) {
        assert!(
            self.create_id.is_none(),
            "webhook IDs must not change across retries"
        );
        self.create_id = Some(id);
    }

    pub(crate) fn plan(
        &mut self,
        state: &CatalogState,
    ) -> Result<(Plan, ResolvedIds), AdapterError> {
        let (result, notices) =
            super::plan_command_with_notices(state, &self.statement, &self.params, &self.session);
        self.notices = notices;
        result
    }

    pub(super) fn resolve(
        &mut self,
        state: &CatalogState,
        response: Option<WebhookResponse>,
    ) -> Result<WebhookResolution<'_>, AdapterError> {
        self.skipped_name = None;
        let (plan, resolved_ids) = self.plan(state)?;
        let (id, global_id) = self.create_id.expect("webhook IDs allocated at admission");
        let (name, item, if_not_exists) = match plan {
            Plan::CreateSource(mut plan) => {
                let DataSourceDesc::Webhook { validate_using, .. } = &mut plan.source.data_source
                else {
                    unreachable!("webhook intent creates a webhook source");
                };
                if let Some(validation) = validate_using {
                    let Some(response) =
                        response.filter(|response| response.request == *validation)
                    else {
                        return Ok(WebhookResolution::Pending(Box::new(validation.clone())));
                    };
                    validation.expression = response.expression.map_err(|reason| {
                        AdapterError::Internal(format!(
                            "failed to reduce check expression, {reason}"
                        ))
                    })?;
                }
                let name = plan.name.clone();
                let if_not_exists = plan.if_not_exists;
                let source = Source::new(plan, global_id, resolved_ids, None, false);
                (name, CatalogItem::Source(source), if_not_exists)
            }
            Plan::CreateTable(plan) => {
                let table = Table::from_plan(
                    plan.table,
                    global_id,
                    self.session.conn_id().clone(),
                    resolved_ids,
                );
                (plan.name, CatalogItem::Table(table), plan.if_not_exists)
            }
            _ => unreachable!("webhook planning creates a source or table"),
        };
        let ops = vec![Op::CreateItem {
            id,
            name: name.clone(),
            item,
            owner_id: *self.session.current_role_id(),
        }];
        state.validate_resource_limits(&ops, self.session.conn_id())?;
        Ok(WebhookResolution::Ready(CommandExecution::create_item(
            ops,
            id,
            name.item,
            if_not_exists,
            &mut self.skipped_name,
        )))
    }

    pub(crate) fn notices(&self) -> &[PlanNotice] {
        &self.notices
    }

    pub(crate) fn skipped_name(&self) -> Option<&str> {
        self.skipped_name.as_deref()
    }

    pub(crate) fn created_id(&self) -> Option<CatalogItemId> {
        self.create_id
            .map(|(id, _)| id)
            .filter(|_| self.skipped_name.is_none())
    }

    pub(crate) fn is_table(&self) -> bool {
        let Statement::CreateWebhookSource(statement) = self.statement.as_ref() else {
            unreachable!("webhook statement");
        };
        statement.is_table
    }
}

#[cfg(test)]
mod tests;
