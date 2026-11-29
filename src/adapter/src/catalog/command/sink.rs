// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use mz_catalog::memory::objects::{CatalogItem, Sink};
use mz_ore::collections::CollectionExt;
use mz_repr::{CatalogItemId, GlobalId};
use mz_sql::ast::display::AstDisplay;
use mz_sql::ast::{CreateSinkOption, CreateSinkOptionName, Raw, Statement, WithOptionValue};
use mz_sql::catalog::SessionCatalog;
use mz_sql::names::ResolvedItemName;
use mz_sql::plan::{self, Params, Plan, PlanNotice};

use crate::AdapterError;
use crate::catalog::{CatalogState, Op};
use crate::session::SessionMeta;

#[derive(Clone, Debug)]
pub struct AlterSinkStatement {
    statement: Arc<Statement<Raw>>,
    params: Params,
    session: Arc<SessionMeta>,
    pinned: Option<SinkFrontierRequest>,
    notices: Vec<PlanNotice>,
}

/// Identifies the collection incarnations whose frontier compatibility is required.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SinkFrontierRequest {
    pub item_id: CatalogItemId,
    pub global_id: GlobalId,
    pub input: GlobalId,
    pub version: u64,
}

pub(crate) enum SinkResolution {
    Pending(SinkFrontierRequest),
    Ready(Vec<Op>),
}

impl AlterSinkStatement {
    pub(crate) fn new(
        statement: Arc<Statement<Raw>>,
        params: Params,
        session: SessionMeta,
    ) -> Self {
        Self {
            statement,
            params,
            session: Arc::new(session),
            pinned: None,
            notices: Vec::new(),
        }
    }

    pub(crate) fn notices(&self) -> &[PlanNotice] {
        &self.notices
    }

    pub(crate) fn plan(&mut self, state: &CatalogState) -> Result<Plan, AdapterError> {
        let (result, notices) =
            super::plan_command_with_notices(state, &self.statement, &self.params, &self.session);
        self.notices = notices;
        let (plan, _) = result?;
        if let Plan::AlterSink(plan) = &plan {
            self.pinned.get_or_insert_with(|| SinkFrontierRequest {
                item_id: plan.item_id,
                global_id: plan.global_id,
                input: plan.sink.from,
                version: state
                    .get_entry(&plan.item_id)
                    .sink()
                    .expect("ALTER SINK target")
                    .version,
            });
        } else if matches!(&plan, Plan::AlterNoop(_)) && self.pinned.is_none() {
            self.pinned = self.noop_target(state)?;
        }
        Ok(plan)
    }

    fn noop_target(
        &self,
        state: &CatalogState,
    ) -> Result<Option<SinkFrontierRequest>, AdapterError> {
        let Statement::AlterSink(statement) = self.statement.as_ref() else {
            unreachable!("ALTER SINK command")
        };
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let catalog = state.for_session_metadata(self.session.as_ref(), tx);
        let name = mz_sql::normalize::unresolved_item_name(statement.sink_name.clone())?;
        // Planning already validated this no-op. A missing IF EXISTS target is
        // allowed, but an already-satisfied SET must not silently retarget.
        let Ok(item) = catalog.resolve_item(&name) else {
            return Ok(None);
        };
        let sink = state
            .get_entry(&item.id())
            .sink()
            .expect("no-op target is a sink");
        Ok(Some(SinkFrontierRequest {
            item_id: item.id(),
            global_id: sink.global_id,
            input: sink.from,
            version: sink.version,
        }))
    }

    fn check_noop_identity(&self, state: &CatalogState) -> Result<(), AdapterError> {
        if let (Some(pinned), Some(current)) = (&self.pinned, self.noop_target(state)?)
            && (current.item_id != pinned.item_id
                || current.global_id != pinned.global_id
                || current.input != pinned.input)
        {
            return Err(AdapterError::ChangedPlan(
                "sink or input changed while preparing ALTER SINK".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn resolve(
        &mut self,
        state: &CatalogState,
        response: Option<SinkFrontierRequest>,
    ) -> Result<SinkResolution, AdapterError> {
        let plan = self.plan(state)?;
        let plan = match plan {
            Plan::AlterSink(plan) => plan,
            Plan::AlterNoop(_) => {
                self.check_noop_identity(state)?;
                return Ok(SinkResolution::Ready(Vec::new()));
            }
            _ => unreachable!("ALTER SINK command"),
        };
        let request = SinkFrontierRequest {
            item_id: plan.item_id,
            global_id: plan.global_id,
            input: plan.sink.from,
            version: state
                .get_entry(&plan.item_id)
                .sink()
                .expect("ALTER SINK target")
                .version,
        };
        let ops = operations(state, plan, &self.session)?;
        if self
            .pinned
            .as_ref()
            .is_some_and(|pinned| pinned != &request)
        {
            return Err(AdapterError::ChangedPlan(
                "sink or input changed while preparing ALTER SINK".into(),
            ));
        }
        self.pinned = Some(request.clone());
        if response.as_ref() == Some(&request) {
            Ok(SinkResolution::Ready(ops))
        } else {
            Ok(SinkResolution::Pending(request))
        }
    }
}

fn operations(
    state: &CatalogState,
    plan: plan::AlterSinkPlan,
    session: &SessionMeta,
) -> Result<Vec<Op>, AdapterError> {
    let plan::AlterSinkPlan {
        item_id,
        global_id,
        sink: sink_plan,
        with_snapshot,
        in_cluster,
        set_options,
        reset_options,
    } = plan;
    let entry = state.get_entry(&item_id);
    let CatalogItem::Sink(old_sink) = entry.item() else {
        unreachable!("ALTER SINK target")
    };
    // Parse the `create_sql` so we can update it to the new sink definition.
    //
    // Note that we need to use the `create_sql` from the catalog here, not the one from the
    // sink plan. Even though we ensure that the sink version didn't change since planning, the
    // names in the `create_sql` may have changed, for example due to a schema swap.
    let create_sql = &old_sink.create_sql;
    let parsed = mz_sql::parse::parse(create_sql).expect("valid create_sql");
    let Statement::CreateSink(mut stmt) = parsed.into_element().ast else {
        unreachable!("invalid statement kind for sink");
    };

    // Update the sink version.
    plan::apply_sink_option_edits(
        &mut stmt.with_options,
        &[CreateSinkOption {
            name: CreateSinkOptionName::Version,
            value: Some(WithOptionValue::Value(mz_sql::ast::Value::Number(
                sink_plan.version.to_string(),
            ))),
        }],
        &[],
    );

    let conn_catalog = state.for_system_session();
    let (mut stmt, resolved_ids) =
        mz_sql::names::resolve(&conn_catalog, stmt).expect("resolvable create_sql");

    // Re-apply the option edits requested by the `ALTER SINK`.
    plan::apply_sink_option_edits(&mut stmt.with_options, &set_options, &reset_options);

    // Update the `from` relation.
    let from_entry = state.get_entry_by_global_id(&sink_plan.from);
    let full_name = state.resolve_full_name(from_entry.name(), None);
    stmt.from = ResolvedItemName::Item {
        id: from_entry.id(),
        qualifiers: from_entry.name.qualifiers.clone(),
        full_name,
        print_id: true,
        version: from_entry.version,
    };

    // `resolved_ids` was derived from the old `create_sql`, so it still
    // references the old input. `create_sql` and `from` above already
    // point at the new input, so sync the dependency set to match.
    // Otherwise the in-memory catalog disagrees with `create_sql` until
    // the next reload, and the temporary-dependency check in
    // `Op::UpdateItem` (which reads `uses()`) would not see the new input.
    let mut resolved_ids = resolved_ids;
    resolved_ids.remove_item(&state.get_entry_by_global_id(&old_sink.from).id());
    resolved_ids.add_item(from_entry.id());

    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let catalog = state.for_session_metadata(session, tx);
    mz_sql::rbac::check_usage(
        &catalog,
        session,
        &resolved_ids,
        &mz_sql::rbac::CREATE_ITEM_USAGE,
    )?;

    let new_sink = Sink {
        create_sql: stmt.to_ast_string_stable(),
        global_id,
        from: sink_plan.from,
        connection: sink_plan.connection.clone(),
        envelope: sink_plan.envelope,
        version: sink_plan.version,
        with_snapshot,
        resolved_ids,
        cluster_id: in_cluster,
        commit_interval: sink_plan.commit_interval,
    };

    let ops = vec![Op::UpdateItem {
        id: item_id,
        name: entry.name().clone(),
        to_item: CatalogItem::Sink(new_sink),
    }];

    Ok(ops)
}

#[cfg(test)]
mod tests;
