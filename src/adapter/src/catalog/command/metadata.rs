// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Catalog-only statements that need no external preparation or retained physical plan.

use std::sync::Arc;

use mz_adapter_types::dyncfgs::ENABLE_PASSWORD_AUTH;
use mz_catalog::memory::objects::Type;
use mz_repr::{CatalogItemId, GlobalId};
use mz_sql::ast::{AlterSourceAction, AstInfo, CreateSourceOptionName, Raw, Statement};
use mz_sql::catalog::{CatalogTypeDetails, RoleAttributesRaw, RoleVars, SessionCatalog};
use mz_sql::names::ResolvedIds;
use mz_sql::plan::{
    NetworkPolicyRule, Params, Plan, PlanNotice, PlannedAlterRoleOption, PlannedRoleVariable,
    VariableValue,
};
use mz_sql::session::metadata::SessionMetadata;
use mz_sql::session::vars::{self, OwnedVarInput, Var};

use crate::catalog::{CatalogItem, CatalogState, Op};
use crate::session::SessionMeta;
use crate::{AdapterError, AdapterNotice};

use super::CommandExecution;

mod membership;
mod ownership;
mod privileges;
mod system;

#[derive(Clone, Debug)]
pub struct MetadataStatement {
    statement: Arc<Statement<Raw>>,
    params: Params,
    session: Arc<SessionMeta>,
    notices: Vec<PlanNotice>,
    adapter_notices: Vec<AdapterNotice>,
    // Observations made during compilation remain valid if applying the ops fails.
    compilation_notices: Vec<AdapterNotice>,
    allocated_ids: Option<(CatalogItemId, GlobalId)>,
}

impl MetadataStatement {
    pub(crate) fn supports_statement(statement: &Statement<Raw>) -> bool {
        matches!(
            statement,
            Statement::CreateRole(_)
                | Statement::AlterRole(_)
                | Statement::AlterTableAddColumn(_)
                | Statement::GrantRole(_)
                | Statement::RevokeRole(_)
                | Statement::AlterOwner(_)
                | Statement::ReassignOwned(_)
                | Statement::GrantPrivileges(_)
                | Statement::RevokePrivileges(_)
                | Statement::AlterDefaultPrivileges(_)
                | Statement::AlterSystemSet(_)
                | Statement::AlterSystemReset(_)
                | Statement::AlterSystemResetAll(_)
                | Statement::AlterIndex(_)
                | Statement::AlterRetainHistory(_)
                | Statement::Comment(_)
                | Statement::CreateType(_)
                | Statement::CreateQueryPolicy(_)
                | Statement::AlterQueryPolicy(_)
                | Statement::CreateNetworkPolicy(_)
                | Statement::AlterNetworkPolicy(_)
        ) || is_source_retention_statement(statement)
    }

    pub(crate) fn new(
        statement: Arc<Statement<Raw>>,
        params: Params,
        session: SessionMeta,
    ) -> Self {
        Self {
            statement,
            params,
            session: Arc::new(session),
            notices: Vec::new(),
            adapter_notices: Vec::new(),
            compilation_notices: Vec::new(),
            allocated_ids: None,
        }
    }

    pub(crate) fn plan(
        &self,
        state: &CatalogState,
    ) -> Result<(Plan, ResolvedIds, Vec<PlanNotice>), AdapterError> {
        let (plan, resolved_ids, notices) =
            super::plan_command(state, &self.statement, &self.params, &self.session)?;
        match plan {
            Plan::CreateRole(_)
            | Plan::AlterRole(_)
            | Plan::AlterTableAddColumn(_)
            | Plan::GrantRole(_)
            | Plan::RevokeRole(_)
            | Plan::AlterOwner(_)
            | Plan::ReassignOwned(_)
            | Plan::GrantPrivileges(_)
            | Plan::RevokePrivileges(_)
            | Plan::AlterDefaultPrivileges(_)
            | Plan::AlterSystemSet(_)
            | Plan::AlterSystemReset(_)
            | Plan::AlterSystemResetAll(_)
            | Plan::AlterRetainHistory(_)
            | Plan::AlterNoop(_)
            | Plan::Comment(_)
            | Plan::CreateType(_)
            | Plan::CreateQueryPolicy(_)
            | Plan::AlterQueryPolicy(_)
            | Plan::CreateNetworkPolicy(_)
            | Plan::AlterNetworkPolicy(_) => Ok((plan, resolved_ids, notices)),
            _ => Err(AdapterError::Unsupported("non-metadata statement intent")),
        }
    }

    pub(super) fn compile(
        &mut self,
        state: &CatalogState,
    ) -> Result<CommandExecution<'_>, AdapterError> {
        self.compilation_notices.clear();
        let (plan, resolved_ids, notices) = self.plan(state)?;
        if matches!(&plan, Plan::AlterNoop(_)) {
            self.notices = notices;
            self.adapter_notices.clear();
            return Ok(CommandExecution::raw(Vec::new()));
        }
        let mut adapter_notices = Vec::new();
        let ops = match plan {
            plan @ (Plan::GrantRole(_) | Plan::RevokeRole(_)) => {
                membership::compile(state, plan, &mut self.compilation_notices)?
            }
            plan @ (Plan::AlterOwner(_) | Plan::ReassignOwned(_)) => {
                let (ops, notices) = ownership::compile(state, &self.session, plan)?;
                adapter_notices = notices;
                ops
            }
            plan @ (Plan::GrantPrivileges(_)
            | Plan::RevokePrivileges(_)
            | Plan::AlterDefaultPrivileges(_)) => {
                let (ops, notices) = privileges::compile(state, &self.session, plan)?;
                adapter_notices = notices;
                ops
            }
            plan => vec![match plan {
                Plan::AlterTableAddColumn(plan) => Op::AlterAddColumn {
                    id: plan.relation_id,
                    new_global_id: self
                        .allocated_ids
                        .expect("column ID allocated before commit")
                        .1,
                    name: plan.column_name,
                    typ: plan.column_type,
                    sql: plan.raw_sql_type,
                },
                Plan::AlterRetainHistory(plan) => Op::AlterRetainHistory {
                    id: plan.id,
                    value: plan.value,
                    window: plan.window,
                },
                plan @ (Plan::AlterSystemSet(_)
                | Plan::AlterSystemReset(_)
                | Plan::AlterSystemResetAll(_)) => {
                    let (op, notices) = system::compile(state, &self.session, plan)?;
                    adapter_notices = notices;
                    op
                }
                Plan::AlterRole(plan) => {
                    let (op, notices) = compile_alter_role(state, &self.session, plan)?;
                    adapter_notices = notices;
                    op
                }
                Plan::CreateRole(plan) => {
                    validate_role_attributes(state, &plan.attributes)?;
                    Op::CreateRole {
                        name: plan.name,
                        attributes: plan.attributes,
                    }
                }
                Plan::CreateType(plan) => {
                    let (id, global_id) = self
                        .allocated_ids
                        .expect("type IDs allocated before commit");
                    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
                    let catalog = state.for_session_metadata(&*self.session, tx);
                    plan.typ.inner.desc(&catalog)?;
                    Op::CreateItem {
                        id,
                        name: plan.name,
                        item: CatalogItem::Type(Type {
                            create_sql: Some(plan.typ.create_sql),
                            global_id,
                            details: CatalogTypeDetails {
                                array_id: None,
                                typ: plan.typ.inner,
                                pg_metadata: None,
                            },
                            resolved_ids,
                        }),
                        owner_id: *self.session.current_role_id(),
                    }
                }
                Plan::Comment(plan) => Op::Comment {
                    object_id: plan.object_id,
                    sub_component: plan.sub_component,
                    comment: plan.comment,
                },
                Plan::CreateQueryPolicy(plan) => Op::CreateQueryPolicy {
                    name: plan.name,
                    mode: plan.mode,
                    rules: plan.rules,
                    owner_id: *self.session.current_role_id(),
                },
                Plan::AlterQueryPolicy(plan) => Op::AlterQueryPolicy {
                    id: plan.id,
                    mode: plan.mode,
                    rules: plan.rules,
                },
                Plan::CreateNetworkPolicy(plan) => Op::CreateNetworkPolicy {
                    name: plan.name,
                    rules: plan.rules,
                    owner_id: *self.session.current_role_id(),
                },
                Plan::AlterNetworkPolicy(plan) => {
                    if state.system_config().default_network_policy_name() == plan.name {
                        validate_network_policy_change(&self.session, &plan.rules)?;
                    }
                    Op::AlterNetworkPolicy {
                        id: plan.id,
                        name: plan.name,
                        rules: plan.rules,
                        owner_id: *self.session.current_role_id(),
                    }
                }
                _ => unreachable!("metadata plan validated"),
            }],
        };
        state.validate_resource_limits(&ops, self.session.conn_id())?;
        self.notices = notices;
        self.adapter_notices = adapter_notices;
        Ok(CommandExecution::raw(ops))
    }

    pub(crate) fn requires_ids(&self) -> bool {
        matches!(
            &*self.statement,
            Statement::CreateType(_) | Statement::AlterTableAddColumn(_)
        )
    }

    pub(crate) fn allocate_ids(&mut self, ids: (CatalogItemId, GlobalId)) {
        assert!(self.requires_ids());
        let previous = self.allocated_ids.replace(ids);
        assert!(
            previous.is_none(),
            "allocated IDs must remain stable across replay"
        );
    }

    pub(crate) fn creates_role(&self) -> bool {
        matches!(&*self.statement, Statement::CreateRole(_))
    }

    pub(crate) fn compilation_notices(&self) -> &[AdapterNotice] {
        &self.compilation_notices
    }

    pub(crate) fn adapter_notices(&self) -> &[AdapterNotice] {
        &self.adapter_notices
    }

    pub(crate) fn notices(&self) -> &[PlanNotice] {
        &self.notices
    }
}

pub(crate) fn is_source_retention_statement<A: AstInfo>(statement: &Statement<A>) -> bool {
    let Statement::AlterSource(statement) = statement else {
        return false;
    };
    match &statement.action {
        AlterSourceAction::SetOptions(options) => {
            !options.is_empty()
                && options
                    .iter()
                    .all(|option| option.name == CreateSourceOptionName::RetainHistory)
        }
        AlterSourceAction::ResetOptions(names) => {
            !names.is_empty()
                && names
                    .iter()
                    .all(|name| *name == CreateSourceOptionName::RetainHistory)
        }
        _ => false,
    }
}

fn compile_alter_role(
    state: &CatalogState,
    session: &SessionMeta,
    mz_sql::plan::AlterRolePlan { id, name, option }: mz_sql::plan::AlterRolePlan,
) -> Result<(Op, Vec<AdapterNotice>), AdapterError> {
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let catalog = state.for_session_metadata(session, tx);
    let role = catalog.get_role(&id);
    let mut notices = Vec::new();
    let mut attributes: RoleAttributesRaw = role.attributes().clone().into();
    let mut vars = role.vars().clone();

    // Whether to set the password to NULL. This is a special case since the existing
    // password is not stored in the role attributes.
    let mut nopassword = false;

    match option {
        PlannedAlterRoleOption::Attributes(attrs) => {
            validate_role_attributes(state, &attrs.clone().into())?;

            if let Some(inherit) = attrs.inherit {
                attributes.inherit = inherit;
            }

            if let Some(password) = attrs.password {
                attributes.password = Some(password);
                attributes.scram_iterations = Some(state.system_config().scram_iterations())
            }

            if let Some(superuser) = attrs.superuser {
                attributes.superuser = Some(superuser);
            }

            if let Some(login) = attrs.login {
                attributes.login = Some(login);
            }

            if attrs.nopassword.unwrap_or(false) {
                nopassword = true;
            }

            if !mz_sql::rbac::is_rbac_enabled_for_session(state.system_config(), session) {
                notices.push(AdapterNotice::RbacUserDisabled);
            }
        }
        PlannedAlterRoleOption::Variable(variable) => {
            let session_var = session.vars().inspect(variable.name())?;
            session_var.visible(session.user(), catalog.system_vars())?;

            // Emit a warning when deprecated variables are used.
            // TODO(database-issues#8069) remove this after sufficient time has passed
            if variable.name() == vars::OLD_AUTO_ROUTE_CATALOG_QUERIES {
                notices.push(AdapterNotice::AutoRouteIntrospectionQueriesUsage);
            } else if let PlannedRoleVariable::Set {
                name,
                value: VariableValue::Values(vals),
            } = &variable
            {
                if name == vars::CLUSTER.name() && vals[0] == vars::OLD_CATALOG_SERVER_CLUSTER {
                    notices.push(AdapterNotice::IntrospectionClusterUsage);
                }
            }

            let var_name = match variable {
                PlannedRoleVariable::Set { name, value } => {
                    match &value {
                        VariableValue::Default => {
                            vars.remove(&name);
                        }
                        VariableValue::Values(vals) => {
                            let var = match &vals[..] {
                                [val] => OwnedVarInput::Flat(val.clone()),
                                vals => OwnedVarInput::SqlSet(vals.to_vec()),
                            };
                            session_var.check(var.borrow())?;

                            vars.insert(name.clone(), var);
                        }
                    };
                    name
                }
                PlannedRoleVariable::Reset { name } => {
                    vars.remove(&name);
                    name
                }
            };

            notices.push(AdapterNotice::VarDefaultUpdated {
                role: Some(name.clone()),
                var_name: Some(var_name),
            });
        }
    }

    let op = Op::AlterRole {
        id,
        name,
        attributes,
        nopassword,
        vars: RoleVars { map: vars },
    };
    Ok((op, notices))
}

pub(crate) fn validate_role_attributes(
    state: &CatalogState,
    attributes: &RoleAttributesRaw,
) -> Result<(), AdapterError> {
    if !ENABLE_PASSWORD_AUTH.get(state.system_config().dyncfgs()) {
        if attributes.superuser.is_some() || attributes.password.is_some() {
            return Err(AdapterError::UnavailableFeature {
                feature: "SUPERUSER and PASSWORD attributes".to_string(),
                docs: Some("https://materialize.com/docs/sql/create-role/#details".to_string()),
            });
        }
    }
    Ok(())
}

/// Rejects rules that would lock out the invoking non-internal session.
pub(crate) fn validate_network_policy_change(
    session: &SessionMeta,
    rules: &Vec<NetworkPolicyRule>,
) -> Result<(), AdapterError> {
    if session.user().is_internal() {
        return Ok(());
    }
    let ip = session
        .client_ip()
        .ok_or(AdapterError::NetworkPolicyDenied(
            crate::coord::NetworkPolicyError::MissingIp,
        ))?;
    crate::coord::validate_ip_with_policy_rules(ip, rules)
        .map_err(|_| AdapterError::PlanError(mz_sql::plan::PlanError::NetworkPolicyLockoutError))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use mz_sql::names::{CommentObjectId, ObjectId};
    use mz_sql::session::vars::VarInput;

    use super::*;
    use crate::catalog::Catalog;
    use crate::catalog::command::{CatalogCommand, drop::DropStatement};
    use crate::session::Session;

    fn statement(sql: &str) -> Arc<Statement<Raw>> {
        Arc::new(
            mz_sql_parser::parser::parse_statements(sql)
                .expect("parse fixture")
                .remove(0)
                .ast,
        )
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)]
    async fn add_column_replay_can_leave_noop_with_stable_id() {
        use crate::catalog::command::table::TableStatement;

        Catalog::with_debug(|mut catalog| async move {
            catalog
                .state
                .system_config_mut()
                .set("enable_alter_table_add_column", VarInput::Flat("true"))
                .expect("enable ADD COLUMN");
            let mut session = Session::dummy();
            session.initialize_role_metadata(mz_sql::session::user::MZ_SYSTEM_ROLE_ID);
            session
                .start_transaction(mz_ore::now::to_datetime(1000), None, None)
                .expect("start transaction");
            let ts = catalog.current_upper().await;
            let mut ids = catalog
                .allocate_user_ids(2, ts)
                .await
                .expect("allocate IDs")
                .into_iter();
            let column_ids = ids.next().expect("column version ID");
            let table_ids = ids.next().expect("table IDs");
            let mut command = MetadataStatement::new(
                statement("ALTER TABLE IF EXISTS column_replay ADD COLUMN b int"),
                Params::empty(),
                session.meta(),
            );
            assert!(command.requires_ids());
            command.allocate_ids(column_ids);
            assert!(
                command
                    .compile(catalog.state())
                    .expect("initial no-op")
                    .ops
                    .is_empty()
            );
            assert!(matches!(
                command.notices(),
                [PlanNotice::ObjectDoesNotExist { .. }]
            ));
            let mut table = TableStatement::new(
                statement("CREATE TABLE column_replay (a int)"),
                Params::empty(),
                session.meta(),
            );
            table.allocate_create(table_ids);
            let ts = catalog.current_upper().await;
            catalog
                .transact_commands(
                    None,
                    Default::default(),
                    ts,
                    None,
                    &mut [CatalogCommand::CreateTable(Arc::new(table))],
                    &mut BTreeMap::new(),
                )
                .await
                .expect("create table before replay");
            for _ in 0..2 {
                let ops = command
                    .compile(catalog.state())
                    .expect("replay column addition")
                    .ops;
                assert!(
                    matches!(ops.as_slice(), [Op::AlterAddColumn { id, new_global_id, .. }]
                    if *id == table_ids.0 && *new_global_id == column_ids.1)
                );
                assert!(command.notices().is_empty());
            }
            catalog.expire().await;
        })
        .await;
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)]
    async fn membership_replay_refreshes_operations_and_notices() {
        Catalog::with_debug(|mut catalog| async move {
            let mut session = Session::dummy();
            session.initialize_role_metadata(mz_sql::session::user::MZ_SYSTEM_ROLE_ID);
            session
                .start_transaction(mz_ore::now::to_datetime(1000), None, None)
                .expect("start transaction");
            let command =
                |sql: &str| MetadataStatement::new(statement(sql), Params::empty(), session.meta());
            let mut setup = [
                CatalogCommand::Metadata(Arc::new(command("CREATE ROLE replay_parent"))),
                CatalogCommand::Metadata(Arc::new(command("CREATE ROLE replay_member"))),
            ];
            let ts = catalog.current_upper().await;
            catalog
                .transact_commands(
                    None,
                    Default::default(),
                    ts,
                    None,
                    &mut setup,
                    &mut BTreeMap::new(),
                )
                .await
                .expect("create roles");
            let mut grant = command("GRANT replay_parent TO replay_member");
            assert!(matches!(
                grant
                    .compile(catalog.state())
                    .expect("initial grant")
                    .ops
                    .as_slice(),
                [Op::GrantRole { .. }]
            ));
            let ts = catalog.current_upper().await;
            catalog
                .transact_commands(
                    None,
                    Default::default(),
                    ts,
                    None,
                    &mut [CatalogCommand::Metadata(Arc::new(grant.clone()))],
                    &mut BTreeMap::new(),
                )
                .await
                .expect("grant role");
            assert!(
                grant
                    .compile(catalog.state())
                    .expect("duplicate grant")
                    .ops
                    .is_empty()
            );
            assert!(matches!(
                grant.compilation_notices(),
                [AdapterNotice::RoleMembershipAlreadyExists { .. }]
            ));
            let ts = catalog.current_upper().await;
            catalog
                .transact_commands(
                    None,
                    Default::default(),
                    ts,
                    None,
                    &mut [CatalogCommand::Metadata(Arc::new(command(
                        "REVOKE replay_parent FROM replay_member",
                    )))],
                    &mut BTreeMap::new(),
                )
                .await
                .expect("revoke role");
            assert!(matches!(
                grant
                    .compile(catalog.state())
                    .expect("grant after revoke")
                    .ops
                    .as_slice(),
                [Op::GrantRole { .. }]
            ));
            assert!(
                grant.compilation_notices().is_empty(),
                "replay must clear stale membership notices"
            );
            catalog.expire().await;
        })
        .await;
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)]
    async fn ownership_replay_recomputes_owned_objects() {
        Catalog::with_debug(|mut catalog| async move {
            catalog.state.system_config_mut()
                .set("enable_network_policies", VarInput::Flat("true"))
                .expect("enable network policies");
            let mut session = Session::dummy();
            session.initialize_role_metadata(mz_sql::session::user::MZ_SYSTEM_ROLE_ID);
            session.start_transaction(mz_ore::now::to_datetime(1000), None, None)
                .expect("start transaction");
            let command = |sql: &str| {
                MetadataStatement::new(statement(sql), Params::empty(), session.meta())
            };
            let mut setup: Vec<_> = [
                "CREATE ROLE owner_before",
                "CREATE ROLE owner_after",
                "CREATE ROLE owner_unrelated",
                "CREATE NETWORK POLICY owned_a (RULES (r1 (address='0.0.0.0/0', action='allow', direction='ingress')))",
                "CREATE NETWORK POLICY owned_b (RULES (r1 (address='0.0.0.0/0', action='allow', direction='ingress')))",
            ].into_iter().map(|sql| CatalogCommand::Metadata(Arc::new(command(sql)))).collect();
            let ts = catalog.current_upper().await;
            catalog.transact_commands(
                None,
                Default::default(),
                ts,
                None,
                &mut setup,
                &mut BTreeMap::new(),
            )
                .await.expect("set up owners");
            let a = catalog.get_network_policy_by_name("owned_a").expect("policy a").id;
            let b = catalog.get_network_policy_by_name("owned_b").expect("policy b").id;
            let before = catalog.try_get_role_by_name("owner_before").expect("before role").id;
            let after = catalog.try_get_role_by_name("owner_after").expect("after role").id;
            let unrelated = catalog.try_get_role_by_name("owner_unrelated").expect("unrelated role").id;
            let ts = catalog.current_upper().await;
            catalog.transact(None, ts, None, vec![
                Op::UpdateOwner {
                    id: mz_sql::names::ObjectId::NetworkPolicy(a),
                    new_owner: before,
                },
                Op::UpdateOwner {
                    id: mz_sql::names::ObjectId::NetworkPolicy(b),
                    new_owner: after,
                },
            ]).await.expect("set fixture ownership");
            let mut reassign = command("REASSIGN OWNED BY owner_before TO owner_after");
            assert!(matches!(reassign.compile(catalog.state()).expect("initial reassignment").ops.as_slice(),
                [Op::UpdateOwner { id: ObjectId::NetworkPolicy(id), .. }] if *id == a));
            let ts = catalog.current_upper().await;
            catalog.transact(None, ts, None, vec![
                Op::UpdateOwner {
                    id: mz_sql::names::ObjectId::NetworkPolicy(a),
                    new_owner: unrelated,
                },
                Op::UpdateOwner {
                    id: mz_sql::names::ObjectId::NetworkPolicy(b),
                    new_owner: before,
                },
            ]).await.expect("set fixture ownership");
            let ts = catalog.current_upper().await;
            catalog.transact_commands(None, Default::default(), ts, None,
                &mut [CatalogCommand::Metadata(Arc::new(reassign))], &mut BTreeMap::new())
                .await.expect("commit replayed reassignment");
            for (name, role) in [("owned_a", "owner_unrelated"), ("owned_b", "owner_after")] {
                let owner = catalog.try_get_role_by_name(role).expect("final owner").id;
                assert_eq!(catalog.get_network_policy_by_name(name).expect("policy").owner_id, owner);
            }
            catalog.expire().await;
        }).await;
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)]
    async fn privilege_replay_uses_current_grants_and_grantees() {
        Catalog::with_debug(|mut catalog| async move {
            let mut session = Session::dummy();
            session.initialize_role_metadata(mz_sql::session::user::MZ_SYSTEM_ROLE_ID);
            session
                .start_transaction(mz_ore::now::to_datetime(1000), None, None)
                .expect("start transaction");
            let command =
                |sql: &str| MetadataStatement::new(statement(sql), Params::empty(), session.meta());
            let mut creates = [
                CatalogCommand::Metadata(Arc::new(command("CREATE ROLE grant_a"))),
                CatalogCommand::Metadata(Arc::new(command("CREATE ROLE grant_b"))),
            ];
            let ts = catalog.current_upper().await;
            catalog
                .transact_commands(
                    None,
                    Default::default(),
                    ts,
                    None,
                    &mut creates,
                    &mut BTreeMap::new(),
                )
                .await
                .expect("create grantees");
            let old_id = catalog.try_get_role_by_name("grant_a").expect("grantee").id;
            let mut grant = command("GRANT USAGE ON DATABASE materialize TO grant_a, grant_b");
            let ops = grant.compile(catalog.state()).expect("initial grant").ops;
            assert!(matches!(ops.as_slice(),
                [Op::UpdatePrivilege { privileges, .. }] if privileges.len() == 2));
            let ts = catalog.current_upper().await;
            catalog
                .transact_commands(
                    None,
                    Default::default(),
                    ts,
                    None,
                    &mut [CatalogCommand::Metadata(Arc::new(grant.clone()))],
                    &mut BTreeMap::new(),
                )
                .await
                .expect("commit grouped grant");
            assert!(
                grant
                    .compile(catalog.state())
                    .expect("replay grant")
                    .ops
                    .is_empty()
            );

            let mut revoke = command("REVOKE USAGE ON DATABASE materialize FROM grant_a, grant_b");
            assert!(
                matches!(revoke.compile(catalog.state()).expect("initial revoke").ops.as_slice(),
                [Op::UpdatePrivilege { privileges, .. }] if privileges.len() == 2)
            );
            let ts = catalog.current_upper().await;
            catalog
                .transact_commands(
                    None,
                    Default::default(),
                    ts,
                    None,
                    &mut [CatalogCommand::Metadata(Arc::new(revoke.clone()))],
                    &mut BTreeMap::new(),
                )
                .await
                .expect("commit grouped revoke");
            assert!(
                revoke
                    .compile(catalog.state())
                    .expect("replay revoke")
                    .ops
                    .is_empty()
            );

            let mut replacement = [
                CatalogCommand::DropObjects(Arc::new(DropStatement::new(
                    statement("DROP ROLE grant_a"),
                    Params::empty(),
                    session.meta(),
                ))),
                CatalogCommand::Metadata(Arc::new(command("CREATE ROLE grant_a"))),
            ];
            let ts = catalog.current_upper().await;
            catalog
                .transact_commands(
                    None,
                    Default::default(),
                    ts,
                    None,
                    &mut replacement,
                    &mut BTreeMap::new(),
                )
                .await
                .expect("replace grantee");
            let new_id = catalog
                .try_get_role_by_name("grant_a")
                .expect("replacement grantee")
                .id;
            assert_ne!(old_id, new_id);
            let ops = grant
                .compile(catalog.state())
                .expect("resolve replacement grantee")
                .ops;
            let [Op::UpdatePrivilege { privileges, .. }] = ops.as_slice() else {
                panic!("expected one grouped privilege operation");
            };
            assert!(privileges.iter().any(|acl| acl.grantee == new_id));
            assert!(privileges.iter().all(|acl| acl.grantee != old_id));
            catalog.expire().await;
        })
        .await;
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)]
    async fn system_reset_notices_follow_current_values() {
        Catalog::with_debug(|mut catalog| async move {
            let mut session = Session::dummy();
            session.initialize_role_metadata(mz_sql::session::user::MZ_SYSTEM_ROLE_ID);
            session
                .start_transaction(mz_ore::now::to_datetime(1000), None, None)
                .expect("start transaction");
            let name = vars::MAX_CONCURRENT_OCC_WRITES.name();
            catalog
                .state
                .system_config_mut()
                .reset(name)
                .expect("restore default");
            let initial = catalog
                .state()
                .system_config()
                .get(name)
                .expect("registered parameter")
                .value()
                .parse::<usize>()
                .expect("integer parameter");
            let mut command = MetadataStatement::new(
                statement("ALTER SYSTEM RESET ALL"),
                Params::empty(),
                session.meta(),
            );
            for changed in [false, true, false] {
                if changed {
                    catalog
                        .state
                        .system_config_mut()
                        .set(name, VarInput::Flat(&(initial + 1).to_string()))
                        .expect("override parameter");
                } else {
                    catalog
                        .state
                        .system_config_mut()
                        .reset(name)
                        .expect("restore default");
                }
                let ops = command.compile(catalog.state()).expect("compile reset").ops;
                assert!(matches!(ops.as_slice(), [Op::ResetAllSystemConfiguration]));
                assert_eq!(
                    command
                        .adapter_notices()
                        .iter()
                        .any(|notice| matches!(notice,
                    AdapterNotice::StartupOnlyVarUpdated { var_name } if var_name == name)),
                    changed
                );
            }
            catalog.expire().await;
        })
        .await;
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)]
    async fn system_set_rechecks_network_policy_existence() {
        Catalog::with_debug(|mut catalog| async move {
            catalog.state.system_config_mut()
                .set("enable_network_policies", VarInput::Flat("true"))
                .expect("enable network policies");
            let mut session = Session::dummy();
            session.initialize_role_metadata(mz_sql::session::user::MZ_SYSTEM_ROLE_ID);
            session.start_transaction(mz_ore::now::to_datetime(1000), None, None)
                .expect("start transaction");
            let create = MetadataStatement::new(
                statement("CREATE NETWORK POLICY replay_policy (RULES (r1 (address='0.0.0.0/0', action='allow', direction='ingress')))"),
                Params::empty(), session.meta());
            let ts = catalog.current_upper().await;
            catalog.transact_commands(None, Default::default(), ts, None,
                &mut [CatalogCommand::Metadata(Arc::new(create))], &mut BTreeMap::new())
                .await.expect("create policy");
            let mut command = MetadataStatement::new(
                statement("ALTER SYSTEM SET network_policy = 'replay_policy'"),
                Params::empty(), session.meta());
            command.compile(catalog.state()).expect("policy exists during preparation");
            let drop = DropStatement::new(statement("DROP NETWORK POLICY replay_policy"),
                Params::empty(), session.meta());
            let ts = catalog.current_upper().await;
            catalog.transact_commands(None, Default::default(), ts, None,
                &mut [CatalogCommand::DropObjects(Arc::new(drop))], &mut BTreeMap::new())
                .await.expect("drop policy before replay");
            let error = match command.compile(catalog.state()) {
                Err(error) => error,
                Ok(_) => panic!("replay accepted a removed policy"),
            };
            assert!(error.to_string().contains("no network policy with such name exists"), "{error}");
            catalog.expire().await;
        }).await;
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)]
    async fn retention_noops_preserve_missing_object_notices() {
        Catalog::with_debug(|mut catalog| async move {
            catalog
                .state
                .system_config_mut()
                .set("enable_index_options", VarInput::Flat("true"))
                .expect("enable index retention");
            let mut session = Session::dummy();
            session.initialize_role_metadata(mz_sql::session::user::MZ_SYSTEM_ROLE_ID);
            session
                .start_transaction(mz_ore::now::to_datetime(1000), None, None)
                .expect("start transaction");
            for sql in [
                "ALTER INDEX IF EXISTS missing SET (RETAIN HISTORY FOR '2s')",
                "ALTER TABLE IF EXISTS missing SET (RETAIN HISTORY FOR '2s')",
                "ALTER SOURCE IF EXISTS missing SET (RETAIN HISTORY FOR '2s')",
            ] {
                let statement = statement(sql);
                assert!(MetadataStatement::supports_statement(&statement));
                let mut command =
                    MetadataStatement::new(statement, Params::empty(), session.meta());
                let ops = command
                    .compile(catalog.state())
                    .expect("missing object no-op")
                    .ops;
                assert!(ops.is_empty());
                assert!(matches!(
                    command.notices(),
                    [PlanNotice::ObjectDoesNotExist { .. }]
                ));
                assert!(command.adapter_notices().is_empty());
            }
            catalog.expire().await;
        })
        .await;
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)]
    async fn metadata_commands_resolve_prefix_and_reused_names() {
        Catalog::with_debug(|mut catalog| async move {
            let mut session = Session::dummy();
            session.initialize_role_metadata(mz_sql::session::user::MZ_SYSTEM_ROLE_ID);
            session
                .start_transaction(mz_ore::now::to_datetime(1000), None, None)
                .expect("start transaction");
            let command = |sql: &str| {
                CatalogCommand::Metadata(Arc::new(MetadataStatement::new(
                    statement(sql),
                    Params::empty(),
                    session.meta(),
                )))
            };
            let mut commands = [
                command("CREATE ROLE metadata_role"),
                command("ALTER ROLE metadata_role SET search_path TO original"),
                command("COMMENT ON ROLE metadata_role IS 'first'"),
            ];
            let ts = catalog.current_upper().await;
            catalog
                .transact_commands(
                    None,
                    Default::default(),
                    ts,
                    None,
                    &mut commands,
                    &mut BTreeMap::new(),
                )
                .await
                .expect("comment sees role created in prefix");
            let original_id = catalog
                .try_get_role_by_name("metadata_role")
                .expect("original role")
                .id;
            assert_eq!(
                catalog
                    .state()
                    .comments
                    .get_object_comments(CommentObjectId::Role(original_id))
                    .expect("role comment")
                    .get(&None)
                    .map(String::as_str),
                Some("first")
            );

            let mut comment = MetadataStatement::new(
                statement("COMMENT ON ROLE metadata_role IS 'replacement'"),
                Params::empty(),
                session.meta(),
            );
            comment
                .compile(catalog.state())
                .expect("initial comment target exists");
            let mut alter = MetadataStatement::new(
                statement("ALTER ROLE metadata_role SET cluster TO 'quickstart'"),
                Params::empty(),
                session.meta(),
            );
            alter
                .compile(catalog.state())
                .expect("initial role alteration");
            let mut commands = [
                CatalogCommand::DropObjects(Arc::new(DropStatement::new(
                    statement("DROP ROLE metadata_role"),
                    Params::empty(),
                    session.meta(),
                ))),
                command("CREATE ROLE metadata_role"),
                CatalogCommand::Metadata(Arc::new(comment)),
                command("ALTER ROLE metadata_role SET search_path TO replacement"),
                CatalogCommand::Metadata(Arc::new(alter)),
            ];
            let ts = catalog.current_upper().await;
            catalog
                .transact_commands(
                    None,
                    Default::default(),
                    ts,
                    None,
                    &mut commands,
                    &mut BTreeMap::new(),
                )
                .await
                .expect("replan comment against replacement role");
            let replacement_id = catalog
                .try_get_role_by_name("metadata_role")
                .expect("replacement role")
                .id;
            assert_ne!(original_id, replacement_id);
            let role = catalog
                .try_get_role_by_name("metadata_role")
                .expect("replacement role");
            assert_eq!(
                role.vars.map.get("search_path"),
                Some(&OwnedVarInput::Flat("replacement".into()))
            );
            assert_eq!(
                role.vars.map.get("cluster"),
                Some(&OwnedVarInput::Flat("quickstart".into()))
            );
            let CatalogCommand::Metadata(alter) = commands.last().expect("alter command") else {
                panic!("expected metadata command");
            };
            assert!(
                matches!(alter.adapter_notices(), [AdapterNotice::VarDefaultUpdated {
                role: Some(role), var_name: Some(var),
            }] if role == "metadata_role" && var == "cluster")
            );
            assert!(
                catalog
                    .state()
                    .comments
                    .get_object_comments(CommentObjectId::Role(original_id))
                    .is_none()
            );
            assert_eq!(
                catalog
                    .state()
                    .comments
                    .get_object_comments(CommentObjectId::Role(replacement_id))
                    .expect("replacement comment")
                    .get(&None)
                    .map(String::as_str),
                Some("replacement")
            );

            let mut limited = catalog.state().clone();
            limited
                .system_config_mut()
                .set("max_roles", VarInput::Flat("0"))
                .expect("set role quota");
            let mut create = MetadataStatement::new(
                statement("CREATE ROLE over_quota"),
                Params::empty(),
                session.meta(),
            );
            assert!(matches!(
                create.compile(&limited),
                Err(AdapterError::ResourceExhaustion { .. })
            ));

            let revision = catalog.transient_revision();
            let mut commands = [
                command("CREATE ROLE aborted_role"),
                command("COMMENT ON ROLE missing_role IS 'invalid'"),
            ];
            let ts = catalog.current_upper().await;
            assert!(
                catalog
                    .transact_commands(
                        None,
                        Default::default(),
                        ts,
                        None,
                        &mut commands,
                        &mut BTreeMap::new()
                    )
                    .await
                    .is_err()
            );
            assert!(catalog.try_get_role_by_name("aborted_role").is_none());
            assert_eq!(catalog.transient_revision(), revision);
            catalog.expire().await;
        })
        .await;
    }
}

#[cfg(test)]
mod policy_tests;

#[cfg(test)]
mod type_tests;
