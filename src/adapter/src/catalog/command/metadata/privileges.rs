// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Privilege updates resolved against current roles, objects, and ACLs.

use crate::catalog::{self, CatalogState, Op, UpdatePrivilegeVariant};
use crate::session::SessionMeta;
use crate::{AdapterError, AdapterNotice};
use mz_repr::adt::mz_acl_item::MzAclItem;
use mz_repr::role_id::RoleId;
use mz_sql::catalog::{ErrorMessageObjectDescription, SessionCatalog};
use mz_sql::names::{ResolvedDatabaseSpecifier, SchemaSpecifier, SystemObjectId};
use mz_sql::plan::{self, Plan, UpdatePrivilege};
use mz_sql::rbac;
use mz_sql::session::metadata::SessionMetadata;
use std::borrow::Cow;

pub(super) fn compile(
    state: &CatalogState,
    session: &SessionMeta,
    plan: Plan,
) -> Result<(Vec<Op>, Vec<AdapterNotice>), AdapterError> {
    match plan {
        Plan::GrantPrivileges(plan::GrantPrivilegesPlan {
            update_privileges,
            grantees,
        }) => update(
            state,
            session,
            update_privileges,
            grantees,
            UpdatePrivilegeVariant::Grant,
        ),
        Plan::RevokePrivileges(plan::RevokePrivilegesPlan {
            update_privileges,
            revokees,
        }) => update(
            state,
            session,
            update_privileges,
            revokees,
            UpdatePrivilegeVariant::Revoke,
        ),
        Plan::AlterDefaultPrivileges(plan) => Ok((defaults(state, session, plan)?, Vec::new())),
        _ => unreachable!("privilege plan validated"),
    }
}

fn update(
    state: &CatalogState,
    session: &SessionMeta,
    update_privileges: Vec<UpdatePrivilege>,
    grantees: Vec<RoleId>,
    variant: UpdatePrivilegeVariant,
) -> Result<(Vec<Op>, Vec<AdapterNotice>), AdapterError> {
    let mut ops = Vec::with_capacity(update_privileges.len());
    let mut warnings = Vec::new();
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let catalog = state.for_session_metadata(session, tx);

    for UpdatePrivilege {
        acl_mode,
        target_id,
        grantor,
        acl_from_all,
    } in update_privileges
    {
        let actual_object_type = catalog.get_system_object_type(&target_id);
        // For all relations we allow all applicable table privileges, but send a warning if the
        // privilege isn't actually applicable to the object type. We skip the warning when the
        // user used the `ALL [PRIVILEGES]` shorthand: the user did not explicitly name a
        // non-applicable privilege, and via PostgreSQL-compatible `ON TABLE <view>` syntax
        // `ALL` deliberately expands to the full table set.
        if actual_object_type.is_relation() && !acl_from_all {
            let applicable_privileges = rbac::all_object_privileges(actual_object_type);
            let non_applicable_privileges = acl_mode.difference(applicable_privileges);
            if !non_applicable_privileges.is_empty() {
                let object_description =
                    ErrorMessageObjectDescription::from_sys_id(&target_id, &catalog);
                warnings.push(AdapterNotice::NonApplicablePrivilegeTypes {
                    non_applicable_privileges,
                    object_description,
                })
            }
        }

        if let SystemObjectId::Object(object_id) = &target_id {
            state.ensure_not_reserved_object(object_id, session.conn_id())?;
        }

        let privileges = catalog
            .get_privileges(&target_id)
            // Should be unreachable since the parser will refuse to parse grant/revoke
            // statements on objects without privileges.
            .ok_or(AdapterError::Unsupported(
                "GRANTs/REVOKEs on an object type with no privileges",
            ))?;

        // Collect every grantee's change to this target into one op, so a bulk grant/revoke
        // touching one object is a single durable write rather than one per grantee.
        let mut target_privileges = Vec::with_capacity(grantees.len());
        for grantee in &grantees {
            state.ensure_not_system_role(grantee)?;
            state.ensure_not_predefined_role(grantee)?;
            let existing_privilege = privileges
                .get_acl_item(grantee, &grantor)
                .map(Cow::Borrowed)
                .unwrap_or_else(|| Cow::Owned(MzAclItem::empty(*grantee, grantor)));

            // Skip grantees for which the grant/revoke would be a no-op.
            let changes = match variant {
                UpdatePrivilegeVariant::Grant => !existing_privilege.acl_mode.contains(acl_mode),
                UpdatePrivilegeVariant::Revoke => !existing_privilege
                    .acl_mode
                    .intersection(acl_mode)
                    .is_empty(),
            };
            if changes {
                target_privileges.push(MzAclItem {
                    grantee: *grantee,
                    grantor,
                    acl_mode,
                });
            }
        }
        if !target_privileges.is_empty() {
            ops.push(catalog::Op::UpdatePrivilege {
                target_id: target_id.clone(),
                privileges: target_privileges,
                variant,
            });
        }
    }

    Ok((ops, warnings))
}

fn defaults(
    state: &CatalogState,
    session: &SessionMeta,
    plan::AlterDefaultPrivilegesPlan {
        privilege_objects,
        privilege_acl_items,
        is_grant,
    }: plan::AlterDefaultPrivilegesPlan,
) -> Result<Vec<Op>, AdapterError> {
    let mut ops = Vec::with_capacity(privilege_objects.len() * privilege_acl_items.len());
    let variant = if is_grant {
        UpdatePrivilegeVariant::Grant
    } else {
        UpdatePrivilegeVariant::Revoke
    };
    for privilege_object in &privilege_objects {
        state.ensure_not_system_role(&privilege_object.role_id)?;
        state.ensure_not_predefined_role(&privilege_object.role_id)?;
        if let Some(database_id) = privilege_object.database_id {
            state.ensure_not_reserved_object(&database_id.into(), session.conn_id())?;
        }
        if let Some(schema_id) = privilege_object.schema_id {
            let database_spec: ResolvedDatabaseSpecifier = privilege_object.database_id.into();
            let schema_spec: SchemaSpecifier = schema_id.into();

            state.ensure_not_reserved_object(
                &(database_spec, schema_spec).into(),
                session.conn_id(),
            )?;
        }
        for privilege_acl_item in &privilege_acl_items {
            state.ensure_not_system_role(&privilege_acl_item.grantee)?;
            state.ensure_not_predefined_role(&privilege_acl_item.grantee)?;
            ops.push(catalog::Op::UpdateDefaultPrivilege {
                privilege_object: privilege_object.clone(),
                privilege_acl_item: privilege_acl_item.clone(),
                variant,
            })
        }
    }

    Ok(ops)
}
