// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Role membership changes checked against the current role graph.

use mz_sql::catalog::CatalogRole;
use mz_sql::plan::{self, Plan};

use crate::catalog::{CatalogState, Op};
use crate::{AdapterError, AdapterNotice};

pub(super) fn compile(
    state: &CatalogState,
    plan: Plan,
    notices: &mut Vec<AdapterNotice>,
) -> Result<Vec<Op>, AdapterError> {
    let (role_ids, member_ids, grantor_id, grant) = match plan {
        Plan::GrantRole(plan::GrantRolePlan {
            role_ids,
            member_ids,
            grantor_id,
        }) => (role_ids, member_ids, grantor_id, true),
        Plan::RevokeRole(plan::RevokeRolePlan {
            role_ids,
            member_ids,
            grantor_id,
        }) => (role_ids, member_ids, grantor_id, false),
        _ => unreachable!("membership plan validated"),
    };
    let mut ops = Vec::with_capacity(role_ids.len() * member_ids.len());
    for role_id in role_ids {
        for member_id in &member_ids {
            let exists = state
                .get_role(member_id)
                .membership()
                .contains_key(&role_id);
            if exists == grant {
                let role_name = state.get_role(&role_id).name().to_string();
                let member_name = state.get_role(member_id).name().to_string();
                // No-ops must still reject reserved members and ungrantable roles.
                state.ensure_not_reserved_role(member_id)?;
                state.ensure_grantable_role(&role_id)?;
                notices.push(if grant {
                    AdapterNotice::RoleMembershipAlreadyExists {
                        role_name,
                        member_name,
                    }
                } else {
                    AdapterNotice::RoleMembershipDoesNotExists {
                        role_name,
                        member_name,
                    }
                });
            } else if grant {
                ops.push(Op::GrantRole {
                    role_id,
                    member_id: *member_id,
                    grantor_id,
                });
            } else {
                ops.push(Op::RevokeRole {
                    role_id,
                    member_id: *member_id,
                    grantor_id,
                });
            }
        }
    }
    Ok(ops)
}
