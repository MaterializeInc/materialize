// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! ALTER SYSTEM validation and success notices against the commit catalog.

use mz_adapter_types::dyncfgs::ENABLE_EXPRESSION_CACHE;
use mz_sql::plan::{self, Plan, VariableValue};
use mz_sql::rbac;
use mz_sql::session::metadata::SessionMetadata;
use mz_sql::session::user::UserKind;
use mz_sql::session::vars::{
    self, MAX_CONCURRENT_OCC_WRITES, NETWORK_POLICY, OwnedVarInput, Var, VarError,
};

use crate::catalog::{self, CatalogState, Op};
use crate::session::SessionMeta;
use crate::{AdapterError, AdapterNotice};

pub(super) fn compile(
    state: &CatalogState,
    session: &SessionMeta,
    plan: Plan,
) -> Result<(Op, Vec<AdapterNotice>), AdapterError> {
    let mut notices = Vec::new();
    let op = match plan {
        Plan::AlterSystemSet(plan::AlterSystemSetPlan { name, value }) => {
            is_user_allowed_to_alter_system(state, session, Some(&name))?;
            if name.eq_ignore_ascii_case(NETWORK_POLICY.name()) {
                validate_alter_system_network_policy(state, session, &value)?;
            }
            named_notices(&name, &mut notices);
            match value {
                VariableValue::Values(values) => Op::UpdateSystemConfiguration {
                    name,
                    value: OwnedVarInput::SqlSet(values),
                },
                VariableValue::Default => Op::ResetSystemConfiguration { name },
            }
        }
        Plan::AlterSystemReset(plan::AlterSystemResetPlan { name }) => {
            is_user_allowed_to_alter_system(state, session, Some(&name))?;
            named_notices(&name, &mut notices);
            Op::ResetSystemConfiguration { name }
        }
        Plan::AlterSystemResetAll(_) => {
            is_user_allowed_to_alter_system(state, session, None)?;
            let config = state.system_config();
            let defaults = config.defaults();
            for name in startup_only_vars() {
                let current = config
                    .get(name)
                    .expect("startup-only parameter is a registered system var")
                    .value();
                if defaults
                    .get(name)
                    .is_some_and(|default| default != &current)
                {
                    notices.push(AdapterNotice::StartupOnlyVarUpdated {
                        var_name: name.to_string(),
                    });
                }
            }
            if config
                .iter()
                .chain(config.iter_session())
                .filter(|v| vars::is_session_default(v.name()))
                .any(|v| defaults.get(v.name()).is_some_and(|d| d != &v.value()))
            {
                notices.push(AdapterNotice::VarDefaultUpdated {
                    role: None,
                    var_name: None,
                });
            }
            Op::ResetAllSystemConfiguration
        }
        _ => unreachable!("ALTER SYSTEM plan validated"),
    };
    Ok((op, notices))
}

// These parameters size the OCC semaphore and select the expression cache at
// startup. Committing a new value cannot reconfigure the running process.
fn startup_only_vars() -> [&'static str; 2] {
    [
        MAX_CONCURRENT_OCC_WRITES.name(),
        ENABLE_EXPRESSION_CACHE.name(),
    ]
}

fn named_notices(name: &str, notices: &mut Vec<AdapterNotice>) {
    if startup_only_vars()
        .iter()
        .any(|n| n.eq_ignore_ascii_case(name))
    {
        notices.push(AdapterNotice::StartupOnlyVarUpdated {
            var_name: name.to_string(),
        });
    }
    if vars::is_session_default(name) {
        notices.push(AdapterNotice::VarDefaultUpdated {
            role: None,
            var_name: Some(name.to_string()),
        });
    }
}

// TODO(jkosh44) Move this into rbac.rs once RBAC is always on.
fn is_user_allowed_to_alter_system(
    state: &CatalogState,
    session: &SessionMeta,
    var_name: Option<&str>,
) -> Result<(), AdapterError> {
    match (session.user().kind(), var_name) {
        // Only internal superusers can reset all system variables.
        (UserKind::Superuser, None) if session.user().is_internal() => Ok(()),
        // Whether or not a variable can be modified depends if we're an internal superuser.
        (UserKind::Superuser, Some(name))
            if session.user().is_internal() || state.system_config().user_modifiable(name) =>
        {
            // In lieu of plumbing the user to all system config functions, just check that
            // the var is visible.
            let var = state.system_config().get(name)?;
            var.visible(session.user(), state.system_config())?;
            Ok(())
        }
        // If we're not a superuser, but the variable is user modifiable, indicate they can use
        // session variables.
        (UserKind::Regular, Some(name)) if state.system_config().user_modifiable(name) => Err(
            AdapterError::Unauthorized(rbac::UnauthorizedError::Superuser {
                action: format!("toggle the '{name}' system configuration parameter"),
            }),
        ),
        _ => Err(AdapterError::Unauthorized(
            rbac::UnauthorizedError::MzSystem {
                action: "alter system".into(),
            },
        )),
    }
}

fn validate_alter_system_network_policy(
    state: &CatalogState,
    session: &SessionMeta,
    policy_value: &plan::VariableValue,
) -> Result<(), AdapterError> {
    let policy_name = match &policy_value {
        // Make sure the compiled in default still exists.
        plan::VariableValue::Default => Some(NETWORK_POLICY.default_value().format()),
        plan::VariableValue::Values(values) if values.len() == 1 => values.iter().next().cloned(),
        plan::VariableValue::Values(values) => {
            tracing::warn!(?values, "can't set multiple network policies at once");
            None
        }
    };
    let maybe_network_policy = policy_name
        .as_ref()
        .and_then(|name| state.try_get_network_policy_by_name(name));
    let Some(network_policy) = maybe_network_policy else {
        return Err(AdapterError::PlanError(plan::PlanError::VarError(
            VarError::InvalidParameterValue {
                name: NETWORK_POLICY.name(),
                invalid_values: vec![policy_name.unwrap_or_else(|| "<none>".to_string())],
                reason: "no network policy with such name exists".to_string(),
            },
        )));
    };
    catalog::command::metadata::validate_network_policy_change(session, &network_policy.rules)
}
