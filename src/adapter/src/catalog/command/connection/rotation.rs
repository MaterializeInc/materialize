// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Rotation authorizes an overwrite after read preparation. Once admitted, the
//! effect is never replayed and publication stays pinned to its original target.

use super::RotatedKeys;
use crate::AdapterError;
use crate::catalog::command::{CommandExecution, plan_command, secret::SecretWrite};
use crate::catalog::{CatalogState, CommandExecutionError, CommandResponse, CommandWork, Op};
use crate::session::SessionMeta;
use mz_ore::secure::Zeroizing;
use mz_repr::CatalogItemId;
use mz_sql::ast::{Raw, Statement};
use mz_sql::plan::{AlterConnectionAction, Params, Plan, PlanNotice};
use mz_ssh_util::keys::SshKeyPairSet;
use std::sync::Arc;

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct RotationRead {
    id: CatalogItemId,
    create_sql: String,
}

impl std::fmt::Debug for RotationRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RotationRead")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

pub(crate) struct RotationReadResponse {
    request: RotationRead,
    result: Result<(SecretWrite, [String; 2]), AdapterError>,
}

impl std::fmt::Debug for RotationReadResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RotationReadResponse")
            .field("id", &self.request.id)
            .finish_non_exhaustive()
    }
}

impl RotationRead {
    pub(crate) async fn execute(
        self,
        controller: &dyn mz_secrets::SecretsController,
    ) -> RotationReadResponse {
        let result = async {
            let bytes = Zeroizing::new(controller.reader().read(self.id).await?);
            let keys = SshKeyPairSet::from_bytes(&bytes)?.rotate()?;
            Ok((
                SecretWrite::new(self.id, keys.to_bytes()),
                [
                    keys.primary().ssh_public_key(),
                    keys.secondary().ssh_public_key(),
                ],
            ))
        }
        .await;
        RotationReadResponse {
            request: self,
            result,
        }
    }
}

#[derive(Clone)]
enum Phase {
    Resolve,
    Reading(RotationRead),
    Writing {
        write: SecretWrite,
        publication: Arc<RotatedKeys>,
    },
    Written(Arc<RotatedKeys>),
    Noop,
}

#[derive(Clone)]
pub struct RotateKeysStatement {
    statement: Arc<Statement<Raw>>,
    params: Params,
    session: Arc<SessionMeta>,
    phase: Phase,
    notices: Vec<PlanNotice>,
}

impl std::fmt::Debug for RotateKeysStatement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RotateKeysStatement")
            .field("effect_started", &self.effect_started())
            .finish_non_exhaustive()
    }
}

impl RotateKeysStatement {
    pub(crate) fn new(
        statement: Arc<Statement<Raw>>,
        params: Params,
        session: SessionMeta,
    ) -> Self {
        Self {
            statement,
            params,
            session: Arc::new(session),
            phase: Phase::Resolve,
            notices: Vec::new(),
        }
    }

    pub(crate) fn plan(&self, state: &CatalogState) -> Result<Plan, AdapterError> {
        Ok(plan_command(state, &self.statement, &self.params, &self.session)?.0)
    }

    pub(crate) fn effect_started(&self) -> bool {
        matches!(self.phase, Phase::Writing { .. } | Phase::Written(_))
    }

    pub(crate) fn notices(&self) -> &[PlanNotice] {
        &self.notices
    }

    pub(in crate::catalog) fn compile(
        &mut self,
        state: &CatalogState,
        index: usize,
        response: Option<CommandResponse>,
    ) -> Result<CommandExecution<'_>, CommandExecutionError> {
        match self.phase.clone() {
            Phase::Resolve | Phase::Reading(_) => {
                let (plan, _, notices) =
                    plan_command(state, &self.statement, &self.params, &self.session)?;
                self.notices = notices;
                let plan = match plan {
                    Plan::AlterNoop(_) => {
                        self.phase = Phase::Noop;
                        return Err(CommandExecutionError::CompleteWithoutCommit { index });
                    }
                    Plan::AlterConnection(plan)
                        if matches!(plan.action, AlterConnectionAction::RotateKeys) =>
                    {
                        plan
                    }
                    _ => return Err(AdapterError::Unsupported("non-ROTATE KEYS intent").into()),
                };
                let request = RotationRead {
                    id: plan.id,
                    create_sql: state
                        .get_entry(&plan.id)
                        .connection()
                        .expect("planned SSH connection")
                        .create_sql
                        .clone(),
                };
                if let Phase::Reading(expected) = &self.phase {
                    let Some(CommandResponse::RotationRead(response)) = response else {
                        unreachable!("rotation read must complete before resumption");
                    };
                    assert!(
                        response.request == *expected,
                        "rotation read belongs to its request"
                    );
                    if request == *expected {
                        let (write, public_keys) = response.result?;
                        self.phase = Phase::Writing {
                            write: write.clone(),
                            publication: Arc::new(RotatedKeys::new(
                                request.id,
                                request.create_sql,
                                public_keys,
                            )),
                        };
                        return Err(CommandExecutionError::Pending {
                            index,
                            work: CommandWork::SecretWrite(write),
                        });
                    }
                } else {
                    assert!(response.is_none(), "unprepared rotation has no response");
                }
                self.phase = Phase::Reading(request.clone());
                Err(CommandExecutionError::Pending {
                    index,
                    work: CommandWork::RotationRead(request),
                })
            }
            Phase::Writing { write, publication } => {
                let Some(CommandResponse::SecretWrite(response)) = response else {
                    unreachable!("admitted rotation write must complete before resumption");
                };
                write.accept(response)?;
                self.phase = Phase::Written(Arc::clone(&publication));
                self.publish(state, publication)
            }
            Phase::Written(publication) => {
                assert!(
                    response.is_none(),
                    "completed rotation has no outstanding work"
                );
                self.publish(state, publication)
            }
            Phase::Noop => Err(CommandExecutionError::CompleteWithoutCommit { index }),
        }
    }

    fn publish(
        &self,
        state: &CatalogState,
        publication: Arc<RotatedKeys>,
    ) -> Result<CommandExecution<'_>, CommandExecutionError> {
        // Authorization belongs to write admission. Resolving the SQL again here
        // could redirect an already performed overwrite to a different object.
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let catalog = state.for_session_metadata(self.session.as_ref(), tx);
        mz_sql::rbac::check_session_roles(&catalog, self.session.as_ref())
            .map_err(AdapterError::from)?;
        if state.try_get_entry(&publication.id).is_none() {
            return Err(AdapterError::ConcurrentDependencyDrop {
                dependency_kind: "catalog item",
                dependency_id: publication.id.to_string(),
            }
            .into());
        }
        Ok(CommandExecution::raw(vec![Op::RotatedKeys(publication)]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{Catalog, command::CatalogCommand};
    use crate::session::Session;
    use std::collections::BTreeMap;

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)]
    async fn missing_rotation_completes_without_external_work_or_durable_commit() {
        Catalog::with_debug(|mut catalog| async move {
            let mut session = Session::dummy();
            session.initialize_role_metadata(mz_sql::session::user::MZ_SYSTEM_ROLE_ID);
            session.start_transaction(mz_ore::now::to_datetime(1000), None, None)
                .expect("start invoking transaction");
            // Missing IF EXISTS targets bypass action validation in the SQL planner.
            let raw = mz_sql_parser::parser::parse_statements(
                "ALTER CONNECTION IF EXISTS materialize.public.absent_rotation ROTATE KEYS, RESET (PORT)",
            ).expect("parse rotation").remove(0).ast;
            let mut commands = [CatalogCommand::RotateKeys(Arc::new(RotateKeysStatement::new(
                Arc::new(raw), Params::empty(), session.meta(),
            )))];
            let upper = catalog.current_upper().await;
            assert!(matches!(
                catalog.transact_commands(None, Default::default(), upper, None,
                    &mut commands, &mut BTreeMap::new()).await,
                Err(CommandExecutionError::CompleteWithoutCommit { index: 0 }),
            ), "missing rotation must complete without requesting external work");
            assert_eq!(catalog.current_upper().await, upper, "no-op must not commit an empty transaction");
            assert_eq!(commands[0].notices().len(), 1, "retain the missing-object notice");
            catalog.expire().await;
        }).await;
    }
}
