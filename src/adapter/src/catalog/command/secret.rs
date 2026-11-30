// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Secret writes are external effects, not catalog transactions. A completed write
//! is retained across semantic replay and unpublished CREATE resources are cleaned up.

use std::sync::Arc;

use mz_catalog::memory::objects::{CatalogItem, Secret};
use mz_ore::secure::Zeroizing;
use mz_repr::{CatalogItemId, GlobalId};
use mz_sql::ast::{Raw, Statement};
use mz_sql::plan::{CreateSecretPlan, Params, Plan, PlanNotice};
use mz_sql::session::metadata::SessionMetadata;

use super::CommandExecution;
use crate::AdapterError;
use crate::catalog::{CatalogState, CommandExecutionError, CommandResponse, CommandWork, Op};
use crate::session::SessionMeta;

#[derive(Clone)]
pub(crate) struct SecretWrite {
    id: CatalogItemId,
    payload: Arc<Zeroizing<Vec<u8>>>,
}

impl std::fmt::Debug for SecretWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecretWrite")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

pub(crate) struct SecretWriteResponse {
    request: SecretWrite,
    result: Result<(), AdapterError>,
}

impl std::fmt::Debug for SecretWriteResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecretWriteResponse")
            .field("id", &self.request.id)
            .finish_non_exhaustive()
    }
}

impl SecretWrite {
    pub(crate) fn new(id: CatalogItemId, payload: Zeroizing<Vec<u8>>) -> Self {
        Self {
            id,
            payload: Arc::new(payload),
        }
    }

    pub(crate) async fn execute(
        self,
        controller: &dyn mz_secrets::SecretsController,
        reader: &mz_secrets::cache::CachingSecretsReader,
    ) -> SecretWriteResponse {
        let result = controller
            .ensure(self.id, &self.payload)
            .await
            .map_err(AdapterError::from);
        if result.is_ok() {
            reader.invalidate(self.id);
        }
        SecretWriteResponse {
            request: self,
            result,
        }
    }

    pub(crate) fn accept(&self, response: SecretWriteResponse) -> Result<(), AdapterError> {
        assert!(
            self.id == response.request.id
                && self.payload.as_slice() == response.request.payload.as_slice(),
            "secret write completion belongs to its request"
        );
        response.result
    }
}

#[derive(Clone)]
pub struct SecretStatement {
    statement: Arc<Statement<Raw>>,
    params: Params,
    session: Arc<SessionMeta>,
    create_id: Option<(CatalogItemId, GlobalId)>,
    write: Option<SecretWrite>,
    write_requested: bool,
    ensured: bool,
    notices: Vec<PlanNotice>,
    skipped_name: Option<String>,
}

impl std::fmt::Debug for SecretStatement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The AST, parameters, and evaluated payload can all contain secret material.
        f.debug_struct("SecretStatement")
            .field("create_id", &self.create_id)
            .finish_non_exhaustive()
    }
}

impl SecretStatement {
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
            write: None,
            write_requested: false,
            ensured: false,
            notices: Vec::new(),
            skipped_name: None,
        }
    }

    pub(crate) fn compile_create(
        &self,
        state: &CatalogState,
    ) -> Result<CreateSecretPlan, AdapterError> {
        let (plan, _, _) =
            super::plan_command(state, &self.statement, &self.params, &self.session)?;
        let Plan::CreateSecret(plan) = plan else {
            return Err(AdapterError::Unsupported("non-CREATE SECRET intent"));
        };
        Ok(plan)
    }

    pub(crate) fn allocate_create(&mut self, id: (CatalogItemId, GlobalId), payload: Vec<u8>) {
        assert!(
            self.create_id.is_none(),
            "secret IDs and payload must not change across retries"
        );
        self.create_id = Some(id);
        self.write = Some(SecretWrite::new(id.0, Zeroizing::new(payload)));
    }

    pub(super) fn compile(
        &mut self,
        state: &CatalogState,
        index: usize,
        response: Option<CommandResponse>,
    ) -> Result<CommandExecution<'_>, CommandExecutionError> {
        let (plan, _, notices) =
            super::plan_command(state, &self.statement, &self.params, &self.session)?;
        let Plan::CreateSecret(plan) = plan else {
            return Err(AdapterError::Unsupported("non-CREATE SECRET intent").into());
        };
        let write = self
            .write
            .as_ref()
            .expect("secret payload evaluated at admission");
        if let Some(response) = response {
            let CommandResponse::SecretWrite(response) = response else {
                unreachable!("response belongs to its command");
            };
            write.accept(response)?;
            self.ensured = true;
        }
        if !self.ensured {
            self.write_requested = true;
            return Err(CommandExecutionError::Pending {
                index,
                work: CommandWork::SecretWrite(write.clone()),
            });
        }
        let (id, global_id) = self.create_id.expect("secret IDs allocated at admission");
        let ops = vec![Op::CreateItem {
            id,
            name: plan.name.clone(),
            item: CatalogItem::Secret(Secret {
                create_sql: plan.secret.create_sql,
                global_id,
            }),
            owner_id: *self.session.current_role_id(),
        }];
        state.validate_resource_limits(&ops, self.session.conn_id())?;
        self.notices = notices;
        Ok(CommandExecution::create_item(
            ops,
            id,
            plan.name.item,
            plan.if_not_exists,
            &mut self.skipped_name,
        ))
    }

    pub(crate) fn effect_started(&self) -> bool {
        self.write_requested
    }

    pub(crate) fn cleanup_secret_id(&self) -> Option<CatalogItemId> {
        self.create_id
            .filter(|_| self.write_requested)
            .map(|(id, _)| id)
    }

    pub(crate) fn notices(&self) -> &[PlanNotice] {
        &self.notices
    }
    pub(crate) fn skipped_name(&self) -> Option<&str> {
        self.skipped_name.as_deref()
    }
}

pub(crate) fn plan_alter(
    state: &CatalogState,
    statement: &Statement<Raw>,
    params: &Params,
    session: &SessionMeta,
) -> Result<(mz_sql::plan::AlterSecretPlan, Vec<PlanNotice>), AdapterError> {
    let (plan, _, notices) = super::plan_command(state, statement, params, session)?;
    let Plan::AlterSecret(plan) = plan else {
        return Err(AdapterError::Unsupported("non-ALTER SECRET intent"));
    };
    Ok((plan, notices))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{Catalog, command::CatalogCommand};
    use crate::session::Session;
    use std::collections::BTreeMap;

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)]
    async fn secret_replay_reuses_write_and_resolves_current_schema() {
        Catalog::with_debug(|mut catalog| async move {
            let mut session = Session::dummy();
            session.initialize_role_metadata(mz_sql::session::user::MZ_SYSTEM_ROLE_ID);
            session.start_transaction(mz_ore::now::to_datetime(1000), None, None)
                .expect("start invoking transaction");
            let raw = mz_sql_parser::parser::parse_statements(
                "CREATE SECRET IF NOT EXISTS materialize.public.replayed_secret AS 'sensitive-test-payload'",
            ).expect("parse secret statement").remove(0).ast;
            let mut command = SecretStatement::new(Arc::new(raw), Params::empty(), session.meta());
            let original = command.compile_create(catalog.state()).expect("initial secret plan").name;
            let ts = catalog.current_upper().await;
            let ids = catalog.allocate_user_ids(1, ts).await.expect("allocate secret IDs")
                .pop().expect("allocated one ID pair");
            command.allocate_create(ids, b"sensitive-test-payload".to_vec());
            assert!(command.cleanup_secret_id().is_none(), "no cleanup before write admission");
            let request = match command.compile(catalog.state(), 0, None) {
                Err(CommandExecutionError::Pending {
                    work: CommandWork::SecretWrite(request), ..
                }) => request,
                _ => panic!("first compile must request one external write"),
            };
            assert_eq!(command.cleanup_secret_id(), Some(ids.0));
            let response = SecretWriteResponse { request, result: Ok(()) };
            for debug in [format!("{command:?}"), format!("{response:?}"), format!("{:?}", response.request)] {
                assert!(!debug.contains("sensitive-test-payload"), "debug output must redact secret material");
            }
            let ts = catalog.current_upper().await;
            catalog.transact(None, ts, None, vec![
                Op::RenameSchema {
                    database_spec: original.qualifiers.database_spec,
                    schema_spec: original.qualifiers.schema_spec,
                    new_name: "prior_public".into(), check_reserved_names: true,
                },
                Op::CreateSchema {
                    database_id: original.qualifiers.database_spec,
                    schema_name: "public".into(), owner_id: *session.current_role_id(),
                },
            ]).await.expect("replace destination while write is outstanding");
            // Discard one compiled candidate, as a catalog retry does, without
            // discarding the already completed external write.
            drop(command.compile(catalog.state(), 0, Some(CommandResponse::SecretWrite(response)))
                .expect("consume successful write"));
            let mut commands = [CatalogCommand::CreateSecret(Arc::new(command))];
            let ts = catalog.current_upper().await;
            let created = catalog.transact_commands(
                None, Default::default(), ts, None, &mut commands, &mut BTreeMap::new(),
            ).await.expect("publish current schema without requesting a second write");
            assert!(!created.catalog_updates.is_empty());
            let entry = catalog.get_entry(&ids.0);
            assert_ne!(entry.name().qualifiers.schema_spec, original.qualifiers.schema_spec);
            assert_eq!(catalog.resolve_full_name(entry.name(), None).schema, "public");
            catalog.expire().await;
        }).await;
    }
}
