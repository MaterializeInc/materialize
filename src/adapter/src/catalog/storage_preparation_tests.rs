// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use itertools::Itertools;
use mz_ore::now::NowFn;
use mz_sql::plan::PlanError;
use mz_sql::pure::{
    PurifiedStatement, StoragePreparation, StoragePreparationResponse, StoragePreparationStatus,
};
use mz_sql::session::vars::VarInput;
use mz_storage_types::configuration::StorageConfiguration;

use crate::catalog::{Catalog, CatalogState};

fn storage_statement(
    state: &CatalogState,
    sql: &str,
) -> Result<mz_sql::ast::Statement<mz_sql::names::Aug>, PlanError> {
    let statement = mz_sql_parser::parser::parse_statements(sql)
        .expect("parse source statement")
        .remove(0)
        .ast;
    let (statement, _) = mz_sql::names::resolve(&state.for_system_session(), statement)?;
    Ok(statement)
}

const CLOCK_SOURCE: &str = "CREATE SOURCE clock_src FROM LOAD GENERATOR CLOCK";

fn resolve(
    preparation: &StoragePreparation,
    state: &CatalogState,
) -> Result<StoragePreparationStatus, PlanError> {
    preparation.resolve(
        &state.for_system_session(),
        storage_statement(state, CLOCK_SOURCE)?,
    )
}

fn finish(
    preparation: &mut StoragePreparation,
    state: &CatalogState,
    response: StoragePreparationResponse,
) -> Result<StoragePreparationStatus, PlanError> {
    preparation.finish(
        &state.for_system_session(),
        storage_statement(state, CLOCK_SOURCE)?,
        response,
    )
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn source_preparation_checks_current_inputs() {
    Catalog::with_debug(|catalog| async move {
        let mut state = catalog.state().clone();
        for (name, value) in [
            ("enable_load_generator_clock", "true"),
            ("enable_create_table_from_source", "true"),
            ("force_source_table_syntax", "false"),
        ] {
            state
                .system_config_mut()
                .set(name, VarInput::Flat(value))
                .expect("set catalog parameter");
        }
        let clock = Arc::new(AtomicU64::new(1000));
        state.config.now = NowFn::from({
            let clock = Arc::clone(&clock);
            move || clock.load(Ordering::SeqCst)
        });
        let storage = StorageConfiguration::new(
            state.config.connection_context.clone(),
            mz_storage_types::dyncfgs::all_dyncfgs(Default::default()),
        );
        let mut preparation = StoragePreparation::new(1000);
        let StoragePreparationStatus::Pending(request) =
            resolve(&preparation, &state).expect("resolve source preparation")
        else {
            panic!("metadata preparation must be requested");
        };
        let original_input = request.execute(&storage).await;
        let late_input = request.execute(&storage).await;
        let StoragePreparationStatus::Ready(original) =
            finish(&mut preparation, &state, original_input).expect("accept source preparation")
        else {
            panic!("matching metadata must be reused");
        };

        clock.store(2000, Ordering::SeqCst);
        state
            .system_config_mut()
            .set("max_tables", VarInput::Flat("999"))
            .expect("set catalog parameter");
        let StoragePreparationStatus::Ready(reused) =
            resolve(&preparation, &state).expect("resolve source preparation")
        else {
            panic!("unrelated catalog changes must not require metadata preparation");
        };
        assert_eq!(
            reused, original,
            "implicit CLOCK time must remain statement-local"
        );

        state
            .system_config_mut()
            .set("enable_load_generator_clock", VarInput::Flat("false"))
            .expect("set catalog parameter");
        assert!(
            resolve(&preparation, &state).is_err(),
            "cached metadata must not bypass current feature checks"
        );
        state
            .system_config_mut()
            .set("enable_load_generator_clock", VarInput::Flat("true"))
            .expect("set catalog parameter");

        state
            .system_config_mut()
            .set("force_source_table_syntax", VarInput::Flat("true"))
            .expect("set catalog parameter");
        let StoragePreparationStatus::Pending(changed) =
            resolve(&preparation, &state).expect("resolve source preparation")
        else {
            panic!("changed preparation inputs must not reuse old metadata");
        };
        assert_ne!(changed, request);
        let changed_input = changed.execute(&storage).await;
        let StoragePreparationStatus::Ready(current) =
            finish(&mut preparation, &state, changed_input).expect("accept current metadata")
        else {
            panic!("matching current metadata must be reused");
        };

        let StoragePreparationStatus::Ready(after_obsolete) =
            finish(&mut preparation, &state, late_input).expect("ignore obsolete metadata")
        else {
            panic!("obsolete completion must not evict valid current metadata");
        };
        assert_eq!(after_obsolete, current);
        let PurifiedStatement::PurifiedCreateSource {
            create_source_stmt: original,
            ..
        } = *original
        else {
            panic!("expected the original source definition");
        };
        let PurifiedStatement::PurifiedCreateSource {
            create_source_stmt: current,
            ..
        } = *current
        else {
            panic!("expected the current source definition");
        };
        // Fresh metadata has its own discovery timestamp, but CLOCK AS OF is statement-local.
        assert_eq!(current, original);
        catalog.expire().await;
    })
    .await;
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn source_preparation_checks_failure_inputs() {
    Catalog::with_debug(|catalog| async move {
        let mut state = catalog.state().clone();
        for name in [
            "enable_create_table_from_source",
            "force_source_table_syntax",
        ] {
            state
                .system_config_mut()
                .set(name, VarInput::Flat("false"))
                .expect("require explicit multi-output exports");
        }
        let storage = StorageConfiguration::new(
            state.config.connection_context.clone(),
            mz_storage_types::dyncfgs::all_dyncfgs(Default::default()),
        );
        let sql = "CREATE SOURCE auction_src FROM LOAD GENERATOR AUCTION";
        let mut preparation = StoragePreparation::new(1000);
        let StoragePreparationStatus::Pending(request) = preparation
            .resolve(
                &state.for_system_session(),
                storage_statement(&state, sql).expect("resolve auction"),
            )
            .expect("request auction metadata")
        else {
            panic!("auction metadata must be requested");
        };
        let response = request.execute(&storage).await;
        assert!(
            preparation
                .finish(
                    &state.for_system_session(),
                    storage_statement(&state, sql).expect("resolve auction"),
                    response,
                )
                .is_err(),
            "the current requirement for explicit exports must fail"
        );

        let obsolete_failure = request.execute(&storage).await;
        state
            .system_config_mut()
            .set("enable_create_table_from_source", VarInput::Flat("true"))
            .expect("allow exports to be created separately");
        let StoragePreparationStatus::Pending(current) = preparation
            .finish(
                &state.for_system_session(),
                storage_statement(&state, sql).expect("resolve auction"),
                obsolete_failure,
            )
            .expect("an obsolete failure must not abort current preparation")
        else {
            panic!("metadata must be requested with the current export policy");
        };
        assert_ne!(current, request);
        let response = current.execute(&storage).await;
        assert!(matches!(
            preparation
                .finish(
                    &state.for_system_session(),
                    storage_statement(&state, sql).expect("resolve auction"),
                    response,
                )
                .expect("accept current auction metadata"),
            StoragePreparationStatus::Ready(_)
        ));
        catalog.expire().await;
    })
    .await;
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn source_planning_retains_ids_when_exports_change() {
    use crate::catalog::command::source::{SourcePlanning, plan_create_source};
    use mz_sql::plan::{Params, PlanContext};
    use mz_sql::pure::PurifiedStatement;
    use std::collections::BTreeMap;

    Catalog::with_debug(|catalog| async move {
        let mut state = catalog.state().clone();
        state
            .system_config_mut()
            .set("force_source_table_syntax", VarInput::Flat("false"))
            .expect("allow generated exports");
        let storage = StorageConfiguration::new(
            state.config.connection_context.clone(),
            mz_storage_types::dyncfgs::all_dyncfgs(Default::default()),
        );
        let sql = "CREATE SOURCE materialize.public.auction_src FROM LOAD GENERATOR AUCTION FOR ALL TABLES";
        let mut preparation = StoragePreparation::new(1000);
        let mut status = preparation
            .resolve(
                &state.for_system_session(),
                storage_statement(&state, sql).expect("resolve auction"),
            )
            .expect("resolve preparation");
        let mut purified = loop {
            match status {
                StoragePreparationStatus::Ready(statement) => break *statement,
                StoragePreparationStatus::Pending(request) => {
                    let response = request.execute(&storage).await;
                    status = preparation
                        .finish(
                            &state.for_system_session(),
                            storage_statement(&state, sql).expect("resolve auction"),
                            response,
                        )
                        .expect("prepare auction exports");
                }
            }
        };
        let mut ids = BTreeMap::new();
        let pcx = PlanContext::zero();
        let params = Params::empty();
        let original = loop {
            match plan_create_source(
                &state.for_system_session(),
                &pcx,
                &params,
                purified.clone(),
                &ids,
            )
            .expect("plan auction")
            {
                SourcePlanning::Ready(plans) => break plans,
                SourcePlanning::NeedsIds(keys) => {
                    let count = u64::try_from(keys.len()).expect("ID count fits");
                    let ts = catalog.current_upper().await;
                    let allocated = catalog
                        .allocate_user_ids(count, ts)
                        .await
                        .expect("allocate IDs");
                    ids.extend(keys.into_iter().zip_eq(allocated));
                }
            }
        };
        let PurifiedStatement::PurifiedCreateSource { subsources, .. } = &mut purified else {
            panic!("expected source metadata");
        };
        let removed = subsources.pop_first();
        assert!(removed.is_some(), "auction has generated exports");
        let SourcePlanning::Ready(replanned) =
            plan_create_source(&state.for_system_session(), &pcx, &params, purified, &ids)
                .expect("replan remaining exports")
        else {
            panic!("remaining objects already have allocated IDs");
        };
        assert_eq!(replanned.len() + 1, original.len());
        for plan in replanned {
            let previous = original
                .iter()
                .find(|previous| previous.plan.name == plan.plan.name)
                .expect("remaining name was present");
            assert_eq!(
                (plan.item_id, plan.global_id),
                (previous.item_id, previous.global_id)
            );
        }
        catalog.expire().await;
    })
    .await;
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn source_command_replay_checks_outcomes_and_current_limits() {
    use std::collections::BTreeMap;

    use crate::AdapterError;
    use crate::catalog::command::CatalogCommand;
    use crate::catalog::command::storage_statement::{
        StorageCommand, StorageCompilation, StorageResolution, StorageStatement,
    };
    use crate::catalog::{CommandExecutionError, CommandWork};
    use crate::session::Session;

    fn storage(catalog: &Catalog) -> StorageConfiguration {
        StorageConfiguration::new(
            catalog.state().config.connection_context.clone(),
            mz_storage_types::dyncfgs::all_dyncfgs(Default::default()),
        )
    }

    async fn prepare(
        catalog: &Catalog,
        session: &Session,
        sql: &str,
    ) -> (StorageStatement, Box<StorageCompilation>) {
        let raw = mz_sql_parser::parser::parse_statements(sql)
            .expect("parse source")
            .remove(0)
            .ast;
        let mut statement = StorageStatement::new(
            Arc::new(raw),
            mz_sql::plan::Params::empty(),
            session.meta(),
            1000,
        );
        let mut response = None;
        loop {
            let resolution = match response.take() {
                Some(response) => statement.finish(catalog.state(), response),
                None => statement.resolve(catalog.state()),
            };
            match resolution.expect("prepare source") {
                StorageResolution::Ready(compiled) => return (statement, compiled),
                StorageResolution::Prepare(request) => {
                    response = Some(request.execute(&storage(catalog)).await);
                }
                StorageResolution::Allocate(keys) => {
                    let ts = catalog.current_upper().await;
                    let ids = catalog
                        .allocate_user_ids(u64::try_from(keys.len()).expect("ID count"), ts)
                        .await
                        .expect("allocate source IDs");
                    statement.record_ids(keys, ids);
                }
            }
        }
    }

    async fn stage(catalog: &Catalog, session: &Session, sql: &str) -> StorageCommand {
        let (statement, compiled) = prepare(catalog, session, sql).await;
        let (state, snapshot) = catalog.ddl_transaction_snapshot().await;
        let ts = catalog.current_upper().await;
        catalog
            .stage_storage_statement(statement, *compiled, (&state, &snapshot), None, ts)
            .await
            .expect("stage source")
            .command
    }

    async fn apply(
        catalog: &mut Catalog,
        command: StorageCommand,
    ) -> Result<StorageCommand, AdapterError> {
        let mut commands = [CatalogCommand::Storage(Arc::new(command))];
        let mut responses = BTreeMap::new();
        loop {
            let ts = catalog.current_upper().await;
            match catalog
                .transact_commands(
                    None,
                    Default::default(),
                    ts,
                    None,
                    &mut commands,
                    &mut responses,
                )
                .await
            {
                Ok(_) => {
                    let [CatalogCommand::Storage(command)] = commands else {
                        unreachable!()
                    };
                    return Ok(Arc::unwrap_or_clone(command));
                }
                Err(CommandExecutionError::CompleteWithoutCommit { .. }) => {
                    unreachable!("source command")
                }
                Err(CommandExecutionError::Error(error)) => return Err(error),
                Err(CommandExecutionError::Pending { index, work }) => match work {
                    CommandWork::AllocateClusterReplicas { .. }
                    | CommandWork::Connection(_)
                    | CommandWork::SecretWrite(_)
                    | CommandWork::RotationRead(_)
                    | CommandWork::View(_)
                    | CommandWork::MaterializedView(_)
                    | CommandWork::FinalizeMaterializedView(_)
                    | CommandWork::Compute(_)
                    | CommandWork::SinkFrontier(_)
                    | CommandWork::ReplacementFrontier(_)
                    | CommandWork::Webhook(_) => {
                        unreachable!("source command")
                    }
                    CommandWork::Prepare(request) => {
                        responses.insert(
                            index,
                            crate::catalog::CommandResponse::Storage(
                                request.execute(&storage(catalog)).await,
                            ),
                        );
                    }
                    CommandWork::Allocate(keys) => {
                        let ids = catalog
                            .allocate_user_ids(u64::try_from(keys.len()).expect("ID count"), ts)
                            .await
                            .expect("allocate source IDs");
                        let CatalogCommand::Storage(command) = &mut commands[index] else {
                            unreachable!()
                        };
                        Arc::make_mut(command).record_ids(keys, ids);
                    }
                },
            }
        }
    }

    Catalog::with_debug(|mut catalog| async move {
        catalog.state.system_config_mut()
            .set("force_source_table_syntax", VarInput::Flat("false"))
            .expect("allow source syntax");
        let ts = catalog.current_upper().await;
        let cluster_id = catalog.allocate_user_cluster_id(ts).await.expect("allocate source cluster");
        let ts = catalog.current_upper().await;
        catalog.transact(None, ts, None, vec![crate::catalog::Op::CreateCluster {
            id: cluster_id,
            name: "source_cluster".into(),
            introspection_sources: Vec::new(),
            owner_id: mz_sql::session::user::MZ_SYSTEM_ROLE_ID,
            config: mz_catalog::memory::objects::ClusterConfig {
                variant: mz_catalog::memory::objects::ClusterVariant::Unmanaged,
                workload_class: None,
                query_policy: None,
            },
        }]).await.expect("create source cluster");
        let mut session = Session::dummy();
        session.initialize_role_metadata(mz_sql::session::user::MZ_SYSTEM_ROLE_ID);
        session
            .start_transaction(mz_ore::now::to_datetime(1000), None, None)
            .expect("start invoking transaction");
        let sql = "CREATE SOURCE IF NOT EXISTS materialize.public.ddl_outcome IN CLUSTER source_cluster FROM LOAD GENERATOR AUCTION FOR ALL TABLES";
        let staged = stage(&catalog, &session, sql).await;
        let (statement, compiled) = prepare(&catalog, &session, sql).await;
        let standalone = StorageCommand::unobserved(statement, *compiled);
        let (statement, compiled) = prepare(&catalog, &session, &sql.replace(" IF NOT EXISTS", "")).await;
        let competing = StorageCommand::unobserved(statement, *compiled);
        let competing_ids: Vec<_> = competing.item_ids().collect();
        apply(&mut catalog, competing).await.expect("commit competing source");
        assert!(competing_ids.iter().any(|id| catalog.get_entry(id).is_progress_source()),
            "the compound fixture must create a progress source");
        let (_, before) = catalog.ddl_transaction_snapshot().await;

        let error = apply(&mut catalog, staged).await.expect_err("observed creation cannot become a skip");
        assert!(matches!(error, AdapterError::DDLTransactionOutcomeChanged));
        assert_eq!(catalog.ddl_transaction_snapshot().await.1, before);

        let applied = apply(&mut catalog, standalone).await.expect("unreported outcome may become a skip");
        assert_eq!(applied.skipped_name(), Some("ddl_outcome"));
        assert_eq!(catalog.ddl_transaction_snapshot().await.1, before);
        assert!(applied.item_ids().all(|id| catalog.try_get_entry(&id).is_none()),
            "a skipped compound source must not leak its progress source");

        catalog.state.system_config_mut()
            .set("max_timestamp_interval", VarInput::Flat("10s"))
            .expect("allow initial timestamp interval");
        let interval_change = stage(
            &catalog,
            &session,
            "ALTER SOURCE materialize.public.ddl_outcome SET (TIMESTAMP INTERVAL '2s')",
        ).await;
        catalog.state.system_config_mut()
            .set("max_timestamp_interval", VarInput::Flat("1s"))
            .expect("lower timestamp interval limit");
        let error = apply(&mut catalog, interval_change).await
            .expect_err("replay must check current timestamp interval limits");
        assert!(matches!(error,
            AdapterError::PlanError(PlanError::InvalidTimestampInterval { .. })));
        assert_eq!(catalog.ddl_transaction_snapshot().await.1, before);
        catalog.expire().await;
    }).await;
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn sink_preparation_tracks_connection_changes() {
    use crate::catalog::Op;
    use mz_catalog::memory::objects::{CatalogItem, Connection, Table};
    use mz_ore::collections::CollectionExt;
    use mz_repr::CatalogItemId;
    use mz_sql::plan::{Params, Plan};
    use mz_sql::session::metadata::SessionMetadata;

    async fn install(
        catalog: &mut Catalog,
        sql: &str,
        replace: Option<CatalogItemId>,
    ) -> CatalogItemId {
        let ts = catalog.current_upper().await;
        let (id, global_id) = match replace {
            Some(id) => (id, catalog.get_entry(&id).latest_global_id()),
            None => catalog
                .allocate_user_ids(1, ts)
                .await
                .expect("allocate fixture ID")
                .into_element(),
        };
        let mut conn_catalog = catalog.state().for_system_session();
        if let Some(id) = replace {
            conn_catalog.mark_id_unresolvable_for_replanning(id);
        }
        let raw = mz_sql_parser::parser::parse_statements(sql)
            .expect("parse fixture statement")
            .remove(0)
            .ast;
        let (statement, resolved_ids) =
            mz_sql::names::resolve(&conn_catalog, raw).expect("resolve fixture statement");
        let (plan, _) = mz_sql::plan::plan(
            None,
            &conn_catalog,
            statement,
            &Params::empty(),
            &resolved_ids,
        )
        .expect("plan fixture statement");
        let (name, item) = match plan {
            Plan::CreateConnection(plan) => (
                plan.name,
                CatalogItem::Connection(Connection {
                    create_sql: plan.connection.create_sql,
                    global_id,
                    details: plan.connection.details,
                    resolved_ids,
                }),
            ),
            Plan::CreateTable(plan) => (
                plan.name,
                CatalogItem::Table(Table::from_plan(
                    plan.table,
                    global_id,
                    crate::session::Session::dummy().conn_id().clone(),
                    resolved_ids,
                )),
            ),
            _ => panic!("unexpected fixture statement"),
        };
        let op = if replace.is_some() {
            Op::UpdateItem {
                id,
                name,
                to_item: item,
            }
        } else {
            Op::CreateItem {
                id,
                name,
                item,
                owner_id: mz_sql::session::user::MZ_SYSTEM_ROLE_ID,
            }
        };
        let ts = catalog.current_upper().await;
        catalog
            .transact(None, ts, None, vec![op])
            .await
            .expect("install fixture item");
        id
    }

    fn request(
        catalog: &Catalog,
        preparation: &StoragePreparation,
    ) -> mz_sql::pure::StoragePreparationRequest {
        let statement = storage_statement(catalog.state(),
            "CREATE SINK materialize.public.output FROM materialize.public.input INTO KAFKA CONNECTION materialize.public.broker (TOPIC 'output') FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION materialize.public.registry ENVELOPE DEBEZIUM"
        ).expect("resolve sink statement");
        let StoragePreparationStatus::Pending(request) = preparation
            .resolve(&catalog.state().for_system_session(), statement)
            .expect("resolve sink preparation")
        else {
            panic!("sink connectivity must be prepared externally");
        };
        request
    }

    Catalog::with_debug(|mut catalog| async move {
        install(&mut catalog, "CREATE TABLE materialize.public.input (a int)", None).await;
        let broker = install(&mut catalog,
            "CREATE CONNECTION materialize.public.broker TO KAFKA (BROKER 'localhost:9092') WITH (VALIDATE = false)", None).await;
        let registry = install(&mut catalog,
            "CREATE CONNECTION materialize.public.registry TO CONFLUENT SCHEMA REGISTRY (URL 'http://localhost:8081') WITH (VALIDATE = false)", None).await;
        let preparation = StoragePreparation::new(1000);
        let original = request(&catalog, &preparation);
        install(&mut catalog, "CREATE TABLE materialize.public.unrelated (a int)", None).await;
        assert_eq!(request(&catalog, &preparation), original);
        install(&mut catalog,
            "CREATE CONNECTION materialize.public.broker TO KAFKA (BROKER 'localhost:9093') WITH (VALIDATE = false)", Some(broker)).await;
        let changed_broker = request(&catalog, &preparation);
        assert_ne!(changed_broker, original);
        install(&mut catalog,
            "CREATE CONNECTION materialize.public.registry TO CONFLUENT SCHEMA REGISTRY (URL 'http://localhost:8082') WITH (VALIDATE = false)", Some(registry)).await;
        assert_ne!(request(&catalog, &preparation), changed_broker);
        catalog.expire().await;
    }).await;
}
