// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;

use mz_catalog::memory::objects::{Connection, Table};
use mz_sql::session::metadata::SessionMetadata;
use mz_sql::session::user::MZ_SYSTEM_ROLE_ID;

use super::*;
use crate::catalog::command::{CatalogCommand, cluster::ClusterStatement};
use crate::catalog::{
    Catalog, CommandExecutionError, CommandResponse, CommandWork, DropObjectInfo,
};
use crate::session::Session;

fn statement(sql: &str) -> Arc<Statement<Raw>> {
    Arc::new(
        mz_sql::parse::parse(sql)
            .expect("parse fixture statement")
            .into_element()
            .ast,
    )
}

async fn install(catalog: &mut Catalog, sql: &str) -> CatalogItemId {
    let ts = catalog.current_upper().await;
    let (id, global_id) = catalog
        .allocate_user_ids(1, ts)
        .await
        .expect("allocate fixture item IDs")
        .into_element();
    let connection = catalog.for_system_session();
    let (ast, resolved_ids) = mz_sql::names::resolve(&connection, (*statement(sql)).clone())
        .expect("resolve fixture statement");
    let (plan, _) = mz_sql::plan::plan(None, &connection, ast, &Params::empty(), &resolved_ids)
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
                Session::dummy().conn_id().clone(),
                resolved_ids,
            )),
        ),
        Plan::CreateSink(plan) => (
            plan.name,
            CatalogItem::Sink(Sink {
                create_sql: plan.sink.create_sql,
                global_id,
                from: plan.sink.from,
                connection: plan.sink.connection,
                envelope: plan.sink.envelope,
                version: plan.sink.version,
                with_snapshot: plan.with_snapshot,
                resolved_ids,
                cluster_id: plan.in_cluster,
                commit_interval: plan.sink.commit_interval,
            }),
        ),
        _ => panic!("unexpected fixture plan"),
    };
    let ts = catalog.current_upper().await;
    catalog
        .transact(
            None,
            ts,
            None,
            vec![Op::CreateItem {
                id,
                name,
                item,
                owner_id: MZ_SYSTEM_ROLE_ID,
            }],
        )
        .await
        .expect("commit fixture change");
    id
}

const CREATE_SINK: &str = "CREATE SINK materialize.public.output IN CLUSTER sink_test FROM materialize.public.first_input INTO KAFKA CONNECTION materialize.public.broker (TOPIC 'output') FORMAT JSON ENVELOPE DEBEZIUM";
const ALTER_SINK: &str =
    "ALTER SINK materialize.public.output SET FROM materialize.public.second_input";

async fn setup(catalog: &mut Catalog, session: &Session) -> (CatalogItemId, CatalogItemId) {
    let mut cluster = ClusterStatement::new(
        statement("CREATE CLUSTER sink_test REPLICAS ()"),
        Params::empty(),
        session.meta(),
    );
    let ts = catalog.current_upper().await;
    cluster.allocate_cluster(
        catalog
            .allocate_user_cluster_id(ts)
            .await
            .expect("allocate fixture cluster ID"),
    );
    let ts = catalog.current_upper().await;
    catalog
        .transact_commands(
            None,
            Default::default(),
            ts,
            None,
            &mut [CatalogCommand::CreateCluster(Arc::new(cluster))],
            &mut BTreeMap::new(),
        )
        .await
        .expect("commit fixture change");
    install(
        catalog,
        "CREATE TABLE materialize.public.first_input (a int)",
    )
    .await;
    let input = install(
        catalog,
        "CREATE TABLE materialize.public.second_input (a int)",
    )
    .await;
    install(catalog, "CREATE CONNECTION materialize.public.broker TO KAFKA (BROKER 'localhost:9092') WITH (VALIDATE = false)").await;
    (install(catalog, CREATE_SINK).await, input)
}

fn command(catalog: &Catalog, session: &Session, sql: &str) -> CatalogCommand {
    let mut command = AlterSinkStatement::new(statement(sql), Params::empty(), session.meta());
    command.plan(catalog.state()).expect("plan sink alteration");
    CatalogCommand::AlterSink(Arc::new(command))
}

async fn prepare(catalog: &mut Catalog, commands: &mut [CatalogCommand]) -> SinkFrontierRequest {
    let ts = catalog.current_upper().await;
    let result = catalog
        .transact_commands(
            None,
            Default::default(),
            ts,
            None,
            commands,
            &mut BTreeMap::new(),
        )
        .await;
    let Err(CommandExecutionError::Pending {
        index: 0,
        work: CommandWork::SinkFrontier(request),
    }) = result
    else {
        panic!("sink alteration must request frontier preparation");
    };
    request
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn replay_rejects_stale_version_and_rebound_target_but_accepts_missing_if_exists() {
    Catalog::with_debug(|mut catalog| async move {
        let mut session = Session::dummy();
        session.initialize_role_metadata(MZ_SYSTEM_ROLE_ID);
        session.start_transaction(mz_ore::now::to_datetime(1000), None, None).expect("start invoking transaction");
        let (id, input) = setup(&mut catalog, &session).await;
        let original = catalog.get_entry(&id).sink().expect("fixture is a sink").clone();
        let mut commands = [command(&catalog, &session, ALTER_SINK)];
        let request = prepare(&mut catalog, &mut commands).await;
        assert_eq!(catalog.get_entry(&id).sink().expect("fixture is a sink").version, original.version);
        let mut stale = commands.clone();
        let mut missing = [command(&catalog, &session,
            "ALTER SINK IF EXISTS materialize.public.output SET FROM materialize.public.second_input")];
        let ts = catalog.current_upper().await;
        catalog.transact_commands(
            None, Default::default(), ts, None, &mut commands,
            &mut BTreeMap::from([(0, CommandResponse::SinkFrontier(request.clone()))]))
            .await.expect("commit fixture change");
        let sink = catalog.get_entry(&id).sink().expect("fixture is a sink");
        assert_eq!(sink.version, original.version + 1);
        assert_eq!(sink.from, catalog.get_entry(&input).latest_global_id());
        let ts = catalog.current_upper().await;
        let result = catalog.transact_commands(
            None, Default::default(), ts, None, &mut stale,
            &mut BTreeMap::from([(0, CommandResponse::SinkFrontier(request))])).await;
        assert!(matches!(result, Err(CommandExecutionError::Error(AdapterError::ChangedPlan(_)))));
        assert_eq!(catalog.get_entry(&id).sink().expect("fixture is a sink").version, original.version + 1);

        let ts = catalog.current_upper().await;
        catalog.transact(None, ts, None, vec![Op::DropObjects {
            objects: vec![DropObjectInfo::Item(id)], cascade: false,
        }]).await.expect("commit fixture change");
        let ts = catalog.current_upper().await;
        let result = catalog.transact_commands(
            None, Default::default(), ts, None, &mut missing, &mut BTreeMap::new())
            .await.expect("commit fixture change");
        assert!(result.catalog_updates.is_empty());
        let replacement = install(&mut catalog, CREATE_SINK).await;
        let ts = catalog.current_upper().await;
        let result = catalog.transact_commands(
            None, Default::default(), ts, None, &mut stale, &mut BTreeMap::new()).await;
        assert!(matches!(result, Err(CommandExecutionError::Error(AdapterError::ChangedPlan(_)))));
        assert_eq!(catalog.get_entry(&replacement).sink().expect("fixture is a sink").version, original.version);
        catalog.expire().await;
    }).await;
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn replay_rejects_rebound_input() {
    Catalog::with_debug(|mut catalog| async move {
        let mut session = Session::dummy();
        session.initialize_role_metadata(MZ_SYSTEM_ROLE_ID);
        session
            .start_transaction(mz_ore::now::to_datetime(1000), None, None)
            .expect("start invoking transaction");
        let (id, input) = setup(&mut catalog, &session).await;
        let original = catalog
            .get_entry(&id)
            .sink()
            .expect("fixture is a sink")
            .clone();
        let mut commands = [command(&catalog, &session, ALTER_SINK)];
        let request = prepare(&mut catalog, &mut commands).await;
        let current_full_name = catalog.resolve_full_name(catalog.get_entry(&input).name(), None);
        let ts = catalog.current_upper().await;
        catalog
            .transact(
                None,
                ts,
                None,
                vec![Op::RenameItem {
                    id: input,
                    current_full_name,
                    to_name: "previous_input".into(),
                }],
            )
            .await
            .expect("commit fixture change");
        install(
            &mut catalog,
            "CREATE TABLE materialize.public.second_input (a int)",
        )
        .await;
        let ts = catalog.current_upper().await;
        let result = catalog
            .transact_commands(
                None,
                Default::default(),
                ts,
                None,
                &mut commands,
                &mut BTreeMap::from([(0, CommandResponse::SinkFrontier(request))]),
            )
            .await;
        assert!(matches!(
            result,
            Err(CommandExecutionError::Error(AdapterError::ChangedPlan(_)))
        ));
        let sink = catalog.get_entry(&id).sink().expect("fixture is a sink");
        assert_eq!(sink.version, original.version);
        assert_eq!(sink.from, original.from);
        catalog.expire().await;
    })
    .await;
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn satisfied_set_accepts_new_version_but_not_a_rebound_sink() {
    Catalog::with_debug(|mut catalog| async move {
        let mut session = Session::dummy();
        session.initialize_role_metadata(MZ_SYSTEM_ROLE_ID);
        session
            .start_transaction(mz_ore::now::to_datetime(1000), None, None)
            .expect("start invoking transaction");
        setup(&mut catalog, &session).await;
        install(&mut catalog,
            "CREATE CONNECTION materialize.public.ice_catalog TO ICEBERG CATALOG (CATALOG TYPE 'REST', URL 'http://localhost:8181/api/catalog', CREDENTIAL 'test:unused', WAREHOUSE 'test') WITH (VALIDATE = false)"
        ).await;
        let create = "CREATE SINK materialize.public.ice_output IN CLUSTER sink_test FROM materialize.public.first_input INTO ICEBERG CATALOG CONNECTION materialize.public.ice_catalog (NAMESPACE 'test', TABLE 'output') MODE APPEND WITH (COMMIT INTERVAL '1s')";
        let id = install(&mut catalog, create).await;
        let mut commands = [command(&catalog, &session,
            "ALTER SINK materialize.public.ice_output SET (COMMIT INTERVAL = '2s')")];
        let request = prepare(&mut catalog, &mut commands).await;
        let mut replay = commands.clone();
        let ts = catalog.current_upper().await;
        catalog.transact_commands(
            None, Default::default(), ts, None, &mut commands,
            &mut BTreeMap::from([(0, CommandResponse::SinkFrontier(request))]),
        ).await.expect("commit fixture change");
        let version = catalog.get_entry(&id).sink().expect("fixture is a sink").version;
        let ts = catalog.current_upper().await;
        let result = catalog.transact_commands(
            None, Default::default(), ts, None, &mut replay, &mut BTreeMap::new(),
        ).await.expect("commit fixture change");
        assert!(result.catalog_updates.is_empty());
        assert_eq!(catalog.get_entry(&id).sink().expect("fixture is a sink").version, version);
        let mut initially_satisfied = [command(&catalog, &session,
            "ALTER SINK materialize.public.ice_output SET (COMMIT INTERVAL = '2s')")];

        for (interval, satisfied) in [("3s", false), ("2s", true)] {
            let mut competing = [command(&catalog, &session, &format!(
                "ALTER SINK materialize.public.ice_output SET (COMMIT INTERVAL = '{interval}')"))];
            let request = prepare(&mut catalog, &mut competing).await;
            let ts = catalog.current_upper().await;
            catalog.transact_commands(
                None, Default::default(), ts, None, &mut competing,
                &mut BTreeMap::from([(0, CommandResponse::SinkFrontier(request))]),
            ).await.expect("commit competing option change");
            let current_version = catalog.get_entry(&id).sink().expect("fixture is a sink").version;
            let ts = catalog.current_upper().await;
            let result = catalog.transact_commands(
                None, Default::default(), ts, None, &mut initially_satisfied, &mut BTreeMap::new(),
            ).await;
            if satisfied {
                assert!(result.expect("already-satisfied SET accepts newer version").catalog_updates.is_empty());
            } else {
                assert!(
                    matches!(
                        result,
                        Err(CommandExecutionError::Error(AdapterError::ChangedPlan(_)))
                    ),
                    "an admitted no-op must not overwrite a concurrent option change"
                );
            }
            assert_eq!(catalog.get_entry(&id).sink().expect("fixture is a sink").version, current_version);
        }

        let current_full_name = catalog.resolve_full_name(catalog.get_entry(&id).name(), None);
        let ts = catalog.current_upper().await;
        catalog.transact(None, ts, None, vec![Op::RenameItem {
            id, current_full_name, to_name: "prior_ice_output".into(),
        }]).await.expect("commit fixture change");
        let replacement = install(&mut catalog, &create.replace("'1s'", "'2s'")).await;
        let replacement_version = catalog.get_entry(&replacement).sink().expect("fixture is a sink").version;
        let ts = catalog.current_upper().await;
        let result = catalog.transact_commands(
            None, Default::default(), ts, None, &mut replay, &mut BTreeMap::new(),
        ).await;
        assert!(matches!(result, Err(CommandExecutionError::Error(AdapterError::ChangedPlan(_)))));
        let ts = catalog.current_upper().await;
        let result = catalog.transact_commands(
            None, Default::default(), ts, None, &mut initially_satisfied, &mut BTreeMap::new(),
        ).await;
        assert!(matches!(result, Err(CommandExecutionError::Error(AdapterError::ChangedPlan(_)))),
            "an admission-time no-op must retain the existing sink identity");
        assert_eq!(catalog.get_entry(&replacement).sink().expect("fixture is a sink").version, replacement_version);
        catalog.expire().await;
    }).await;
}
