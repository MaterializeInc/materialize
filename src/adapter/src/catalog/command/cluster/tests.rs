// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;

use mz_sql::session::user::MZ_SYSTEM_ROLE_ID;
use mz_sql::session::vars::VarInput;

use super::*;
use crate::catalog::Catalog;
use crate::catalog::command::CatalogCommand;
use crate::session::Session;

async fn statement(catalog: &Catalog, session: &Session, sql: &str) -> ClusterStatement {
    let ast = mz_sql_parser::parser::parse_statements(sql)
        .expect("parse cluster statement")
        .remove(0)
        .ast;
    let creates_cluster = matches!(&ast, Statement::CreateCluster(_));
    let mut command = ClusterStatement::new(Arc::new(ast), Params::empty(), session.meta());
    if creates_cluster {
        let ts = catalog.current_upper().await;
        command.allocate_cluster(
            catalog
                .allocate_user_cluster_id(ts)
                .await
                .expect("cluster ID"),
        );
    }
    command
}

async fn allocate_requested(
    catalog: &Catalog,
    command: &mut ClusterStatement,
    expected_count: usize,
) {
    let Err(CommandExecutionError::Pending {
        index: 0,
        work: CommandWork::AllocateClusterReplicas { cluster_id, count },
    }) = command.compile(catalog.state(), 0)
    else {
        panic!("cluster compilation must request replica slots");
    };
    assert_eq!(count, expected_count);
    let ts = catalog.current_upper().await;
    let ids = catalog
        .allocate_replica_ids(cluster_id, count.try_into().expect("ID count"), ts)
        .await
        .expect("replica IDs");
    command.record_replica_ids(cluster_id, ids);
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn cluster_controller_check_rejects_replica_set_aba() {
    use crate::catalog::cluster_state::project_expected;
    use crate::catalog::command::RenameCommand;
    use crate::catalog::{DropObjectInfo, ReplicaCreateDropReason};

    async fn alter(catalog: &mut Catalog, session: &Session, sql: &str) {
        let ast = mz_sql_parser::parser::parse_statements(sql)
            .expect("parse ALTER CLUSTER")
            .remove(0)
            .ast;
        let command =
            alter::AlterClusterStatement::new(Arc::new(ast), Params::empty(), session.meta());
        let ts = catalog.current_upper().await;
        catalog
            .transact_commands(
                None,
                Default::default(),
                ts,
                None,
                &mut [CatalogCommand::AlterCluster(Arc::new(command))],
                &mut BTreeMap::new(),
            )
            .await
            .expect(sql);
    }

    Catalog::with_debug(|mut catalog| async move {
        let mut session = Session::dummy();
        session.initialize_role_metadata(MZ_SYSTEM_ROLE_ID);
        session
            .start_transaction(mz_ore::now::to_datetime(1000), None, None)
            .expect("start test transaction");
        let size = catalog
            .cluster_replica_sizes()
            .0
            .iter()
            .find(|(_, size)| !size.disabled)
            .expect("available replica size")
            .0
            .clone();
        let mut create = statement(
            &catalog,
            &session,
            &format!("CREATE CLUSTER replica_aba SIZE '{size}', REPLICATION FACTOR 2"),
        )
        .await;
        allocate_requested(&catalog, &mut create, 2).await;
        let cluster_id = create.cluster_id.expect("allocated cluster ID");
        let ts = catalog.current_upper().await;
        catalog
            .transact_commands(
                None,
                Default::default(),
                ts,
                None,
                &mut [CatalogCommand::CreateCluster(Arc::new(create))],
                &mut BTreeMap::new(),
            )
            .await
            .expect("create managed cluster");
        alter(
            &mut catalog,
            &session,
            "ALTER CLUSTER replica_aba SET (REPLICATION FACTOR 1)",
        )
        .await;
        let expected =
            project_expected(catalog.get_cluster(cluster_id)).expect("observe managed cluster");
        let replicas: Vec<_> = catalog
            .get_cluster(cluster_id)
            .replicas()
            .map(|replica| (replica.replica_id, replica.name.clone()))
            .collect();
        assert_eq!(replicas.len(), 2);
        let removed = replicas[0].0;
        let survivor = replicas[1].0;
        alter(
            &mut catalog,
            &session,
            "ALTER CLUSTER replica_aba SET (MANAGED false)",
        )
        .await;
        let drop_replica = |replica_id| Op::DropObjects {
            objects: vec![DropObjectInfo::ClusterReplica((
                cluster_id,
                replica_id,
                ReplicaCreateDropReason::Manual,
            ))],
            cascade: false,
        };
        let ts = catalog.current_upper().await;
        catalog
            .transact(None, ts, None, vec![drop_replica(removed)])
            .await
            .expect("drop excess replica");
        let sql = format!(
            "ALTER CLUSTER REPLICA replica_aba.{} RENAME TO {}",
            replicas[1].1, replicas[0].1
        );
        let ast = mz_sql_parser::parser::parse_statements(&sql)
            .expect("parse replica rename")
            .remove(0)
            .ast;
        let (rename, _) = RenameCommand::prepare(
            catalog.state(),
            Arc::new(ast),
            Params::empty(),
            session.meta(),
        )
        .expect("prepare replica rename");
        let ts = catalog.current_upper().await;
        catalog
            .transact_commands(
                None,
                Default::default(),
                ts,
                None,
                &mut [CatalogCommand::Rename(Arc::new(rename))],
                &mut BTreeMap::new(),
            )
            .await
            .expect("rename survivor");
        alter(
            &mut catalog,
            &session,
            "ALTER CLUSTER replica_aba SET (MANAGED true)",
        )
        .await;
        let current = project_expected(catalog.get_cluster(cluster_id))
            .expect("observe restored managed configuration");
        let mut config_only = current.clone();
        config_only.replicas = expected.replicas.clone();
        assert_eq!(
            config_only, expected,
            "the managed configuration returned to its observed value"
        );
        assert_ne!(current.replicas, expected.replicas);

        let ts = catalog.current_upper().await;
        let error = catalog
            .transact(
                None,
                ts,
                None,
                vec![
                    Op::CheckClusterState {
                        cluster_id,
                        expected,
                    },
                    drop_replica(survivor),
                ],
            )
            .await
            .err()
            .expect("stale drop must not retire the sole surviving replica");
        assert!(matches!(error, AdapterError::ClusterStateChanged { .. }));
        assert_eq!(
            project_expected(catalog.get_cluster(cluster_id))
                .expect("observe surviving replica after rejected stale drop"),
            current
        );
        let ts = catalog.current_upper().await;
        catalog
            .transact(
                None,
                ts,
                None,
                vec![Op::CheckClusterState {
                    cluster_id,
                    expected: current,
                }],
            )
            .await
            .expect("a current witness is accepted");
        catalog.expire().await;
    })
    .await;
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn cluster_replay_resizes_replica_slots_and_skips_collisions() {
    Catalog::with_debug(|mut catalog| async move {
        let mut session = Session::dummy();
        session.initialize_role_metadata(MZ_SYSTEM_ROLE_ID);
        session
            .start_transaction(mz_ore::now::to_datetime(1000), None, None)
            .expect("transaction");
        let size = catalog
            .cluster_replica_sizes()
            .0
            .iter()
            .find(|(_, size)| !size.disabled)
            .expect("enabled fixture size")
            .0
            .clone();
        let sql = format!("CREATE CLUSTER IF NOT EXISTS replay_cluster SIZE '{size}'");
        catalog
            .state
            .system_config_mut()
            .set("default_cluster_replication_factor", VarInput::Flat("1"))
            .expect("RF one");
        let mut command = statement(&catalog, &session, &sql).await;
        allocate_requested(&catalog, &mut command, 1).await;
        let first_id = command.user_replica_ids[0];
        catalog
            .state
            .system_config_mut()
            .set("default_cluster_replication_factor", VarInput::Flat("2"))
            .expect("RF two");
        allocate_requested(&catalog, &mut command, 1).await;
        let ids = command.user_replica_ids.clone();
        assert_eq!(ids[0], first_id);
        assert_eq!(ids.len(), 2);
        catalog
            .state
            .system_config_mut()
            .set("default_cluster_replication_factor", VarInput::Flat("1"))
            .expect("RF one");
        let ops = command
            .compile(catalog.state(), 0)
            .expect("compile smaller RF")
            .take_ops();
        let replicas: Vec<_> = ops
            .iter()
            .filter_map(|op| match op {
                Op::CreateClusterReplica { replica_id, .. } => Some(*replica_id),
                _ => None,
            })
            .collect();
        assert_eq!(replicas, vec![first_id]);
        catalog
            .state
            .system_config_mut()
            .set("default_cluster_replication_factor", VarInput::Flat("2"))
            .expect("restore RF two");
        let cluster_id = command.cluster_id.expect("allocated cluster");
        let ts = catalog.current_upper().await;
        catalog
            .transact_commands(
                None,
                Default::default(),
                ts,
                None,
                &mut [CatalogCommand::CreateCluster(Arc::new(command))],
                &mut BTreeMap::new(),
            )
            .await
            .expect("commit using the latest RF");
        let actual: Vec<_> = catalog
            .get_cluster(cluster_id)
            .replicas()
            .map(|replica| replica.replica_id)
            .collect();
        assert_eq!(actual, ids);

        let mut duplicate = statement(&catalog, &session, &sql).await;
        allocate_requested(&catalog, &mut duplicate, 2).await;
        let unused = duplicate.cluster_id.expect("duplicate allocation");
        let mut commands = [CatalogCommand::CreateCluster(Arc::new(duplicate))];
        let ts = catalog.current_upper().await;
        let result = catalog
            .transact_commands(
                None,
                Default::default(),
                ts,
                None,
                &mut commands,
                &mut BTreeMap::new(),
            )
            .await
            .expect("skip duplicate cluster");
        assert!(result.catalog_updates.is_empty());
        assert!(catalog.state().try_get_cluster(unused).is_none());
        let CatalogCommand::CreateCluster(command) = &commands[0] else {
            unreachable!()
        };
        assert!(matches!(
            command.skipped_notice(),
            Some(AdapterNotice::ObjectAlreadyExists { ty: "cluster", .. })
        ));
        catalog.expire().await;
    })
    .await;
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn replica_replay_rebinds_target_owner_and_authority() {
    use crate::catalog::command::metadata::MetadataStatement;
    use mz_sql::names::ObjectId;

    Catalog::with_debug(|mut catalog| async move {
        let mut session = Session::dummy();
        session.initialize_role_metadata(MZ_SYSTEM_ROLE_ID);
        session
            .start_transaction(mz_ore::now::to_datetime(1000), None, None)
            .expect("transaction");
        let original = statement(
            &catalog,
            &session,
            "CREATE CLUSTER replica_target REPLICAS ()",
        )
        .await;
        let replacement = statement(
            &catalog,
            &session,
            "CREATE CLUSTER replica_replacement REPLICAS ()",
        )
        .await;
        let original_id = original.cluster_id.expect("original ID");
        let replacement_id = replacement.cluster_id.expect("replacement ID");
        let role = mz_sql_parser::parser::parse_statements("CREATE ROLE replica_owner")
            .expect("role statement")
            .remove(0)
            .ast;
        let mut setup = [
            CatalogCommand::Metadata(Arc::new(MetadataStatement::new(
                Arc::new(role),
                Params::empty(),
                session.meta(),
            ))),
            CatalogCommand::CreateCluster(Arc::new(original)),
            CatalogCommand::CreateCluster(Arc::new(replacement)),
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
            .expect("create unmanaged clusters and owner");
        let new_owner = catalog
            .try_get_role_by_name("replica_owner")
            .expect("new owner")
            .id;
        let size = catalog
            .cluster_replica_sizes()
            .0
            .iter()
            .find(|(_, size)| !size.disabled)
            .expect("enabled fixture size")
            .0
            .clone();
        let sql = format!("CREATE CLUSTER REPLICA replica_target.r1 (SIZE '{size}')");
        let mut replica = statement(&catalog, &session, &sql).await;
        allocate_requested(&catalog, &mut replica, 1).await;
        let replica_id = replica.user_replica_ids[0];
        let initial = replica
            .compile(catalog.state(), 0)
            .expect("original target")
            .take_ops();
        assert!(
            matches!(initial.as_slice(), [Op::CreateClusterReplica { cluster_id, owner_id, .. }]
            if *cluster_id == original_id && *owner_id == MZ_SYSTEM_ROLE_ID)
        );

        let ts = catalog.current_upper().await;
        catalog
            .transact(
                None,
                ts,
                None,
                vec![
                    Op::RenameCluster {
                        id: original_id,
                        name: "replica_target".into(),
                        to_name: "replica_old".into(),
                        check_reserved_names: true,
                    },
                    Op::RenameCluster {
                        id: replacement_id,
                        name: "replica_replacement".into(),
                        to_name: "replica_target".into(),
                        check_reserved_names: true,
                    },
                    Op::UpdateOwner {
                        id: ObjectId::Cluster(replacement_id),
                        new_owner,
                    },
                ],
            )
            .await
            .expect("rebind target name and change owner");
        let ts = catalog.current_upper().await;
        catalog
            .transact_commands(
                None,
                Default::default(),
                ts,
                None,
                &mut [CatalogCommand::CreateCluster(Arc::new(replica))],
                &mut BTreeMap::new(),
            )
            .await
            .expect("replay against the replacement without explicit recompilation");
        assert_eq!(catalog.get_cluster(original_id).replicas().count(), 0);
        let replicas: Vec<_> = catalog.get_cluster(replacement_id).replicas().collect();
        assert_eq!(replicas.len(), 1);
        assert_eq!(replicas[0].replica_id, replica_id);
        assert_eq!(replicas[0].owner_id, new_owner);
        assert_eq!(replicas[0].name, "r1");
        catalog
            .state
            .system_config_mut()
            .set("enable_rbac_checks", VarInput::Flat("true"))
            .expect("enable authorization");
        let metrics =
            crate::metrics::Metrics::register_into(&mz_ore::metrics::MetricsRegistry::new());
        let mut owner_session = Session::new(
            &mz_build_info::DUMMY_BUILD_INFO,
            crate::session::SessionConfig {
                conn_id: mz_adapter_types::connection::ConnectionId::Static(1),
                uuid: uuid::Uuid::new_v4(),
                user: "replica_owner".into(),
                client_ip: None,
                external_metadata_rx: None,
                helm_chart_version: None,
                authenticator_kind: mz_auth::AuthenticatorKind::None,
                groups: None,
            },
            metrics.session_metrics(),
        );
        owner_session.initialize_role_metadata(new_owner);
        owner_session
            .start_transaction(mz_ore::now::to_datetime(1000), None, None)
            .expect("owner transaction");
        assert!(!owner_session.is_superuser());
        let mut revoked = statement(
            &catalog,
            &owner_session,
            &format!("CREATE CLUSTER REPLICA replica_target.r2 (SIZE '{size}')"),
        )
        .await;
        allocate_requested(&catalog, &mut revoked, 1).await;
        let ast = mz_sql_parser::parser::parse_statements(
            "ALTER CLUSTER replica_target SET (MANAGED true)",
        )
        .expect("parse owner ALTER")
        .remove(0)
        .ast;
        let mut revoked_alter =
            alter::AlterClusterStatement::new(Arc::new(ast), Params::empty(), owner_session.meta());
        assert!(
            !revoked_alter
                .compile(catalog.state())
                .expect("owner can prepare ALTER")
                .take_ops()
                .is_empty()
        );
        let before_alter = catalog.get_cluster(replacement_id).config.clone();

        let ts = catalog.current_upper().await;
        catalog
            .transact(
                None,
                ts,
                None,
                vec![Op::UpdateOwner {
                    id: ObjectId::Cluster(replacement_id),
                    new_owner: MZ_SYSTEM_ROLE_ID,
                }],
            )
            .await
            .expect("remove creator ownership before commit");
        let ts = catalog.current_upper().await;
        let failure = catalog
            .transact_commands(
                None,
                Default::default(),
                ts,
                None,
                &mut [CatalogCommand::CreateCluster(Arc::new(revoked))],
                &mut BTreeMap::new(),
            )
            .await;
        assert!(
            matches!(
                failure,
                Err(CommandExecutionError::Error(AdapterError::Unauthorized(_)))
            ),
            "a prepared replica must not bypass current ownership"
        );
        assert_eq!(catalog.get_cluster(replacement_id).replicas().count(), 1);
        let ts = catalog.current_upper().await;
        let failure = catalog
            .transact_commands(
                None,
                Default::default(),
                ts,
                None,
                &mut [CatalogCommand::AlterCluster(Arc::new(revoked_alter))],
                &mut BTreeMap::new(),
            )
            .await;
        assert!(
            matches!(
                failure,
                Err(CommandExecutionError::Error(AdapterError::Unauthorized(_)))
            ),
            "a prepared ALTER must not bypass current ownership"
        );
        assert_eq!(catalog.get_cluster(replacement_id).config, before_alter);

        catalog.expire().await;
    })
    .await;
}

async fn durable_scoped_rows(catalog: &Catalog) -> crate::config::ScopedParameters {
    let mut storage = catalog.storage().await;
    let tx = storage.transaction().await.expect("read scoped rows");
    let mut scoped = crate::config::ScopedParameters::default();
    for row in tx.get_cluster_system_configurations() {
        scoped
            .cluster
            .entry(row.cluster_id)
            .or_default()
            .insert(row.name, row.value);
    }
    for row in tx.get_replica_system_configurations() {
        scoped
            .replica
            .entry(row.replica_id)
            .or_default()
            .insert(row.name, row.value);
    }
    scoped
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn scoped_creates_replay_and_publish_atomically() {
    use crate::catalog::command::CommandContext;
    use crate::config::SystemParameterFrontend;
    use launchdarkly_server_sdk::{AttributeValue, FlagBuilder, FlagValue, Kind};

    let (frontend, data) = SystemParameterFrontend::for_scoped_tests().await;
    Catalog::with_debug(|mut catalog| async move {
        let mut session = Session::dummy();
        session.initialize_role_metadata(MZ_SYSTEM_ROLE_ID);
        session
            .start_transaction(mz_ore::now::to_datetime(1000), None, None)
            .expect("transaction");
        catalog
            .state
            .system_config_mut()
            .set("enable_eager_delta_joins", VarInput::Flat("false"))
            .expect("cluster baseline");
        catalog
            .state
            .system_config_mut()
            .set("compute_hydration_concurrency", VarInput::Flat("4"))
            .expect("replica baseline");
        let (size, allocation) = catalog
            .cluster_replica_sizes()
            .0
            .iter()
            .find(|(_, size)| !size.disabled)
            .expect("enabled fixture size");
        let size = size.clone();
        let family = allocation.family().to_string();
        let mut first = statement(
            &catalog,
            &session,
            &format!("CREATE CLUSTER scoped_first SIZE '{size}', REPLICATION FACTOR 1"),
        )
        .await;
        allocate_requested(&catalog, &mut first, 1).await;
        let first_id = first.cluster_id.expect("first cluster ID");
        let first_replica = first.user_replica_ids[0];
        let second = statement(
            &catalog,
            &session,
            &format!("CREATE CLUSTER scoped_second SIZE '{size}', REPLICATION FACTOR 1"),
        )
        .await;
        let second_id = second.cluster_id.expect("second cluster ID");
        let cluster_kind = Kind::try_from("cluster").expect("cluster kind");
        let replica_kind = Kind::try_from("replica").expect("replica kind");
        data.update(
            FlagBuilder::new("enable_eager_delta_joins")
                .boolean_flag()
                .fallthrough_variation(false)
                .if_match_context(
                    cluster_kind.clone(),
                    "cluster_name",
                    [AttributeValue::from("scoped_first")],
                )
                .and_match_context(
                    cluster_kind.clone(),
                    "cluster_id",
                    [AttributeValue::from(first_id.to_string())],
                )
                .and_match_context(cluster_kind, "is_builtin", [AttributeValue::from("false")])
                .then_return(true),
        );
        let replica_rule = |variation| {
            FlagBuilder::new("compute_hydration_concurrency")
                .variations([
                    FlagValue::Number(0.0),
                    FlagValue::Number(2.0),
                    FlagValue::Number(4.0),
                ])
                .fallthrough_variation_index(2)
                .if_match_context(
                    replica_kind.clone(),
                    "replica_name",
                    [AttributeValue::from("r1")],
                )
                .and_match_context(
                    replica_kind.clone(),
                    "replica_id",
                    [AttributeValue::from(first_replica.to_string())],
                )
                .and_match_context(
                    replica_kind.clone(),
                    "cluster_name",
                    [AttributeValue::from("scoped_first")],
                )
                .and_match_context(
                    replica_kind.clone(),
                    "replica_size",
                    [AttributeValue::from(size.clone())],
                )
                .and_match_context(
                    replica_kind.clone(),
                    "replica_size_family",
                    [AttributeValue::from(family.clone())],
                )
                .then_return_index(variation)
        };
        data.update(replica_rule(0));
        let mut commands = [
            CatalogCommand::CreateCluster(Arc::new(first)),
            CatalogCommand::CreateCluster(Arc::new(second)),
        ];
        let context = CommandContext {
            compute: None,
            storage_collections: None,
            scoped_frontend: Some(&frontend),
        };
        let before_scoped = catalog.state().scoped_system_parameters().clone();
        let revision = catalog.transient_revision();
        let ts = catalog.current_upper().await;
        let pending = catalog
            .transact_commands(None, context, ts, None, &mut commands, &mut BTreeMap::new())
            .await;
        let Err(CommandExecutionError::Pending {
            index: 1,
            work:
                CommandWork::AllocateClusterReplicas {
                    cluster_id,
                    count: 1,
                },
        }) = pending
        else {
            panic!(
                "second command must suspend after the first command evaluated its scoped creates"
            );
        };
        assert_eq!(cluster_id, second_id);
        assert_eq!(catalog.transient_revision(), revision);
        assert!(catalog.state().try_get_cluster(first_id).is_none());
        assert!(catalog.state().try_get_cluster(second_id).is_none());
        assert_eq!(catalog.state().scoped_system_parameters(), &before_scoped);

        assert_eq!(durable_scoped_rows(&catalog).await, before_scoped);

        data.update(replica_rule(1));
        let ts = catalog.current_upper().await;
        let ids = catalog
            .allocate_replica_ids(cluster_id, 1, ts)
            .await
            .expect("second replica ID");
        let CatalogCommand::CreateCluster(second) = &mut commands[1] else {
            unreachable!()
        };
        Arc::make_mut(second).record_replica_ids(cluster_id, ids);
        let ts = catalog.current_upper().await;
        catalog
            .transact_commands(None, context, ts, None, &mut commands, &mut BTreeMap::new())
            .await
            .expect("retry with changed flag");
        let scoped = catalog.state().scoped_system_parameters();
        assert_eq!(
            scoped.cluster.get(&first_id),
            Some(&BTreeMap::from([(
                "enable_eager_delta_joins".into(),
                "true".into()
            )]))
        );
        assert_eq!(
            scoped.replica.get(&first_replica),
            Some(&BTreeMap::from([(
                "compute_hydration_concurrency".into(),
                "2".into()
            )]))
        );
        assert!(!scoped.cluster.contains_key(&second_id));
        for replica in catalog.get_cluster(second_id).replicas() {
            assert!(!scoped.replica.contains_key(&replica.replica_id));
        }
        let expected = scoped.clone();
        assert_eq!(durable_scoped_rows(&catalog).await, expected);

        data.update(
            FlagBuilder::new("enable_eager_delta_joins")
                .boolean_flag()
                .fallthrough_variation(false),
        );
        data.update(
            FlagBuilder::new("compute_hydration_concurrency")
                .variations([FlagValue::Number(4.0), FlagValue::Number(2.0)])
                .fallthrough_variation_index(0),
        );
        let mut duplicate = statement(
            &catalog,
            &session,
            &format!(
                "CREATE CLUSTER IF NOT EXISTS scoped_first SIZE '{size}', REPLICATION FACTOR 1"
            ),
        )
        .await;
        allocate_requested(&catalog, &mut duplicate, 1).await;
        let unused_id = duplicate.cluster_id.expect("duplicate cluster allocation");
        let mut duplicate_commands = [CatalogCommand::CreateCluster(Arc::new(duplicate))];
        let ts = catalog.current_upper().await;
        let skipped = catalog
            .transact_commands(
                None,
                context,
                ts,
                None,
                &mut duplicate_commands,
                &mut BTreeMap::new(),
            )
            .await
            .expect("skip existing scoped cluster");
        assert!(skipped.catalog_updates.is_empty());
        assert!(catalog.state().try_get_cluster(unused_id).is_none());
        assert_eq!(catalog.state().scoped_system_parameters(), &expected);
        assert_eq!(durable_scoped_rows(&catalog).await, expected);

        data.update(
            FlagBuilder::new("enable_eager_delta_joins")
                .boolean_flag()
                .fallthrough_variation(true),
        );
        data.update(
            FlagBuilder::new("compute_hydration_concurrency")
                .variations([FlagValue::Number(2.0), FlagValue::Number(4.0)])
                .fallthrough_variation_index(0),
        );
        let ts = catalog.current_upper().await;
        let skipped = catalog
            .transact_commands(
                None,
                context,
                ts,
                None,
                &mut duplicate_commands,
                &mut BTreeMap::new(),
            )
            .await
            .expect("skip nonbaseline overrides for unused IDs");
        assert!(skipped.catalog_updates.is_empty());
        assert!(catalog.state().try_get_cluster(unused_id).is_none());
        assert_eq!(catalog.state().scoped_system_parameters(), &expected);
        assert_eq!(durable_scoped_rows(&catalog).await, expected);

        let mut rolled_back = statement(
            &catalog,
            &session,
            &format!("CREATE CLUSTER scoped_rollback SIZE '{size}', REPLICATION FACTOR 1"),
        )
        .await;
        allocate_requested(&catalog, &mut rolled_back, 1).await;
        let rolled_back_id = rolled_back.cluster_id.expect("rollback cluster ID");
        let rolled_back_replica = rolled_back.user_replica_ids[0];
        let duplicate_database =
            mz_sql_parser::parser::parse_statements("CREATE DATABASE materialize")
                .expect("duplicate database statement")
                .remove(0)
                .ast;
        let mut failing_batch = [
            CatalogCommand::CreateCluster(Arc::new(rolled_back)),
            CatalogCommand::CreateNamespace(Arc::new(
                crate::catalog::command::namespace::NamespaceStatement::new(
                    Arc::new(duplicate_database),
                    Params::empty(),
                    session.meta(),
                ),
            )),
        ];
        let revision = catalog.transient_revision();
        let ts = catalog.current_upper().await;
        let failure = catalog
            .transact_commands(
                None,
                context,
                ts,
                None,
                &mut failing_batch,
                &mut BTreeMap::new(),
            )
            .await;
        assert!(matches!(
            failure,
            Err(CommandExecutionError::Error(AdapterError::Catalog(
                mz_catalog::memory::error::Error {
                    kind: mz_catalog::memory::error::ErrorKind::Sql(
                        mz_sql::catalog::CatalogError::DatabaseAlreadyExists(_)
                    ),
                }
            )))
        ));
        assert_eq!(catalog.transient_revision(), revision);
        assert!(catalog.state().try_get_cluster(rolled_back_id).is_none());
        assert_eq!(catalog.state().scoped_system_parameters(), &expected);
        assert_eq!(durable_scoped_rows(&catalog).await, expected);

        let ts = catalog.current_upper().await;
        catalog
            .transact_commands(
                None,
                context,
                ts,
                None,
                &mut failing_batch[..1],
                &mut BTreeMap::new(),
            )
            .await
            .expect("commit the prefix without its failing tail");
        let mut expected = expected;
        expected.cluster.insert(
            rolled_back_id,
            BTreeMap::from([("enable_eager_delta_joins".into(), "true".into())]),
        );
        expected.replica.insert(
            rolled_back_replica,
            BTreeMap::from([("compute_hydration_concurrency".into(), "2".into())]),
        );
        assert_eq!(catalog.state().scoped_system_parameters(), &expected);
        assert_eq!(durable_scoped_rows(&catalog).await, expected);
        catalog.expire().await;
    })
    .await;
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn scoped_replica_creation_uses_candidate_parent_and_baseline() {
    use crate::catalog::command::{CommandContext, metadata::MetadataStatement};
    use crate::config::SystemParameterFrontend;
    use launchdarkly_server_sdk::{AttributeValue, FlagBuilder, FlagValue, Kind};

    let (frontend, data) = SystemParameterFrontend::for_scoped_tests().await;
    Catalog::with_debug(|mut catalog| async move {
        let mut session = Session::dummy();
        session.initialize_role_metadata(MZ_SYSTEM_ROLE_ID);
        session
            .start_transaction(mz_ore::now::to_datetime(1000), None, None)
            .expect("transaction");
        catalog
            .state
            .system_config_mut()
            .set("compute_hydration_concurrency", VarInput::Flat("4"))
            .expect("committed baseline");
        let size = catalog
            .cluster_replica_sizes()
            .0
            .iter()
            .find(|(_, size)| !size.disabled)
            .expect("enabled fixture size")
            .0
            .clone();
        let parent = statement(
            &catalog,
            &session,
            "CREATE CLUSTER candidate_parent REPLICAS ()",
        )
        .await;
        let parent_id = parent.cluster_id.expect("candidate parent ID");
        let baseline = statement(
            &catalog,
            &session,
            &format!("CREATE CLUSTER REPLICA candidate_parent.baseline (SIZE '{size}')"),
        )
        .await;
        let overridden = statement(
            &catalog,
            &session,
            &format!("CREATE CLUSTER REPLICA candidate_parent.overridden (SIZE '{size}')"),
        )
        .await;
        let setting = mz_sql_parser::parser::parse_statements(
            "ALTER SYSTEM SET compute_hydration_concurrency = 7",
        )
        .expect("candidate baseline statement")
        .remove(0)
        .ast;
        let kind = Kind::try_from("replica").expect("replica kind");
        data.update(
            FlagBuilder::new("compute_hydration_concurrency")
                .variations([
                    FlagValue::Number(7.0),
                    FlagValue::Number(0.0),
                    FlagValue::Number(4.0),
                ])
                .fallthrough_variation_index(2)
                .if_match_context(
                    kind.clone(),
                    "cluster_name",
                    [AttributeValue::from("candidate_parent")],
                )
                .and_match_context(
                    kind.clone(),
                    "cluster_id",
                    [AttributeValue::from(parent_id.to_string())],
                )
                .and_match_context(
                    kind.clone(),
                    "replica_name",
                    [AttributeValue::from("baseline")],
                )
                .then_return_index(0)
                .if_match_context(
                    kind.clone(),
                    "cluster_name",
                    [AttributeValue::from("candidate_parent")],
                )
                .and_match_context(
                    kind.clone(),
                    "cluster_id",
                    [AttributeValue::from(parent_id.to_string())],
                )
                .and_match_context(kind, "replica_name", [AttributeValue::from("overridden")])
                .then_return_index(1),
        );
        let mut commands = [
            CatalogCommand::Metadata(Arc::new(MetadataStatement::new(
                Arc::new(setting),
                Params::empty(),
                session.meta(),
            ))),
            CatalogCommand::CreateCluster(Arc::new(parent)),
            CatalogCommand::CreateCluster(Arc::new(baseline)),
            CatalogCommand::CreateCluster(Arc::new(overridden)),
        ];
        let context = CommandContext {
            compute: None,
            storage_collections: None,
            scoped_frontend: Some(&frontend),
        };
        for expected_index in [2, 3] {
            let ts = catalog.current_upper().await;
            let pending = catalog
                .transact_commands(None, context, ts, None, &mut commands, &mut BTreeMap::new())
                .await;
            let Err(CommandExecutionError::Pending {
                index,
                work:
                    CommandWork::AllocateClusterReplicas {
                        cluster_id,
                        count: 1,
                    },
            }) = pending
            else {
                panic!("replica allocation must follow candidate name resolution");
            };
            assert_eq!(index, expected_index);
            assert_eq!(cluster_id, parent_id);
            assert!(catalog.state().try_get_cluster(parent_id).is_none());
            assert_eq!(
                catalog
                    .state()
                    .system_config()
                    .get("compute_hydration_concurrency")
                    .expect("parameter")
                    .value(),
                "4"
            );
            let ts = catalog.current_upper().await;
            let ids = catalog
                .allocate_replica_ids(cluster_id, 1, ts)
                .await
                .expect("replica ID");
            let CatalogCommand::CreateCluster(command) = &mut commands[index] else {
                unreachable!()
            };
            Arc::make_mut(command).record_replica_ids(cluster_id, ids);
        }
        let ts = catalog.current_upper().await;
        catalog
            .transact_commands(None, context, ts, None, &mut commands, &mut BTreeMap::new())
            .await
            .expect("commit candidate-scoped replicas");
        assert_eq!(
            catalog
                .state()
                .system_config()
                .get("compute_hydration_concurrency")
                .expect("parameter")
                .value(),
            "7"
        );
        let scoped = catalog.state().scoped_system_parameters();
        let replicas: Vec<_> = catalog.get_cluster(parent_id).replicas().collect();
        assert_eq!(replicas.len(), 2);
        for replica in replicas {
            match replica.name.as_str() {
                "baseline" => assert!(!scoped.replica.contains_key(&replica.replica_id)),
                "overridden" => assert_eq!(
                    scoped.replica.get(&replica.replica_id),
                    Some(&BTreeMap::from([(
                        "compute_hydration_concurrency".into(),
                        "0".into()
                    )]))
                ),
                _ => panic!("unexpected replica"),
            }
        }
        let expected = scoped.clone();
        assert_eq!(durable_scoped_rows(&catalog).await, expected);
        catalog.expire().await;
    })
    .await;
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn alter_cluster_replay_rebinds_noop_and_uses_latest_default() {
    Catalog::with_debug(|mut catalog| async move {
        let mut session = Session::dummy();
        session.initialize_role_metadata(MZ_SYSTEM_ROLE_ID);
        session
            .start_transaction(mz_ore::now::to_datetime(1000), None, None)
            .expect("transaction");
        let size = catalog
            .cluster_replica_sizes()
            .0
            .iter()
            .find(|(_, size)| !size.disabled)
            .expect("enabled size")
            .0
            .clone();
        catalog
            .state
            .system_config_mut()
            .set("default_cluster_replication_factor", VarInput::Flat("1"))
            .expect("RF one");
        let mut original = statement(
            &catalog,
            &session,
            &format!("CREATE CLUSTER alter_target SIZE '{size}', REPLICATION FACTOR 1, INTROSPECTION INTERVAL '5s'"),
        )
        .await;
        let mut replacement = statement(
            &catalog,
            &session,
            &format!("CREATE CLUSTER alter_replacement SIZE '{size}', REPLICATION FACTOR 1, INTROSPECTION INTERVAL '5s'"),
        )
        .await;
        allocate_requested(&catalog, &mut original, 1).await;
        allocate_requested(&catalog, &mut replacement, 1).await;
        let original_id = original.cluster_id.expect("original ID");
        let replacement_id = replacement.cluster_id.expect("replacement ID");
        let ts = catalog.current_upper().await;
        catalog
            .transact_commands(
                None,
                Default::default(),
                ts,
                None,
                &mut [
                    CatalogCommand::CreateCluster(Arc::new(original)),
                    CatalogCommand::CreateCluster(Arc::new(replacement)),
                ],
                &mut BTreeMap::new(),
            )
            .await
            .expect("create clusters");

        let ast = mz_sql_parser::parser::parse_statements(
            "ALTER CLUSTER alter_target RESET (REPLICATION FACTOR)",
        )
        .expect("parse ALTER")
        .remove(0)
        .ast;
        let mut command =
            alter::AlterClusterStatement::new(Arc::new(ast), Params::empty(), session.meta());
        assert!(
            command
                .compile(catalog.state())
                .expect("initial no-op")
                .take_ops()
                .is_empty()
        );
        assert!(command.wait().is_none());

        let ts = catalog.current_upper().await;
        catalog
            .transact(
                None,
                ts,
                None,
                vec![
                    Op::RenameCluster {
                        id: original_id,
                        name: "alter_target".into(),
                        to_name: "alter_old".into(),
                        check_reserved_names: true,
                    },
                    Op::RenameCluster {
                        id: replacement_id,
                        name: "alter_replacement".into(),
                        to_name: "alter_target".into(),
                        check_reserved_names: true,
                    },
                ],
            )
            .await
            .expect("rebind target name");
        catalog
            .state
            .system_config_mut()
            .set("default_cluster_replication_factor", VarInput::Flat("2"))
            .expect("RF two");
        let mut commands = [CatalogCommand::AlterCluster(Arc::new(command))];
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
            .expect("replay retained ALTER");
        for (id, expected_rf) in [(original_id, 1), (replacement_id, 2)] {
            let ClusterVariant::Managed(managed) = &catalog.get_cluster(id).config.variant else {
                panic!("managed cluster");
            };
            assert_eq!(managed.replication_factor, expected_rf);
            assert!(managed.reconfiguration.is_none());
        }
        let CatalogCommand::AlterCluster(command) = &commands[0] else {
            unreachable!()
        };
        assert!(
            command.wait().is_none(),
            "RF-only changes have no foreground waiter"
        );
        catalog.state.system_config_mut().set("enable_background_alter_cluster", VarInput::Flat("false")).expect("foreground ALTER");
        catalog.state.system_config().sync_dyncfgs();
        assert!(
            !mz_adapter_types::dyncfgs::ENABLE_BACKGROUND_ALTER_CLUSTER
                .get(catalog.state.system_config().dyncfgs())
        );
        let ast = mz_sql_parser::parser::parse_statements("ALTER CLUSTER alter_target SET (INTROSPECTION INTERVAL '2s')").expect("parse reshape").remove(0).ast;
        let mut reshape = alter::AlterClusterStatement::new(
            Arc::new(ast),
            Params::empty(),
            session.meta(),
        );
        reshape.compile(catalog.state()).expect("prepare foreground reshape");
        let (wait_id, target) = reshape.wait().expect("foreground target");
        assert_eq!(wait_id, replacement_id);
        assert_eq!(target.logging.interval, Some(std::time::Duration::from_secs(2)));
        catalog.state.system_config_mut().set("enable_background_alter_cluster", VarInput::Flat("true")).expect("background ALTER");
        catalog.state.system_config().sync_dyncfgs();
        assert!(
            mz_adapter_types::dyncfgs::ENABLE_BACKGROUND_ALTER_CLUSTER
                .get(catalog.state.system_config().dyncfgs())
        );
        let mut commands = [CatalogCommand::AlterCluster(Arc::new(reshape))];
        let ts = catalog.current_upper().await;
        catalog.transact_commands(None, Default::default(), ts, None, &mut commands, &mut BTreeMap::new()).await.expect("commit background reshape");
        let CatalogCommand::AlterCluster(command) = &commands[0] else { unreachable!() };
        assert!(command.wait().is_none(), "discard foreground outcome from the earlier attempt");
        let ClusterVariant::Managed(managed) = &catalog.get_cluster(replacement_id).config.variant
        else {
            unreachable!()
        };
        assert_eq!(managed.logging.interval, Some(std::time::Duration::from_secs(5)), "realized configuration waits for controller cutover");
        assert_eq!(managed.reconfiguration.as_ref().expect("durable target").target, target);
        catalog.expire().await;
    })
    .await;
}
