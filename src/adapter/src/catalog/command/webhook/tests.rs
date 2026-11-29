// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;

use mz_catalog::memory::objects::{
    DataSourceDesc as CatalogDataSourceDesc, Secret, TableDataSource,
};
use mz_sql::catalog::CatalogItem as _;
use mz_sql::session::user::MZ_SYSTEM_ROLE_ID;
use mz_sql::session::vars::{OwnedVarInput, VarInput};

use super::*;
use crate::catalog::command::{CatalogCommand, cluster::ClusterStatement};
use crate::catalog::{
    Catalog, CommandExecutionError, CommandResponse, CommandWork, TransactionResult,
};
use crate::session::Session;

fn statement(sql: &str) -> Arc<Statement<Raw>> {
    Arc::new(
        mz_sql_parser::parser::parse_statements(sql)
            .expect("parse fixture statement")
            .remove(0)
            .ast,
    )
}

async fn transact(
    catalog: &mut Catalog,
    commands: &mut [CatalogCommand],
    response: Option<WebhookResponse>,
) -> Result<TransactionResult, CommandExecutionError> {
    let mut responses = BTreeMap::new();
    if let Some(response) = response {
        responses.insert(0, CommandResponse::Webhook(Box::new(response)));
    }
    let ts = catalog.current_upper().await;
    catalog
        .transact_commands(None, Default::default(), ts, None, commands, &mut responses)
        .await
}

fn pending(result: Result<TransactionResult, CommandExecutionError>) -> WebhookValidation {
    let Err(CommandExecutionError::Pending {
        index: 0,
        work: CommandWork::Webhook(request),
    }) = result
    else {
        panic!("source CHECK must request preparation without committing");
    };
    *request
}

async fn reduce(request: WebhookValidation) -> WebhookResponse {
    let mut reduced = request.clone();
    reduced
        .reduce_expression()
        .await
        .expect("reduce fixture CHECK");
    WebhookResponse {
        request,
        expression: Ok(reduced.expression),
    }
}

async fn setup(catalog: &mut Catalog) -> Session {
    let mut session = Session::dummy();
    session.initialize_role_metadata(MZ_SYSTEM_ROLE_ID);
    session
        .start_transaction(mz_ore::now::to_datetime(1000), None, None)
        .expect("start invoking transaction");
    let ts = catalog.current_upper().await;
    catalog
        .transact(
            None,
            ts,
            None,
            vec![Op::UpdateSystemConfiguration {
                name: "enable_create_table_from_source".into(),
                value: OwnedVarInput::Flat("true".into()),
            }],
        )
        .await
        .expect("enable webhook table syntax");
    let mut cluster = ClusterStatement::new(
        statement("CREATE CLUSTER webhook_test REPLICAS ()"),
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
    transact(
        catalog,
        &mut [CatalogCommand::CreateCluster(Arc::new(cluster))],
        None,
    )
    .await
    .expect("create webhook cluster");
    session
        .vars_mut()
        .set(
            catalog.system_config(),
            "cluster",
            VarInput::Flat("webhook_test"),
            false,
        )
        .expect("select cluster for webhook table syntax");
    session
}

async fn command(
    catalog: &Catalog,
    session: &Session,
    sql: &str,
) -> (CatalogItemId, CatalogCommand) {
    let mut command = WebhookStatement::new(statement(sql), Params::empty(), session.meta());
    command.plan(catalog.state()).expect("plan initial webhook");
    let ts = catalog.current_upper().await;
    let ids = catalog
        .allocate_user_ids(1, ts)
        .await
        .expect("allocate webhook IDs")
        .pop()
        .expect("one ID pair allocated");
    command.allocate_create(ids);
    (ids.0, CatalogCommand::CreateWebhook(Arc::new(command)))
}

fn validation(catalog: &Catalog, id: CatalogItemId) -> &WebhookValidation {
    let entry = catalog.get_entry(&id);
    let desc = match entry.item() {
        CatalogItem::Source(source) => &source.data_source,
        CatalogItem::Table(Table {
            data_source: TableDataSource::DataSource { desc, .. },
            ..
        }) => desc,
        _ => panic!("expected a webhook source or table"),
    };
    let CatalogDataSourceDesc::Webhook {
        validate_using: Some(validation),
        ..
    } = desc
    else {
        panic!("expected persisted CHECK validation");
    };
    validation
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn source_and_table_creation_and_if_not_exists() {
    Catalog::with_debug(|mut catalog| async move {
        let session = setup(&mut catalog).await;
        for (kind, check) in [
            ("SOURCE", ""),
            (
                "TABLE",
                " CHECK (WITH (HEADERS) headers->'signature' = 'test')",
            ),
        ] {
            let name = format!("webhook_{}", kind.to_lowercase());
            let cluster = if kind == "SOURCE" {
                " IN CLUSTER webhook_test"
            } else {
                ""
            };
            let sql = format!(
                "CREATE {kind} IF NOT EXISTS materialize.public.{name}{cluster} \
                 FROM WEBHOOK BODY FORMAT BYTES{check}"
            );
            let (id, first) = command(&catalog, &session, &sql).await;
            let (contender_id, contender) = command(&catalog, &session, &sql).await;
            let created = transact(&mut catalog, &mut [first], None)
                .await
                .expect("create webhook without asynchronous preparation");
            assert!(!created.catalog_updates.is_empty());
            assert_eq!(catalog.get_entry(&id).name().item, name);
            if kind == "TABLE" {
                assert!(matches!(
                    catalog.get_entry(&id).item(),
                    CatalogItem::Table(_)
                ));
                assert!(validation(&catalog, id).expression.contains_column());
            } else {
                assert!(matches!(
                    catalog.get_entry(&id).item(),
                    CatalogItem::Source(_)
                ));
            }
            let original = catalog.get_entry(&id).create_sql().to_owned();
            let mut commands = [contender];
            let skipped = transact(&mut catalog, &mut commands, None)
                .await
                .expect("skip existing webhook");
            assert!(skipped.catalog_updates.is_empty());
            assert!(catalog.try_get_entry(&contender_id).is_none());
            assert_eq!(catalog.get_entry(&id).create_sql(), original);
            let [CatalogCommand::CreateWebhook(command)] = commands else {
                panic!("expected webhook command");
            };
            assert_eq!(command.skipped_name(), Some(name.as_str()));
        }
        catalog.expire().await;
    })
    .await;
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn prepared_check_collision_preserves_existing_validation() {
    Catalog::with_debug(|mut catalog| async move {
        let session = setup(&mut catalog).await;
        let sql = "CREATE SOURCE IF NOT EXISTS materialize.public.checked \
                   IN CLUSTER webhook_test FROM WEBHOOK BODY FORMAT BYTES \
                   CHECK (WITH (HEADERS) headers->'signature' = 'first')";
        let (id, first) = command(&catalog, &session, sql).await;
        let (contender_id, contender) =
            command(&catalog, &session, &sql.replace("'first'", "'second'")).await;
        let mut contender = [contender];
        let request = pending(transact(&mut catalog, &mut contender, None).await);
        let response = reduce(request).await;

        let mut first = [first];
        let request = pending(transact(&mut catalog, &mut first, None).await);
        let first_response = reduce(request).await;
        let expected = first_response
            .expression
            .as_ref()
            .expect("reduced CHECK")
            .clone();
        assert_ne!(
            response.expression.as_ref().expect("contender CHECK"),
            &expected
        );
        transact(&mut catalog, &mut first, Some(first_response))
            .await
            .expect("publish competing source while CHECK is prepared");
        let original_sql = catalog.get_entry(&id).create_sql().to_owned();

        let skipped = transact(&mut catalog, &mut contender, Some(response))
            .await
            .expect("skip prepared source after collision");
        assert!(skipped.catalog_updates.is_empty());
        assert!(catalog.try_get_entry(&contender_id).is_none());
        assert_eq!(catalog.get_entry(&id).create_sql(), original_sql);
        assert_eq!(validation(&catalog, id).expression, expected);
        let [CatalogCommand::CreateWebhook(command)] = contender else {
            panic!("expected webhook command");
        };
        assert_eq!(command.skipped_name(), Some("checked"));
        catalog.expire().await;
    })
    .await;
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn source_check_is_published_only_after_matching_response() {
    Catalog::with_debug(|mut catalog| async move {
        let session = setup(&mut catalog).await;
        let (id, command) = command(
            &catalog,
            &session,
            "CREATE SOURCE materialize.public.checked IN CLUSTER webhook_test \
             FROM WEBHOOK BODY FORMAT BYTES \
             CHECK (WITH (HEADERS) headers->'signature' = 'test' AND true)",
        )
        .await;
        let mut commands = [command];
        let request = pending(transact(&mut catalog, &mut commands, None).await);
        assert!(catalog.try_get_entry(&id).is_none());
        let failed = transact(
            &mut catalog,
            &mut commands,
            Some(WebhookResponse {
                request: request.clone(),
                expression: Err("timeout"),
            }),
        )
        .await;
        assert!(matches!(
            failed,
            Err(CommandExecutionError::Error(AdapterError::Internal(reason)))
                if reason.contains("timeout")
        ));
        assert!(catalog.try_get_entry(&id).is_none());
        let unreduced = request.expression.clone();
        let response = reduce(request).await;
        let expected = response.expression.clone().expect("successful reduction");
        assert_ne!(unreduced, expected, "fixture must exercise CHECK reduction");
        let created = transact(&mut catalog, &mut commands, Some(response))
            .await
            .expect("accept matching CHECK result");
        assert!(!created.catalog_updates.is_empty());
        assert_eq!(validation(&catalog, id).expression, expected);
        let published = created.catalog_updates.iter().find_map(|update| {
            use crate::coord::catalog_implications::parsed_state_updates::ParsedStateUpdateKind;

            let ParsedStateUpdateKind::Item {
                durable_item,
                parsed_item: CatalogItem::Source(source),
                ..
            } = &update.kind
            else {
                return None;
            };
            let CatalogDataSourceDesc::Webhook {
                validate_using: Some(validation),
                ..
            } = &source.data_source
            else {
                return None;
            };
            (durable_item.id == id).then_some(&validation.expression)
        });
        assert_eq!(published, Some(&expected));
        catalog.expire().await;
    })
    .await;
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn prepared_check_revalidates_creator_privileges() {
    use crate::catalog::command::metadata::MetadataStatement;

    for preparation_error in [false, true] {
        Catalog::with_debug(|mut catalog| async move {
            let system = setup(&mut catalog).await;
            let metadata = |sql: &str| {
                CatalogCommand::Metadata(Arc::new(MetadataStatement::new(
                    statement(sql),
                    Params::empty(),
                    system.meta(),
                )))
            };
            transact(
                &mut catalog,
                &mut [
                    metadata("ALTER SYSTEM SET enable_rbac_checks = true"),
                    metadata("CREATE ROLE webhook_creator"),
                    metadata("GRANT USAGE ON DATABASE materialize TO webhook_creator"),
                    metadata("GRANT USAGE, CREATE ON SCHEMA materialize.public TO webhook_creator"),
                    metadata("GRANT CREATE ON CLUSTER webhook_test TO webhook_creator"),
                ],
                None,
            )
            .await
            .expect("grant webhook creation privileges");
            let role = catalog
                .try_get_role_by_name("webhook_creator")
                .expect("creator role")
                .id;
            let metrics =
                crate::metrics::Metrics::register_into(&mz_ore::metrics::MetricsRegistry::new());
            let mut session = Session::new(
                &mz_build_info::DUMMY_BUILD_INFO,
                crate::session::SessionConfig {
                    conn_id: mz_adapter_types::connection::ConnectionId::Static(1),
                    uuid: uuid::Uuid::new_v4(),
                    user: "webhook_creator".into(),
                    client_ip: None,
                    external_metadata_rx: None,
                    helm_chart_version: None,
                    authenticator_kind: mz_auth::AuthenticatorKind::None,
                    groups: None,
                },
                metrics.session_metrics(),
            );
            session.initialize_role_metadata(role);
            session
                .start_transaction(mz_ore::now::to_datetime(1000), None, None)
                .expect("start creator transaction");
            assert!(!session.is_superuser());
            let (id, command) = command(
                &catalog,
                &session,
                "CREATE SOURCE materialize.public.checked IN CLUSTER webhook_test \
                 FROM WEBHOOK BODY FORMAT BYTES \
                 CHECK (WITH (HEADERS) headers->'signature' = 'test')",
            )
            .await;
            let mut commands = [command];
            let request = pending(transact(&mut catalog, &mut commands, None).await);
            let response = if preparation_error {
                WebhookResponse {
                    request,
                    expression: Err("timeout"),
                }
            } else {
                reduce(request).await
            };
            transact(
                &mut catalog,
                &mut [metadata(
                    "REVOKE CREATE ON CLUSTER webhook_test FROM webhook_creator",
                )],
                None,
            )
            .await
            .expect("revoke creation while CHECK is pending");
            assert!(matches!(
                transact(&mut catalog, &mut commands, Some(response)).await,
                Err(CommandExecutionError::Error(AdapterError::Unauthorized(_)))
            ));
            assert!(catalog.try_get_entry(&id).is_none());
            transact(
                &mut catalog,
                &mut [metadata(
                    "GRANT CREATE ON CLUSTER webhook_test TO webhook_creator",
                )],
                None,
            )
            .await
            .expect("restore creation privilege");
            let request = pending(transact(&mut catalog, &mut commands, None).await);
            let response = reduce(request).await;
            transact(&mut catalog, &mut commands, Some(response))
                .await
                .expect("publish after current authorization succeeds");
            assert_eq!(catalog.get_entry(&id).owner_id(), &role);
            catalog.expire().await;
        })
        .await;
    }
}

async fn install_secret(catalog: &mut Catalog) -> CatalogItemId {
    let ts = catalog.current_upper().await;
    let (id, global_id) = catalog
        .allocate_user_ids(1, ts)
        .await
        .expect("allocate secret IDs")
        .pop()
        .expect("one ID pair allocated");
    let connection = catalog.for_system_session();
    let (ast, resolved_ids) = mz_sql::names::resolve(
        &connection,
        (*statement("CREATE SECRET materialize.public.webhook_secret AS 'shared_key'")).clone(),
    )
    .expect("resolve fixture secret");
    let (plan, _) = mz_sql::plan::plan(None, &connection, ast, &Params::empty(), &resolved_ids)
        .expect("plan fixture secret");
    let Plan::CreateSecret(plan) = plan else {
        panic!("expected secret plan");
    };
    let ts = catalog.current_upper().await;
    catalog
        .transact(
            None,
            ts,
            None,
            vec![Op::CreateItem {
                id,
                name: plan.name,
                item: CatalogItem::Secret(Secret {
                    create_sql: plan.secret.create_sql,
                    global_id,
                }),
                owner_id: MZ_SYSTEM_ROLE_ID,
            }],
        )
        .await
        .expect("install fixture secret metadata");
    id
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)]
async fn secret_rebinding_discards_stale_success_and_error() {
    for stale_error in [false, true] {
        Catalog::with_debug(|mut catalog| async move {
            let session = setup(&mut catalog).await;
            let old_secret = install_secret(&mut catalog).await;
            let (id, command) = command(
                &catalog,
                &session,
                "CREATE SOURCE materialize.public.authenticated IN CLUSTER webhook_test \
                 FROM WEBHOOK BODY FORMAT TEXT \
                 CHECK (WITH (HEADERS, BODY BYTES, SECRET webhook_secret BYTES) \
                 decode(headers->'x-signature', 'base64') = hmac(body, webhook_secret, 'sha256'))",
            )
            .await;
            let mut commands = [command];
            let request = pending(transact(&mut catalog, &mut commands, None).await);
            assert_eq!(request.secrets.len(), 1);
            assert_eq!(request.secrets[0].id, old_secret);
            assert!(catalog.try_get_entry(&id).is_none());
            let response = if stale_error {
                WebhookResponse {
                    request,
                    expression: Err("timeout"),
                }
            } else {
                reduce(request).await
            };
            let current_full_name =
                catalog.resolve_full_name(catalog.get_entry(&old_secret).name(), None);
            let ts = catalog.current_upper().await;
            catalog
                .transact(
                    None,
                    ts,
                    None,
                    vec![Op::RenameItem {
                        id: old_secret,
                        current_full_name,
                        to_name: "prior_secret".into(),
                    }],
                )
                .await
                .expect("rename original secret while CHECK is pending");
            let new_secret = install_secret(&mut catalog).await;
            let request = pending(transact(&mut catalog, &mut commands, Some(response)).await);
            assert!(catalog.try_get_entry(&id).is_none());
            assert!(catalog.try_get_entry(&old_secret).is_some());
            assert_eq!(request.secrets.len(), 1);
            assert_eq!(request.secrets[0].id, new_secret);
            assert_ne!(new_secret, old_secret);
            let response = reduce(request).await;
            let created = transact(&mut catalog, &mut commands, Some(response))
                .await
                .expect("accept CHECK prepared for the rebound secret");
            assert!(!created.catalog_updates.is_empty());
            let stored = validation(&catalog, id);
            assert_eq!(stored.secrets.len(), 1);
            assert_eq!(stored.secrets[0].id, new_secret);
            catalog.expire().await;
        })
        .await;
    }
}
