// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Apply connections command - create missing connections and reconcile drifted ones.

use crate::cli::CliError;
use crate::cli::commands::apply_objects;
use crate::cli::commands::grants;
use crate::cli::executor::ObjectAction;
use crate::cli::executor::{
    ApplyPlan, ApplyResult, DeploymentExecutor, ObjectResult, compile_apply_project_and_connect,
};
use crate::client::Client;
use crate::config::Settings;
use crate::project;
use crate::project::ast::Statement;
use crate::project::ir::compiled;
use crate::project::ir::object_id::ObjectId;
use crate::secret_resolver::SecretResolver;
use mz_sql_parser::ast::{
    AlterConnectionAction, AlterConnectionStatement, ConnectionOption, ConnectionOptionName, Raw,
    Statement as ParserStatement,
};
use mz_sql_parser::parser::parse_statements;
use std::collections::{BTreeMap, BTreeSet};

const PHASE_NAME: &str = "connections";
const GRANT_KIND: grants::GrantObjectKind = grants::GrantObjectKind::Connection;

fn matches(stmt: &Statement) -> bool {
    matches!(stmt, Statement::CreateConnection(_))
}

struct Connections {
    resolver: SecretResolver,
}

impl Connections {
    fn new(settings: &Settings) -> Result<Self, CliError> {
        Ok(Connections {
            resolver: SecretResolver::new(&settings.profile_config.security),
        })
    }

    async fn handle_existing(
        &self,
        client: &Client,
        executor: &DeploymentExecutor<'_>,
        obj_id: &ObjectId,
        typed_obj: &compiled::DatabaseObject,
    ) -> Result<ObjectAction, CliError> {
        let Statement::CreateConnection(ref create_stmt) = typed_obj.stmt else {
            unreachable!("filtered for CreateConnection");
        };

        let resolved_stmt = match self
            .resolver
            .resolve_statement_for_cli(&typed_obj.stmt)
            .await?
        {
            Statement::CreateConnection(s) => s,
            _ => unreachable!(),
        };

        let live_sql = client
            .introspection()
            .get_connection_create_sql(obj_id.expect_database(), obj_id.schema(), obj_id.object())
            .await
            .map_err(CliError::Connection)?;

        let action = match live_sql {
            None => {
                // Object was in catalog batch check but SHOW CREATE returned nothing —
                // treat as needing creation.
                executor.execute_sql(&resolved_stmt).await?;
                ObjectAction::Created
            }
            Some(sql) => {
                let live_create = parse_create_connection_sql(&sql)?;
                let (to_set, to_drop) =
                    diff_connection_options(&resolved_stmt.values, &live_create.values);

                if to_set.is_empty() && to_drop.is_empty() {
                    ObjectAction::UpToDate
                } else {
                    let actions: Vec<AlterConnectionAction<Raw>> = to_set
                        .into_iter()
                        .map(AlterConnectionAction::SetOption)
                        .chain(to_drop.into_iter().map(AlterConnectionAction::DropOption))
                        .collect();

                    let alter_stmt = AlterConnectionStatement::<Raw> {
                        name: create_stmt.name.clone(),
                        if_exists: false,
                        actions,
                        with_options: vec![],
                    };
                    executor.execute_sql(&alter_stmt).await?;
                    ObjectAction::Altered
                }
            }
        };

        apply_objects::reconcile_grants_and_comments(
            client,
            executor,
            obj_id,
            typed_obj,
            &GRANT_KIND,
        )
        .await?;

        Ok(action)
    }

    async fn handle_new(
        &self,
        client: &Client,
        executor: &DeploymentExecutor<'_>,
        obj_id: &ObjectId,
        typed_obj: &compiled::DatabaseObject,
    ) -> Result<ObjectAction, CliError> {
        let resolved_stmt = match self
            .resolver
            .resolve_statement_for_cli(&typed_obj.stmt)
            .await?
        {
            Statement::CreateConnection(s) => s,
            _ => unreachable!(),
        };

        executor.execute_sql(&resolved_stmt).await?;

        apply_objects::reconcile_grants_and_comments(
            client,
            executor,
            obj_id,
            typed_obj,
            &GRANT_KIND,
        )
        .await?;

        Ok(ObjectAction::Created)
    }
}

/// Plan connection changes without executing or printing.
pub async fn plan(
    settings: &Settings,
    client: &Client,
    executor: &DeploymentExecutor<'_>,
    planned_project: &project::ir::graph::Project,
    apply_plan: &mut ApplyPlan,
) -> Result<ApplyResult, CliError> {
    let connections = Connections::new(settings)?;
    let mut target_ids = BTreeSet::new();
    for obj in planned_project.iter_objects() {
        if matches(&obj.typed_object.stmt) {
            target_ids.insert(obj.id.clone());
        }
    }

    if target_ids.is_empty() {
        return Ok(ApplyResult {
            phase: PHASE_NAME.to_string(),
            results: vec![],
        });
    }

    let target_objects = planned_project.get_sorted_objects_filtered(&target_ids)?;
    let existing = client
        .introspection()
        .check_catalog_objects_exist(&target_ids, GRANT_KIND.catalog_table())
        .await
        .map_err(CliError::Connection)?;

    let schemas: BTreeSet<_> = target_objects
        .iter()
        .filter(|(obj_id, _)| !existing.contains(obj_id))
        .map(|(obj_id, _)| {
            project::SchemaQualifier::new(
                obj_id.expect_database().to_string(),
                obj_id.schema().to_string(),
            )
        })
        .collect();
    apply_plan
        .prepare_schemas(executor, planned_project, &schemas)
        .await?;

    let mut results = Vec::new();

    for (obj_id, typed_obj) in target_objects {
        executor.take_statements();
        let action = if existing.contains(&obj_id) {
            connections
                .handle_existing(client, executor, &obj_id, typed_obj)
                .await?
        } else {
            connections
                .handle_new(client, executor, &obj_id, typed_obj)
                .await?
        };
        results.push(ObjectResult {
            object: obj_id.to_string(),
            action,
            statements: executor.take_statements(),
            redacted_statements: vec![],
            transaction_group: None,
            post_statements: vec![],
        });
    }

    Ok(ApplyResult {
        phase: PHASE_NAME.to_string(),
        results,
    })
}

/// Run the `apply connections` command: plan, render, optionally execute.
pub async fn run(settings: &Settings, dry_run: bool) -> Result<ApplyPlan, CliError> {
    let (planned_project, client) = compile_apply_project_and_connect(settings).await?;
    let mut apply_plan = ApplyPlan::new();
    let executor = DeploymentExecutor::new_dry_run(&client);
    let phase = plan(
        settings,
        &client,
        &executor,
        &planned_project,
        &mut apply_plan,
    )
    .await?;
    apply_plan.add_phase(phase);

    if !dry_run {
        apply_plan.execute(&client).await?;
    }

    Ok(apply_plan)
}

/// Parse a `CREATE CONNECTION` SQL string back into its AST statement.
fn parse_create_connection_sql(
    sql: &str,
) -> Result<mz_sql_parser::ast::CreateConnectionStatement<Raw>, CliError> {
    let stmts = parse_statements(sql).map_err(|e| {
        CliError::Message(format!(
            "failed to parse SHOW CREATE CONNECTION output: {}",
            e.error
        ))
    })?;

    let stmt = stmts
        .into_iter()
        .next()
        .ok_or_else(|| CliError::Message("SHOW CREATE CONNECTION returned empty SQL".into()))?;

    match stmt.ast {
        ParserStatement::CreateConnection(c) => Ok(c),
        other => Err(CliError::Message(format!(
            "expected CREATE CONNECTION, got: {}",
            other
        ))),
    }
}

/// Diff two sets of connection options.
///
/// Returns `(to_set, to_drop)`:
/// - `to_set`: options that need `ALTER CONNECTION ... SET`
/// - `to_drop`: option names that need `ALTER CONNECTION ... DROP`
fn diff_connection_options(
    project_opts: &[ConnectionOption<Raw>],
    live_opts: &[ConnectionOption<Raw>],
) -> (Vec<ConnectionOption<Raw>>, Vec<ConnectionOptionName>) {
    // SHOW CREATE CONNECTION lists the public keys Materialize generated for an
    // SSH tunnel. Dropping them makes Materialize show new public keys that
    // match none of its private keys. A project copied from that output
    // declares them, and setting them would alter the connection on every
    // apply.
    let generated = |name: ConnectionOptionName| {
        matches!(
            name,
            ConnectionOptionName::PublicKey1 | ConnectionOptionName::PublicKey2
        )
    };
    let project_map: BTreeMap<ConnectionOptionName, &ConnectionOption<Raw>> = project_opts
        .iter()
        .filter(|o| !generated(o.name))
        .map(|o| (o.name, o))
        .collect();
    let live_map: BTreeMap<ConnectionOptionName, &ConnectionOption<Raw>> = live_opts
        .iter()
        .filter(|o| !generated(o.name))
        .map(|o| (o.name, o))
        .collect();

    let mut to_set = Vec::new();
    let mut to_drop = Vec::new();

    // Options in project but not in live, or with different values → SET
    for (name, project_opt) in &project_map {
        if is_server_managed(*name) {
            continue;
        }
        match live_map.get(name) {
            None => to_set.push((*project_opt).clone()),
            Some(live_opt) => {
                if *project_opt != *live_opt {
                    to_set.push((*project_opt).clone());
                }
            }
        }
    }

    // Options in live but not in project → DROP
    for name in live_map.keys() {
        if is_server_managed(*name) {
            continue;
        }
        if !project_map.contains_key(name) {
            to_drop.push(*name);
        }
    }

    (to_set, to_drop)
}

/// Whether a connection option is generated and owned by the server rather than
/// written by the user.
///
/// An SSH tunnel connection's `PUBLIC KEY 1`/`PUBLIC KEY 2` are produced by the
/// server and shown by `SHOW CREATE`, but cannot appear in project SQL.
/// Reconciling them would emit an `ALTER CONNECTION` that rotates the keypair on
/// every apply, so they are excluded from the diff entirely.
fn is_server_managed(name: ConnectionOptionName) -> bool {
    use ConnectionOptionName::*;
    match name {
        // Server-generated for SSH connections and overwritten by the planner on
        // every `plan_create_connection`, never taken from the user.
        PublicKey1 | PublicKey2 => true,
        // Everything else is user-authored. Enumerated explicitly (no `_`) so a
        // new ConnectionOptionName variant fails to compile here until it is
        // classified. Defaulting a future server-generated option to
        // user-authored would silently reintroduce the rotate-on-every-apply bug.
        AccessKeyId
        | AssumeRoleArn
        | AssumeRoleSessionName
        | AvailabilityZones
        | AwsConnection
        | AwsPrivatelink
        | Broker
        | Brokers
        | Credential
        | Database
        | Endpoint
        | GcpConnection
        | Host
        | Password
        | Port
        | ProgressTopic
        | ProgressTopicReplicationFactor
        | Region
        | Registry
        | SaslMechanisms
        | SaslPassword
        | SaslUsername
        | Scope
        | SecretAccessKey
        | SecurityProtocol
        | ServiceAccountKey
        | ServiceName
        | SshTunnel
        | SslCertificate
        | SslCertificateAuthority
        | SslKey
        | SslMode
        | SessionToken
        | CatalogType
        | Url
        | User
        | Warehouse => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mz_sql_parser::ast::WithOptionValue;

    fn make_option(name: ConnectionOptionName, value: &str) -> ConnectionOption<Raw> {
        ConnectionOption {
            name,
            value: Some(WithOptionValue::Value(mz_sql_parser::ast::Value::String(
                value.to_string(),
            ))),
        }
    }

    #[mz_ore::test]
    fn test_diff_no_changes() {
        let opts = vec![
            make_option(ConnectionOptionName::Host, "localhost"),
            make_option(ConnectionOptionName::Port, "5432"),
        ];
        let (to_set, to_drop) = diff_connection_options(&opts, &opts);
        assert!(to_set.is_empty());
        assert!(to_drop.is_empty());
    }

    #[mz_ore::test]
    fn test_diff_ignores_generated_public_keys() {
        let declared = vec![make_option(ConnectionOptionName::Host, "bastion")];
        let live = vec![
            make_option(ConnectionOptionName::Host, "bastion"),
            make_option(ConnectionOptionName::PublicKey1, "ssh-ed25519 a"),
            make_option(ConnectionOptionName::PublicKey2, "ssh-ed25519 b"),
        ];
        // `live` as the project is a definition copied from SHOW CREATE CONNECTION.
        for project in [&declared, &live] {
            let (to_set, to_drop) = diff_connection_options(project, &live);
            assert!(to_set.is_empty());
            assert!(to_drop.is_empty());
        }
    }

    #[mz_ore::test]
    fn test_diff_option_changed() {
        let project = vec![make_option(
            ConnectionOptionName::Host,
            "new-host.example.com",
        )];
        let live = vec![make_option(
            ConnectionOptionName::Host,
            "old-host.example.com",
        )];
        let (to_set, to_drop) = diff_connection_options(&project, &live);
        assert_eq!(to_set.len(), 1);
        assert_eq!(to_set[0].name, ConnectionOptionName::Host);
        assert!(to_drop.is_empty());
    }

    #[mz_ore::test]
    fn test_diff_option_added() {
        let project = vec![
            make_option(ConnectionOptionName::Host, "localhost"),
            make_option(ConnectionOptionName::Database, "mydb"),
        ];
        let live = vec![make_option(ConnectionOptionName::Host, "localhost")];
        let (to_set, to_drop) = diff_connection_options(&project, &live);
        assert_eq!(to_set.len(), 1);
        assert_eq!(to_set[0].name, ConnectionOptionName::Database);
        assert!(to_drop.is_empty());
    }

    #[mz_ore::test]
    fn test_diff_option_dropped() {
        let project = vec![make_option(ConnectionOptionName::Host, "localhost")];
        let live = vec![
            make_option(ConnectionOptionName::Host, "localhost"),
            make_option(ConnectionOptionName::Database, "mydb"),
        ];
        let (to_set, to_drop) = diff_connection_options(&project, &live);
        assert!(to_set.is_empty());
        assert_eq!(to_drop.len(), 1);
        assert_eq!(to_drop[0], ConnectionOptionName::Database);
    }

    #[mz_ore::test]
    fn test_diff_ignores_server_managed_public_keys() {
        // SHOW CREATE on an SSH tunnel connection reports server-generated
        // public keys the user never wrote. Reconciling them would rotate the
        // keypair, so the diff must ignore them.
        let project = vec![make_option(
            ConnectionOptionName::Host,
            "bastion.example.com",
        )];
        let live = vec![
            make_option(ConnectionOptionName::Host, "bastion.example.com"),
            make_option(ConnectionOptionName::PublicKey1, "ssh-ed25519 AAAA1"),
            make_option(ConnectionOptionName::PublicKey2, "ssh-ed25519 AAAA2"),
        ];
        let (to_set, to_drop) = diff_connection_options(&project, &live);
        assert!(to_set.is_empty(), "no options should be set");
        assert!(
            to_drop.is_empty(),
            "server-managed public keys must not be dropped, got: {to_drop:?}"
        );
    }

    #[mz_ore::test]
    fn test_diff_multiple_changes() {
        let project = vec![
            make_option(ConnectionOptionName::Host, "new-host"),
            make_option(ConnectionOptionName::Port, "5433"),
        ];
        let live = vec![
            make_option(ConnectionOptionName::Host, "old-host"),
            make_option(ConnectionOptionName::Database, "mydb"),
        ];
        let (to_set, to_drop) = diff_connection_options(&project, &live);
        assert_eq!(to_set.len(), 2);
        assert!(to_set.iter().any(|o| o.name == ConnectionOptionName::Host));
        assert!(to_set.iter().any(|o| o.name == ConnectionOptionName::Port));
        assert_eq!(to_drop.len(), 1);
        assert_eq!(to_drop[0], ConnectionOptionName::Database);
    }

    #[mz_ore::test]
    fn test_diff_secret_option_compared_structurally() {
        use mz_sql_parser::ast::{Ident, RawItemName, UnresolvedItemName};

        let secret_ref =
            WithOptionValue::Secret(RawItemName::Name(UnresolvedItemName::qualified(&[
                Ident::new_unchecked("db"),
                Ident::new_unchecked("public"),
                Ident::new_unchecked("my_pass"),
            ])));
        let project = vec![ConnectionOption {
            name: ConnectionOptionName::SaslPassword,
            value: Some(secret_ref.clone()),
        }];
        let live = vec![ConnectionOption {
            name: ConnectionOptionName::SaslPassword,
            value: Some(secret_ref),
        }];
        let (to_set, to_drop) = diff_connection_options(&project, &live);
        assert!(to_set.is_empty());
        assert!(to_drop.is_empty());
    }
}
