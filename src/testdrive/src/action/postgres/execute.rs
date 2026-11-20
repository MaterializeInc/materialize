// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use anyhow::{Context, anyhow, bail};
use mz_ore::task;
use tokio_postgres::Client;

use crate::action::{BackgroundTask, ControlFlow, State};
use crate::parser::BuiltinCommand;
use crate::util::postgres::postgres_client;

/// URLs for built-in connection names that resolve without a prior
/// `postgres-connect` registration. An explicit `postgres-connect` with the
/// same name takes precedence, since `state.postgres_clients` is consulted
/// first.
pub(super) fn builtin_connection_url(state: &State, name: &str) -> Option<String> {
    match name {
        "mz_system" => Some(format!(
            "postgres://mz_system:materialize@{}",
            state.materialize.internal_sql_addr
        )),
        "materialize" => Some(format!(
            "postgres://materialize:materialize@{}",
            state.materialize.sql_addr
        )),
        _ => None,
    }
}

async fn execute_input(cmd: BuiltinCommand, client: &Client) -> Result<(), anyhow::Error> {
    for query in cmd.input {
        println!(">> {}", query);
        // `query` is raw SQL from testdrive input and may contain multiple
        // statements; this command intentionally forwards it verbatim.
        #[allow(clippy::disallowed_methods)]
        client
            .batch_execute(&query)
            .await
            .context("executing postgres query")?;
    }
    Ok(())
}

pub async fn run_execute(
    mut cmd: BuiltinCommand,
    state: &mut State,
) -> Result<ControlFlow, anyhow::Error> {
    let connection = cmd.args.string("connection")?;
    let background = cmd.args.opt_bool("background")?.unwrap_or(false);
    cmd.args.done()?;

    match (connection.starts_with("postgres://"), background) {
        (true, true) => {
            let (client_inner, _) = postgres_client(&connection, state.default_timeout).await?;
            let desc = cmd.input.first().cloned().unwrap_or_default();
            // Capture a cancel token before moving the client into the task, so
            // the query can be stopped on the server if the task overruns its
            // deadline and must be aborted.
            let cancel_token = client_inner.cancel_token();
            let handle = task::spawn(|| "postgres-execute", async move {
                execute_input(cmd, &client_inner).await
            });
            // The task is joined at the end of the file so that failures fail
            // the test, as documented.
            state.background_tasks.push(BackgroundTask {
                desc,
                handle,
                cancel_token,
                url: connection,
            });
        }
        (false, true) => bail!("cannot use 'background' arg with referenced connection"),
        (true, false) => {
            let (client_inner, _) = postgres_client(&connection, state.default_timeout).await?;
            execute_input(cmd, &client_inner).await?;
        }
        (false, false) => {
            if !state.postgres_clients.contains_key(&connection)
                && let Some(url) = builtin_connection_url(state, &connection)
            {
                let (client, _) = postgres_client(&url, state.default_timeout).await?;
                state.postgres_clients.insert(connection.clone(), client);
            }
            let client = state
                .postgres_clients
                .get(&connection)
                .ok_or_else(|| anyhow!("connection '{}' not found", connection))?;
            execute_input(cmd, client).await?;
        }
    }

    Ok(ControlFlow::Continue)
}
