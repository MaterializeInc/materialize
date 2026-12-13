// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use anyhow::anyhow;

use crate::action::postgres::execute::builtin_connection_url;
use crate::action::{ControlFlow, State, sql};
use crate::parser::{BuiltinCommand, SqlOutput};
use crate::util::postgres::postgres_client;

/// Runs `query` over the command's connection and checks the result against
/// `expected_output`, as a `>` command does against Materialize.
pub async fn run_query(
    mut cmd: BuiltinCommand,
    query: String,
    expected_output: SqlOutput,
    state: &mut State,
) -> Result<ControlFlow, anyhow::Error> {
    let connection = cmd.args.string("connection")?;
    cmd.args.done()?;

    println!(">> {}", query);
    if connection.starts_with("postgres://") {
        let (client, _) = postgres_client(&connection, state.default_timeout).await?;
        sql::run_external_sql(state, &client, &query, expected_output).await?;
    } else {
        if !state.postgres_clients.contains_key(&connection)
            && let Some(url) = builtin_connection_url(state, &connection)
        {
            let (client, _) = postgres_client(&url, state.default_timeout).await?;
            state.postgres_clients.insert(connection.clone(), client);
        }
        // The client is taken out of `state` for the duration of the query,
        // because retrying needs `state` mutably.
        let client = state
            .postgres_clients
            .remove(&connection)
            .ok_or_else(|| anyhow!("connection '{}' not found", connection))?;
        let result = sql::run_external_sql(state, &client, &query, expected_output).await;
        state.postgres_clients.insert(connection, client);
        result?;
    }

    Ok(ControlFlow::Continue)
}
