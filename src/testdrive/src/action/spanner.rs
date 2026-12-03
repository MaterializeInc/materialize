// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Commands that drive a Cloud Spanner emulator.
//!
//! The emulator serves the data API over gRPC and the instance and database
//! admin APIs over its REST gateway, which is also what the Spanner client's
//! own admin clients use for the emulator.

use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail};
use google_cloud_auth::credentials::anonymous;
use google_cloud_spanner::batch::BatchDml;
use google_cloud_spanner::client::{DatabaseClient, Spanner};
use google_cloud_spanner::statement::Statement;
use google_cloud_spanner::transaction::ReadWriteTransaction;
use mz_ore::str::StrExt;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tokio::runtime::Handle;

use crate::action::{ControlFlow, State};
use crate::parser::BuiltinCommand;

/// A database on the emulator, as opened by `spanner-connect`.
pub struct SpannerDatabase {
    rest: RestClient,
    /// `projects/<p>/instances/<i>/databases/<d>`.
    path: String,
    client: DatabaseClient,
}

struct RestClient {
    http: reqwest::Client,
    base_url: String,
}

impl RestClient {
    /// Sends a request and returns the response body, or `None` if the
    /// response has one of the `tolerated` statuses.
    async fn send(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
        tolerated: &[StatusCode],
    ) -> Result<Option<Value>, anyhow::Error> {
        let url = format!("{}/v1/{path}", self.base_url);
        let mut request = self.http.request(method.clone(), &url);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request
            .send()
            .await
            .with_context(|| format!("{method} {url}"))?;
        let status = response.status();
        let text = response.text().await?;
        if tolerated.contains(&status) {
            return Ok(None);
        }
        if !status.is_success() {
            bail!("{method} {url} returned {status}: {text}");
        }
        let value = serde_json::from_str(&text).with_context(|| format!("parsing {text}"))?;
        Ok(Some(value))
    }

    /// Polls a long-running operation until it is done.
    async fn wait(&self, mut operation: Value) -> Result<(), anyhow::Error> {
        loop {
            if let Some(error) = operation.get("error") {
                bail!("operation failed: {error}");
            }
            if operation.get("done").and_then(Value::as_bool) == Some(true) {
                return Ok(());
            }
            let name = operation
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| anyhow!("not an operation: {operation}"))?
                .to_string();
            tokio::time::sleep(Duration::from_millis(50)).await;
            operation = self
                .send(Method::GET, &name, None, &[])
                .await?
                .expect("no tolerated statuses");
        }
    }
}

pub async fn run_connect(
    mut cmd: BuiltinCommand,
    state: &mut State,
) -> Result<ControlFlow, anyhow::Error> {
    let name = cmd.args.string("name")?;
    let project = cmd.args.string("project")?;
    let instance = cmd.args.string("instance")?;
    let database = cmd.args.string("database")?;
    let postgres_dialect = match cmd.args.opt_string("dialect").as_deref() {
        None | Some("googlesql") => false,
        Some("postgresql") => true,
        Some(other) => bail!("unknown dialect {}", other.quoted()),
    };
    let recreate = cmd.args.opt_bool("recreate")?.unwrap_or(false);
    cmd.args.done()?;
    cmd.assert_no_input()?;

    let rest = RestClient {
        http: reqwest::Client::new(),
        base_url: format!("http://{}", state.config.spanner_emulator_rest_host),
    };

    // The first request also waits for the emulator to come up: its image has
    // no shell, so the container cannot declare a healthcheck.
    let instances_path = format!("projects/{project}/instances");
    let instance_path = format!("{instances_path}/{instance}");
    let create_instance = json!({
        "instanceId": instance,
        "instance": {
            "config": format!("projects/{project}/instanceConfigs/emulator-config"),
            "displayName": instance,
            "nodeCount": 1,
        },
    });
    let deadline = Instant::now() + state.default_timeout;
    let operation = loop {
        let result = rest
            .send(
                Method::POST,
                &instances_path,
                Some(create_instance.clone()),
                &[StatusCode::CONFLICT],
            )
            .await;
        match result {
            Err(e) if Instant::now() < deadline => {
                println!(">> waiting for the Spanner emulator: {e:#}");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            result => break result.context("creating the Spanner instance")?,
        }
    };
    if let Some(operation) = operation {
        rest.wait(operation).await?;
    }

    let path = format!("{instance_path}/databases/{database}");
    if recreate {
        println!(">> dropping Spanner database {path}");
        rest.send(Method::DELETE, &path, None, &[StatusCode::NOT_FOUND])
            .await
            .context("dropping the Spanner database")?;
    }
    let create_database = if postgres_dialect {
        json!({
            "createStatement": format!("CREATE DATABASE \"{database}\""),
            "databaseDialect": "POSTGRESQL",
        })
    } else {
        json!({ "createStatement": format!("CREATE DATABASE `{database}`") })
    };
    let operation = rest
        .send(
            Method::POST,
            &format!("{instance_path}/databases"),
            Some(create_database),
            &[StatusCode::CONFLICT],
        )
        .await
        .context("creating the Spanner database")?;
    if let Some(operation) = operation {
        println!(">> created Spanner database {path}");
        rest.wait(operation).await?;
    }

    let spanner = Spanner::builder()
        .with_endpoint(format!("http://{}", state.config.spanner_emulator_host))
        .with_credentials(anonymous::Builder::new().build())
        .build()
        .await
        .context("building the Spanner client")?;
    let client = spanner
        .database_client(path.clone())
        .build()
        .await
        .context("connecting to the Spanner database")?;
    state
        .spanner_databases
        .insert(name, SpannerDatabase { rest, path, client });
    Ok(ControlFlow::Continue)
}

/// Applies the input lines, one statement per line, as one schema update and
/// waits for it to complete.
pub async fn run_ddl(mut cmd: BuiltinCommand, state: &State) -> Result<ControlFlow, anyhow::Error> {
    let name = cmd.args.string("name")?;
    cmd.args.done()?;
    let db = database(state, &name)?;
    for statement in &cmd.input {
        println!(">> {statement}");
    }
    let operation = db
        .rest
        .send(
            Method::PATCH,
            &format!("{}/ddl", db.path),
            Some(json!({ "statements": cmd.input })),
            &[],
        )
        .await?
        .expect("no tolerated statuses");
    db.rest
        .wait(operation)
        .await
        .context("applying Spanner DDL")?;
    Ok(ControlFlow::Continue)
}

/// Runs the input lines, one DML statement per line, in one read-write
/// transaction. `repeat=N` runs the block as N transactions in sequence,
/// sleeping `interval` between them.
pub async fn run_execute(
    mut cmd: BuiltinCommand,
    state: &State,
) -> Result<ControlFlow, anyhow::Error> {
    let name = cmd.args.string("name")?;
    let repeat = cmd.args.opt_parse::<usize>("repeat")?.unwrap_or(1);
    let interval = cmd
        .args
        .opt_string("interval")
        .map(|s| humantime::parse_duration(&s))
        .transpose()?
        .unwrap_or(Duration::ZERO);
    cmd.args.done()?;
    let db = database(state, &name)?;

    let mut batch = BatchDml::builder();
    for statement in &cmd.input {
        println!(">> {statement}");
        batch = batch.add_statement(Statement::builder(statement.clone()).build());
    }
    let batch = batch.build();
    for i in 0..repeat {
        if i > 0 {
            tokio::time::sleep(interval).await;
        }
        let client = db.client.clone();
        let batch = batch.clone();
        // The transaction runner's future is not `Send` for every lifetime,
        // which testdrive's action futures must be, so it runs on a blocking
        // thread instead of inline.
        let result = mz_ore::task::spawn_blocking(
            || "spanner-execute",
            move || {
                Handle::current().block_on(async move {
                    client
                        .read_write_transaction()
                        .build()
                        .run(|tx: ReadWriteTransaction| {
                            let batch = batch.clone();
                            async move {
                                tx.execute_batch_update(batch).await?;
                                Ok::<_, google_cloud_spanner::Error>(())
                            }
                        })
                        .await
                        .map(|result| result.commit_timestamp())
                })
            },
        )
        .await
        .with_context(|| format!("executing Spanner transaction {} of {repeat}", i + 1))?;
        if repeat == 1 {
            if let Some(ts) = result {
                println!(">> committed at {}.{:09}", ts.seconds(), ts.nanos());
            }
        }
    }
    if repeat > 1 {
        println!(">> committed {repeat} transactions");
    }
    Ok(ControlFlow::Continue)
}

fn database<'a>(state: &'a State, name: &str) -> Result<&'a SpannerDatabase, anyhow::Error> {
    state
        .spanner_databases
        .get(name)
        .ok_or_else(|| anyhow!("Spanner connection {} not found", name.quoted()))
}
