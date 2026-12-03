// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The conformance suite passes against a connector written with the Python SDK, through the
//! bridge.
//!
//! The test runs `misc/source-sdk-python/examples/memory_orders.py` with the Python in
//! `MZ_SOURCE_SDK_PYTHON`, which needs the packages in `misc/source-sdk-python/requirements.txt`,
//! and skips if the variable is unset. The example serves the connector and the suite's control
//! service from one process.

use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use async_trait::async_trait;
use mz_source_grpc::CONNECTOR;
use mz_source_grpc::proto::conformance_upstream_client::ConformanceUpstreamClient;
use mz_source_grpc::proto::{self, mutation};
use mz_source_sdk::catalog::{Column, TableDesc, TableRef};
use mz_source_sdk::config::{Config, ConfigValue};
use mz_source_sdk::reader::ChangeKind;
use mz_source_sdk::testkit::conformance::{self, Outcome};
use mz_source_sdk::testkit::{Mutation, Upstream, UpstreamError};
use mz_source_sdk::types::Row;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tonic::transport::Channel;
use tonic::{Code, Status};

/// How long the example may take to start serving.
const STARTUP: Duration = Duration::from_secs(60);

/// The example's upstream, changed and read through its control service.
struct RemoteUpstream(ConformanceUpstreamClient<Channel>);

fn upstream_error(status: Status) -> UpstreamError {
    match status.code() {
        Code::Unimplemented => UpstreamError::Unsupported,
        _ => UpstreamError::Failed(format!("{}: {}", status.code(), status.message())),
    }
}

fn failed(status: Status) -> String {
    upstream_error(status).to_string()
}

fn transaction(txn: &[Mutation]) -> proto::Transaction {
    let mutations = txn
        .iter()
        .map(|m| proto::Mutation {
            table: Some((&m.table).into()),
            kind: Some(match &m.kind {
                ChangeKind::Upsert(row) => mutation::Kind::Upsert(row.into()),
                ChangeKind::Delete(key) => mutation::Kind::Delete(key.into()),
                ChangeKind::Insert(row) => mutation::Kind::Insert(row.into()),
                ChangeKind::Retract(row) => mutation::Kind::Retract(row.into()),
            }),
        })
        .collect();
    proto::Transaction { mutations }
}

#[async_trait]
impl Upstream for RemoteUpstream {
    async fn apply(&mut self, txn: &[Mutation]) -> Result<(), String> {
        let request = proto::ApplyRequest {
            transaction: Some(transaction(txn)),
        };
        self.0.apply(request).await.map_err(failed)?;
        Ok(())
    }

    async fn read_table(&mut self, table: &TableDesc) -> Result<Vec<Row>, String> {
        let request = proto::ReadTableRequest {
            table: Some(table.into()),
        };
        let response = self.0.read_table(request).await.map_err(failed)?;
        proto::rows(response.into_inner().rows).map_err(|e| e.to_string())
    }

    async fn apply_tied(&mut self, txns: &[Vec<Mutation>]) -> Result<(), UpstreamError> {
        let request = proto::ApplyTiedRequest {
            transactions: txns.iter().map(|txn| transaction(txn)).collect(),
        };
        self.0.apply_tied(request).await.map_err(upstream_error)?;
        Ok(())
    }

    async fn add_column(&mut self, table: &TableRef, column: &Column) -> Result<(), UpstreamError> {
        let request = proto::AddColumnRequest {
            table: Some(table.into()),
            column: Some(column.into()),
        };
        self.0.add_column(request).await.map_err(upstream_error)?;
        Ok(())
    }

    async fn drop_column(&mut self, table: &TableRef, column: &str) -> Result<(), UpstreamError> {
        let request = proto::DropColumnRequest {
            table: Some(table.into()),
            column: column.into(),
        };
        self.0.drop_column(request).await.map_err(upstream_error)?;
        Ok(())
    }

    async fn drop_table(&mut self, table: &TableRef) -> Result<(), UpstreamError> {
        let request = proto::DropTableRequest {
            table: Some(table.into()),
        };
        self.0.drop_table(request).await.map_err(upstream_error)?;
        Ok(())
    }

    async fn fail_reads(&mut self, reads: usize) -> Result<(), UpstreamError> {
        let request = proto::FailReadsRequest {
            reads: u64::try_from(reads).expect("fits"),
        };
        self.0.fail_reads(request).await.map_err(upstream_error)?;
        Ok(())
    }
}

#[tokio::test] // allow(test-attribute)
async fn python_example_passes_through_the_bridge() {
    let Some(python) = std::env::var_os("MZ_SOURCE_SDK_PYTHON") else {
        println!(
            "skipping: set MZ_SOURCE_SDK_PYTHON to a Python with the packages in \
             misc/source-sdk-python/requirements.txt"
        );
        return;
    };
    let sdk = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../misc/source-sdk-python");
    let generated = Command::new(&python)
        .arg("generate.py")
        .current_dir(&sdk)
        .status()
        .await
        .expect("run generate.py");
    assert!(generated.success(), "generate.py failed: {generated}");

    let mut example = Command::new(&python)
        .args(["examples/memory_orders.py", "--port", "0"])
        .current_dir(&sdk)
        .env("PYTHONPATH", &sdk)
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("start the example");
    let mut stdout = BufReader::new(example.stdout.take().expect("piped")).lines();
    let line = tokio::time::timeout(STARTUP, stdout.next_line())
        .await
        .expect("the example started in time")
        .expect("read the example's output")
        .expect("the example printed its address");
    let addr = line
        .strip_prefix("listening on ")
        .unwrap_or_else(|| panic!("unexpected first line {line:?}"));
    let url = format!("http://{addr}");

    let client = ConformanceUpstreamClient::connect(url.clone())
        .await
        .expect("connect to the control service");
    let mut upstream = RemoteUpstream(client);
    let mut connection = Config::new();
    connection.insert("URL", ConfigValue::Text(url));
    connection.insert("INSECURE", ConfigValue::Bool(true));
    let report = conformance::run_all(&CONNECTOR, &connection, &Config::new(), &mut upstream).await;
    println!("{report}");
    for check in &report.checks {
        assert!(
            matches!(check.outcome, Outcome::Passed),
            "{} did not pass:\n{report}",
            check.check.name()
        );
    }
    drop(stdout);
}
