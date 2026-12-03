// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! What Materialize guarantees around every Source SDK connector: a panic in connector code fails
//! the call instead of the process, `check_address` applies the network policy, and values crafted
//! by a hostile upstream fail conversion instead of crashing.
//!
//! NOTE: These tests install Materialize's panic handler, which aborts the process on a panic that
//! nothing catches. They live in a test binary of their own so that they abort only it.

use async_trait::async_trait;
use mz_dyncfg::{ConfigSet, ConfigUpdates};
use mz_secrets::{InMemorySecretsController, SecretsController};
use mz_source_sdk::catalog::Discovery;
use mz_source_sdk::config::Config;
use mz_source_sdk::types::{DataType, Date, Interval, Time, Timestamp, Value};
use mz_source_sdk::{
    Capabilities, ConnectorContext, ConnectorError, ConnectorInfo, ErrorKind, Offset, OpenRequest,
    SnapshotMode, SourceConnector, SourceReader,
};
use mz_storage_types::configuration::StorageConfiguration;
use mz_storage_types::connections::ConnectionContext;
use mz_storage_types::connections::sdk::{SdkContext, catch_connector_panic};
use mz_storage_types::dyncfgs::{ENFORCE_EXTERNAL_ADDRESSES, all_dyncfgs};
use mz_storage_types::sources::sdk::type_mapping::{OutputColumn, scalar_type};

struct Panicking(ConnectorInfo);

impl Panicking {
    fn new() -> Self {
        Panicking(ConnectorInfo {
            name: "panicking".into(),
            version: "1".into(),
            description: String::new(),
            capabilities: Capabilities {
                snapshot: SnapshotMode::ExactAt,
                read_only_safe: true,
                prefers_single_replica: true,
            },
            connection_options: vec![],
            source_options: vec![],
            table_options: vec![],
        })
    }
}

#[async_trait]
impl SourceConnector for Panicking {
    fn info(&self) -> &ConnectorInfo {
        &self.0
    }

    async fn check_connection(
        &self,
        _: &dyn ConnectorContext,
        _: &Config,
    ) -> Result<(), ConnectorError> {
        tokio::task::yield_now().await;
        panic!("check_connection panicked");
    }

    async fn discover(
        &self,
        _: &dyn ConnectorContext,
        _: &Config,
        _: &Config,
    ) -> Result<Discovery, ConnectorError> {
        unimplemented!()
    }

    async fn upstream_frontier(
        &self,
        _: &dyn ConnectorContext,
        _: &Config,
        _: &Config,
    ) -> Result<Offset, ConnectorError> {
        unimplemented!()
    }

    async fn open(&self, _: OpenRequest) -> Result<Box<dyn SourceReader>, ConnectorError> {
        unimplemented!()
    }
}

fn context(enforce_external_addresses: bool) -> SdkContext {
    let secrets = InMemorySecretsController::new();
    let config_set = all_dyncfgs(ConfigSet::default());
    let mut updates = ConfigUpdates::default();
    updates.add(&ENFORCE_EXTERNAL_ADDRESSES, enforce_external_addresses);
    updates.apply(&config_set);
    let configuration =
        StorageConfiguration::new(ConnectionContext::for_tests(secrets.reader()), config_set);
    SdkContext::new(&configuration)
}

#[mz_ore::test(tokio::test)]
async fn connector_panics_fail_only_the_call() {
    mz_ore::panic::install_enhanced_handler();
    let connector = Panicking::new();
    let cx = context(true);

    let error = catch_connector_panic(&connector, connector.check_connection(&cx, &Config::new()))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Internal);
    assert_eq!(
        error.message(),
        "connector panicking 1 panicked: check_connection panicked"
    );

    let task = cx.spawn(
        "panicking",
        Box::pin(async {
            tokio::task::yield_now().await;
            panic!("task panicked");
        }),
    );
    task.await;
}

#[mz_ore::test(tokio::test)]
async fn check_address_applies_the_network_policy() {
    let enforcing = context(true);
    let permissive = context(false);
    // Loopback, private, link-local (the cloud metadata service) and unspecified addresses.
    for host in [
        "localhost",
        "127.0.0.1",
        "10.0.0.1",
        "192.168.1.1",
        "169.254.169.254",
        "0.0.0.0",
    ] {
        let error = enforcing.check_address(host, 80).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Transient, "{host}");
        assert!(
            permissive.check_address(host, 80).await.is_ok(),
            "{host} is allowed without the policy"
        );
    }
    let public = enforcing.check_address("8.8.8.8", 443).await.unwrap();
    assert_eq!(public, vec!["8.8.8.8:443".parse().unwrap()]);
}

#[mz_ore::test]
fn hostile_values_fail_conversion() {
    mz_ore::panic::install_enhanced_handler();
    let numeric = DataType::Numeric {
        precision: Some(38),
        scale: Some(9),
    };
    let cases = [
        (DataType::Jsonb, Value::Jsonb("[".repeat(100_000))),
        (
            DataType::Jsonb,
            Value::Jsonb(format!("{}1{}", "[".repeat(10_000), "]".repeat(10_000))),
        ),
        (
            DataType::Numeric {
                precision: None,
                scale: None,
            },
            Value::Numeric("9".repeat(100_000)),
        ),
        (numeric.clone(), Value::Numeric("1e999999999".into())),
        (numeric.clone(), Value::Numeric("-1e-999999999999".into())),
        (
            numeric,
            Value::Numeric("12345678901234567890123456789012345678901.5".into()),
        ),
        (DataType::Date, Value::Date(Date { days: i32::MAX })),
        (DataType::Date, Value::Date(Date { days: i32::MIN })),
        (DataType::Time, Value::Time(Time { nanos: u64::MAX })),
        (
            DataType::Timestamp,
            Value::Timestamp(Timestamp {
                seconds: i64::MAX,
                nanos: 999_999_999,
            }),
        ),
        (
            DataType::TimestampTz,
            Value::TimestampTz(Timestamp {
                seconds: i64::MIN,
                nanos: 0,
            }),
        ),
        (
            DataType::TimestampTz,
            Value::TimestampTz(Timestamp {
                seconds: 0,
                nanos: u32::MAX,
            }),
        ),
        (DataType::Uuid, Value::Text("not a uuid".into())),
        (
            DataType::Array(Box::new(DataType::Int64)),
            Value::Array(vec![Value::Array(vec![Value::Int64(1)])]),
        ),
    ];
    let convert = |ty: &DataType, value: &Value, as_text: bool| {
        let column = OutputColumn {
            name: "c".into(),
            upstream_index: 0,
            upstream_type: ty.clone(),
            as_text,
            column_type: scalar_type(ty).expect("supported").nullable(true),
        };
        let mut row = mz_repr::Row::default();
        column.push_value(&mut row.packer(), value)
    };
    for (ty, value) in cases {
        let shown = format!("{value:?}");
        let shown = &shown[..shown.len().min(80)];
        assert!(convert(&ty, &value, false).is_err(), "{ty:?} {shown}");
        // `TEXT COLUMNS` ingests some of these, such as wide numerics, as the upstream sent them.
        let _ = convert(&ty, &value, true);
    }
    // Extreme values that Materialize can represent still convert.
    for (ty, value) in [
        (
            DataType::Interval,
            Value::Interval(Interval {
                months: i32::MIN,
                days: i32::MIN,
                micros: i64::MIN,
            }),
        ),
        (DataType::Float64, Value::Float64(f64::NAN)),
        (DataType::Text, Value::Text("\u{10FFFF}".into())),
    ] {
        for as_text in [false, true] {
            convert(&ty, &value, as_text).expect("converts");
        }
    }
}
