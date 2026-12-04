// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

// These tests use the standard test attribute because this crate depends on no Materialize crate,
// not even `mz-ore` as a dev-dependency.

use std::time::Duration;

use crate::config::{Config, ConfigValue, Secret};
use crate::error::{ConnectorError, ErrorKind};
use crate::spec::{Capabilities, ConnectorInfo, OptionSpec, OptionType};
use crate::types::{DataType, Value};

fn info(options: Vec<OptionSpec>) -> ConnectorInfo {
    ConnectorInfo {
        name: "test_connector".into(),
        version: "1".into(),
        description: "test".into(),
        capabilities: Capabilities::new()
            .read_only_safe()
            .prefers_single_replica(),
        connection_options: options,
        source_options: vec![],
    }
}

#[test] // allow(test-attribute)
fn validate_accepts_well_formed_info() {
    let options = vec![
        OptionSpec::new("PROJECT", OptionType::Text, "project").required(),
        OptionSpec::new("EMULATOR HOST", OptionType::Text, "emulator").unsafe_only(),
        OptionSpec::new("HEARTBEAT INTERVAL", OptionType::Duration, "heartbeat")
            .default(ConfigValue::Duration(Duration::from_secs(1))),
    ];
    assert_eq!(info(options).validate(), Ok(()));
}

#[test] // allow(test-attribute)
fn validate_rejects_bad_names() {
    for name in ["Spanner", "1spanner", "sql-server", ""] {
        let mut info = info(vec![]);
        info.name = name.into();
        assert!(info.validate().is_err(), "connector name {name:?} accepted");
    }
    for name in [
        "emulator host",
        "EMULATOR  HOST",
        "EMULATOR HOST ",
        "EMULATOR-HOST",
        "",
    ] {
        let options = vec![OptionSpec::new(name, OptionType::Text, "")];
        assert!(
            info(options).validate().is_err(),
            "option name {name:?} accepted"
        );
    }
}

#[test] // allow(test-attribute)
fn validate_rejects_inconsistent_options() {
    let duplicate = vec![
        OptionSpec::new("PROJECT", OptionType::Text, ""),
        OptionSpec::new("PROJECT", OptionType::Text, ""),
    ];
    let required_with_default = vec![
        OptionSpec::new("RETRIES", OptionType::Int, "")
            .required()
            .default(ConfigValue::Int(1)),
    ];
    let wrong_default_type = vec![
        OptionSpec::new("RETRIES", OptionType::Int, "").default(ConfigValue::Text("1".into())),
    ];
    let secret_default = vec![
        OptionSpec::new("KEY", OptionType::Secret, "")
            .default(ConfigValue::Secret(Secret::new(vec![1]))),
    ];
    for options in [
        duplicate,
        required_with_default,
        wrong_default_type,
        secret_default,
    ] {
        assert!(info(options).validate().is_err());
    }
}

#[test] // allow(test-attribute)
fn validate_rejects_names_materialize_interprets() {
    for name in ["DETAILS", "TEXT COLUMNS", "EXCLUDE COLUMNS"] {
        let options = vec![OptionSpec::new(name, OptionType::Text, "")];
        let error = info(options).validate().unwrap_err();
        assert!(error.contains("reserved"), "{name}: {error}");
    }
}

#[test] // allow(test-attribute)
fn validate_keeps_endpoint_options_unsafe_only() {
    for name in ["HOST", "EMULATOR HOST", "URL", "BOOTSTRAP SERVERS", "PORT"] {
        let options = vec![OptionSpec::new(name, OptionType::Text, "")];
        let error = info(options).validate().unwrap_err();
        assert!(
            error.contains("names a network endpoint"),
            "{name}: {error}"
        );
        let options = vec![OptionSpec::new(name, OptionType::Text, "").unsafe_only()];
        assert_eq!(info(options).validate(), Ok(()), "{name}");
    }
    // Whole words decide, so a name that merely contains one is no endpoint.
    let options = vec![OptionSpec::new("GHOST TABLES", OptionType::Bool, "")];
    assert_eq!(info(options).validate(), Ok(()));
}

#[test] // allow(test-attribute)
fn admits_matches_values_to_types() {
    let int_array = DataType::Array(Box::new(DataType::Int64));
    assert!(int_array.admits(&Value::Array(vec![Value::Int64(1), Value::Null])));
    assert!(!int_array.admits(&Value::Array(vec![Value::Text("1".into())])));
    assert!(!int_array.admits(&Value::Int64(1)));

    let unsupported = DataType::Unsupported {
        upstream_type: "PROTO".into(),
    };
    assert!(unsupported.admits(&Value::Text("x".into())));
    assert!(!unsupported.admits(&Value::Bytes(vec![])));

    assert!(DataType::Bool.admits(&Value::Null));
    assert!(
        !DataType::Timestamp.admits(&Value::TimestampTz(crate::types::Timestamp {
            seconds: 0,
            nanos: 0,
        }))
    );
}

#[test] // allow(test-attribute)
fn config_getters_report_the_option() {
    let mut config = Config::new();
    config.insert("PROJECT", ConfigValue::Text("p".into()));
    config.insert("KEY", ConfigValue::Secret(Secret::new(b"hunter2".to_vec())));

    assert_eq!(config.get::<&str>("PROJECT").unwrap(), "p");
    assert_eq!(config.get_opt::<&str>("INSTANCE").unwrap(), None);

    let missing = config.get::<&str>("INSTANCE").unwrap_err();
    assert_eq!(missing.message(), "option INSTANCE is not set");
    assert_eq!(missing.kind(), ErrorKind::Internal);
    let wrong_type = config.get::<i64>("PROJECT").unwrap_err();
    assert_eq!(
        wrong_type.message(),
        "option PROJECT has type text, expected integer"
    );
    assert_eq!(wrong_type.kind(), ErrorKind::Internal);

    let secret = config.get::<&Secret>("KEY").unwrap();
    assert_eq!(secret.expose_str().unwrap(), "hunter2");
    assert!(!format!("{config:?}").contains("hunter2"));

    let binary = Secret::new(vec![0xff]).expose_str().unwrap_err();
    assert_eq!(binary.kind(), ErrorKind::Transient);
    assert!(binary.hint().is_some_and(|h| h.contains("ALTER SECRET")));
}

#[test] // allow(test-attribute)
fn errors_explain_themselves_with_detail_and_new_causes() {
    let io = std::io::Error::other("connection reset");
    let bare = ConnectorError::transient("cannot connect");
    assert_eq!(bare.explanation(), None);
    assert_eq!(format!("{bare:#}"), "cannot connect");

    let error = ConnectorError::transient("cannot connect")
        .with_detail("tried 3 times")
        .with_hint("Check the firewall.")
        .with_cause(io);
    assert_eq!(error.to_string(), "cannot connect");
    assert_eq!(
        error.explanation().as_deref(),
        Some("tried 3 times: connection reset")
    );
    assert_eq!(
        format!("{error:#}"),
        "cannot connect: tried 3 times: connection reset (hint: Check the firewall.)"
    );

    // A message built from the cause does not repeat it.
    let io = std::io::Error::other("connection reset");
    let repeated = ConnectorError::transient(format!("cannot connect: {io}")).with_cause(io);
    assert_eq!(repeated.explanation(), None);
}
