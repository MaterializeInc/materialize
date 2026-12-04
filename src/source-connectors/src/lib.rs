// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The registry of source connectors that Materialize can run.
//!
//! The list is static and explicit so that `environmentd`, which plans sources, and `clusterd`,
//! which renders them, always link the same connectors. A connector cannot be removed while
//! catalog objects use it, because every boot re-plans them. Keep it as a stub that refuses to
//! open instead.

use std::collections::BTreeSet;

use mz_source_sdk::{OptionScope, SourceConnector};

static CONNECTORS: &[&dyn SourceConnector] =
    &[&mz_source_grpc::CONNECTOR, &mz_source_spanner::CONNECTOR];

/// Every registered connector.
pub fn connectors() -> &'static [&'static dyn SourceConnector] {
    CONNECTORS
}

/// The registered connector named `name`, if any.
pub fn connector(name: &str) -> Option<&'static dyn SourceConnector> {
    CONNECTORS
        .iter()
        .copied()
        .find(|connector| connector.info().name == name)
}

/// SQL keywords that already name a connection or source type. A connector with one of these
/// names would make `CREATE CONNECTION ... TO <name>` ambiguous.
const RESERVED_CONNECTOR_NAMES: &[&str] = &[
    "aws",
    "gcp",
    "kafka",
    "confluent",
    "postgres",
    "ssh",
    "sql",
    "mysql",
    "iceberg",
    "load",
    "webhook",
];

/// Option names that Materialize itself interprets in SDK source statements.
const RESERVED_OPTION_NAMES: &[&str] = &["DETAILS", "TEXT COLUMNS", "EXCLUDE COLUMNS"];

/// Words in an option name that mark it as naming a network endpoint.
///
/// NOTE: Materialize cannot check that a connector passes an endpoint option through
/// `ConnectorContext::check_address`, so a connector that skipped it would let SQL users reach
/// internal addresses, such as a cloud metadata service. Until an option type lets Materialize
/// vet endpoints itself, [`validate`] keeps such options unsafe-only.
const ENDPOINT_WORDS: &[&str] = &[
    "ADDRESS", "BROKER", "BROKERS", "ENDPOINT", "HOST", "HOSTS", "PORT", "SERVER", "SERVERS",
    "URI", "URL",
];

/// Checks the rules every registered connector must follow, beyond
/// [`ConnectorInfo::validate`](mz_source_sdk::ConnectorInfo::validate): unique names, no name that
/// collides with an existing SQL type keyword, no option that shadows one Materialize interprets,
/// no endpoint option outside unsafe mode, and no table options, which planning does not accept
/// yet.
pub fn validate(connectors: &[&dyn SourceConnector]) -> Result<(), String> {
    let mut names = BTreeSet::new();
    for connector in connectors {
        let info = connector.info();
        info.validate()?;
        if !names.insert(info.name.as_str()) {
            return Err(format!("duplicate connector name {}", info.name));
        }
        if RESERVED_CONNECTOR_NAMES.contains(&info.name.as_str()) {
            return Err(format!(
                "connector name {} is a reserved keyword",
                info.name
            ));
        }
        if !info.table_options.is_empty() {
            return Err(format!(
                "connector {} declares table options, which Materialize does not plan yet",
                info.name
            ));
        }
        for scope in [
            OptionScope::Connection,
            OptionScope::Source,
            OptionScope::Table,
        ] {
            for spec in info.options(scope) {
                if RESERVED_OPTION_NAMES.contains(&spec.name.as_str()) {
                    return Err(format!(
                        "connector {} declares reserved {scope:?} option {}",
                        info.name, spec.name
                    ));
                }
                let names_endpoint = spec
                    .name
                    .split(' ')
                    .any(|word| ENDPOINT_WORDS.contains(&word));
                if names_endpoint && !spec.unsafe_only {
                    return Err(format!(
                        "connector {} option {} names a network endpoint, so it must be \
                         unsafe-only until Materialize vets endpoint options",
                        info.name, spec.name
                    ));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use mz_source_sdk::catalog::Discovery;
    use mz_source_sdk::config::Config;
    use mz_source_sdk::spec::OptionType;
    use mz_source_sdk::{
        Capabilities, ConnectorContext, ConnectorError, ConnectorInfo, Offset, OpenRequest,
        OptionSpec, SnapshotMode, SourceReader,
    };

    use super::*;

    struct Fake(ConnectorInfo);

    #[async_trait]
    impl SourceConnector for Fake {
        fn info(&self) -> &ConnectorInfo {
            &self.0
        }
        async fn check_connection(
            &self,
            _: &dyn ConnectorContext,
            _: &Config,
        ) -> Result<(), ConnectorError> {
            Ok(())
        }
        async fn discover(
            &self,
            _: &dyn ConnectorContext,
            _: &Config,
            _: &Config,
        ) -> Result<Discovery, ConnectorError> {
            Ok(Discovery::default())
        }
        async fn upstream_frontier(
            &self,
            _: &dyn ConnectorContext,
            _: &Config,
            _: &Config,
        ) -> Result<Offset, ConnectorError> {
            Ok(Offset(1))
        }
        async fn open(&self, _: OpenRequest) -> Result<Box<dyn SourceReader>, ConnectorError> {
            Err(ConnectorError::definite("not implemented"))
        }
    }

    fn fake(name: &str, source_options: Vec<OptionSpec>) -> Fake {
        Fake(ConnectorInfo {
            name: name.into(),
            version: "0".into(),
            description: String::new(),
            capabilities: Capabilities {
                snapshot: SnapshotMode::ExactAt,
                read_only_safe: true,
                prefers_single_replica: true,
            },
            connection_options: vec![],
            source_options,
            table_options: vec![],
        })
    }

    #[mz_ore::test]
    fn registry_is_valid() {
        validate(connectors()).expect("registered connectors are valid");
        for connector in connectors() {
            let name = &connector.info().name;
            assert!(
                super::connector(name).is_some(),
                "lookup by name finds {name}"
            );
        }
    }

    #[mz_ore::test]
    fn rejects_invalid_registries() {
        let a = fake("alpha", vec![]);
        let b = fake("alpha", vec![]);
        assert!(validate(&[&a, &b]).unwrap_err().contains("duplicate"));

        let kafka = fake("kafka", vec![]);
        assert!(
            validate(&[&kafka])
                .unwrap_err()
                .contains("reserved keyword")
        );

        let details = fake(
            "beta",
            vec![OptionSpec::new("TEXT COLUMNS", OptionType::Text, "")],
        );
        assert!(
            validate(&[&details])
                .unwrap_err()
                .contains("reserved Source option")
        );

        for name in ["HOST", "EMULATOR HOST", "URL", "BOOTSTRAP SERVERS", "PORT"] {
            let endpoint = fake("delta", vec![OptionSpec::new(name, OptionType::Text, "")]);
            assert!(
                validate(&[&endpoint])
                    .unwrap_err()
                    .contains("names a network endpoint"),
                "{name}"
            );
            let test_only = fake(
                "delta",
                vec![OptionSpec::new(name, OptionType::Text, "").unsafe_only()],
            );
            validate(&[&test_only]).expect("unsafe-only endpoint options are valid");
        }

        let ok = fake(
            "gamma",
            vec![
                OptionSpec::new("TOPIC", OptionType::Text, ""),
                OptionSpec::new("GHOST TABLES", OptionType::Bool, ""),
            ],
        );
        validate(&[&a, &ok]).expect("valid");

        let mut table = fake("epsilon", vec![]);
        table.0.table_options = vec![OptionSpec::new("TOPIC", OptionType::Text, "")];
        assert!(
            validate(&[&table])
                .unwrap_err()
                .contains("declares table options")
        );
    }
}
