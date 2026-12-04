// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The source connectors that Materialize can run.
//!
//! The list is static and explicit so that `environmentd`, which plans sources, and `clusterd`,
//! which renders them, always link the same connectors. A connector cannot be removed while
//! catalog objects use it, because every boot re-plans them. Keep it as a stub that refuses to
//! open instead.

use std::collections::BTreeSet;

use mz_source_sdk::SourceConnector;
use mz_sql_parser::ast::{BUILTIN_CONNECTION_TYPE_KEYWORDS, Ident};

static CONNECTORS: &[&dyn SourceConnector] =
    &[&mz_source_grpc::CONNECTOR, &mz_source_spanner::CONNECTOR];

/// Every connector.
pub fn connectors() -> &'static [&'static dyn SourceConnector] {
    CONNECTORS
}

/// Installs every connector in the [`mz_source_sdk::registry`]. Every binary that plans, validates
/// or runs sources calls it at startup.
pub fn install() {
    mz_source_sdk::registry::install(CONNECTORS);
}

/// Checks the rules every registered connector must follow, beyond
/// [`ConnectorInfo::validate`](mz_source_sdk::ConnectorInfo::validate): unique names, and no name
/// that collides with an existing SQL type keyword.
pub fn validate(connectors: &[&dyn SourceConnector]) -> Result<(), String> {
    let mut names = BTreeSet::new();
    for connector in connectors {
        let info = connector.info();
        info.validate()?;
        if !names.insert(info.name.as_str()) {
            return Err(format!("duplicate connector name {}", info.name));
        }
        let keyword = Ident::new_unchecked(info.name.as_str()).as_keyword();
        if keyword.is_some_and(|keyword| BUILTIN_CONNECTION_TYPE_KEYWORDS.contains(&keyword)) {
            return Err(format!(
                "connector name {} is a reserved keyword",
                info.name
            ));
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
        OptionSpec, SourceReader,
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
            capabilities: Capabilities::new()
                .read_only_safe()
                .prefers_single_replica(),
            connection_options: vec![],
            source_options,
        })
    }

    #[mz_ore::test]
    fn registry_is_valid() {
        validate(connectors()).expect("registered connectors are valid");
        install();
        install();
        for connector in connectors() {
            let name = &connector.info().name;
            assert!(
                mz_source_sdk::registry::connector(name).is_some(),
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

        let ok = fake(
            "gamma",
            vec![
                OptionSpec::new("TOPIC", OptionType::Text, ""),
                OptionSpec::new("GHOST TABLES", OptionType::Bool, ""),
            ],
        );
        validate(&[&a, &ok]).expect("valid");
    }
}
