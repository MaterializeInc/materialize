// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Options as planning resolves them.

use crate::config::{Config, ConfigValue, Secret};
use crate::connector::SourceConnector;
use crate::spec::{OptionScope, OptionSpec, OptionType};

/// Resolves `config` against `connector`'s option specs for `scope` the way planning resolves a
/// statement's options: it rejects options the specs do not declare, values of another type and
/// missing required options, applies defaults, and runs
/// [`SourceConnector::validate_config`] with every secret empty.
pub fn resolve_config(
    connector: &dyn SourceConnector,
    scope: OptionScope,
    config: &Config,
) -> Result<Config, String> {
    let info = connector.info();
    let specs = info.options(scope);
    let noun = match scope {
        OptionScope::Connection => "connections",
        OptionScope::Source => "sources",
        OptionScope::Table => "tables",
    };
    for (name, value) in config.iter() {
        let Some(spec) = specs.iter().find(|s| s.name == name) else {
            let known: Vec<&str> = specs.iter().map(|s| s.name.as_str()).collect();
            return Err(format!(
                "{} {noun} do not support option {name}, only: {}",
                info.name,
                known.join(", ")
            ));
        };
        let admitted = match (spec.ty, value) {
            (OptionType::Connection(_), _) => {
                return Err(format!(
                    "connection-typed option {name} is not supported in v1"
                ));
            }
            (OptionType::Text, ConfigValue::Text(_))
            | (OptionType::Int, ConfigValue::Int(_))
            | (OptionType::Bool, ConfigValue::Bool(_))
            | (OptionType::Duration, ConfigValue::Duration(_))
            | (OptionType::Secret, ConfigValue::Secret(_)) => true,
            _ => false,
        };
        if !admitted {
            return Err(format!(
                "option {name} is a {}, but its spec declares {:?}",
                value.type_name(),
                spec.ty
            ));
        }
    }
    let set = |name: &str| config.iter().any(|(n, _)| n == name);
    let missing: Vec<&str> = specs
        .iter()
        .filter(|s| s.required && !set(&s.name))
        .map(|s| s.name.as_str())
        .collect();
    if !missing.is_empty() {
        return Err(format!(
            "{} {noun} require option{} {}",
            info.name,
            if missing.len() == 1 { "" } else { "s" },
            missing.join(", ")
        ));
    }
    let resolved = with_defaults(specs, config.clone());
    let mut planning = Config::new();
    for (name, value) in resolved.iter() {
        let value = match value {
            ConfigValue::Secret(_) => ConfigValue::Secret(Secret::new(vec![])),
            value => value.clone(),
        };
        planning.insert(name, value);
    }
    connector
        .validate_config(scope, &planning)
        .map_err(|e| format!("validate_config rejected the {noun} options: {e}"))?;
    Ok(resolved)
}

/// `config` with the default of every option in `specs` that it leaves unset.
pub(crate) fn with_defaults(specs: &[OptionSpec], mut config: Config) -> Config {
    for spec in specs {
        if let Some(default) = &spec.default {
            if !config.iter().any(|(name, _)| name == spec.name) {
                config.insert(spec.name.clone(), default.clone());
            }
        }
    }
    config
}
