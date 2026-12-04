// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! A connector's static description: name, capabilities and options.

use std::collections::BTreeSet;

use crate::config::ConfigValue;

/// Option names that Materialize itself interprets in source statements.
const RESERVED_OPTION_NAMES: &[&str] = &["DETAILS", "TEXT COLUMNS", "EXCLUDE COLUMNS"];

/// Words in an option name that mark it as naming a network endpoint.
///
/// NOTE: Materialize cannot check that a connector passes an endpoint option through
/// `ConnectorContext::check_address`, so a connector that skipped it would let SQL users reach
/// internal addresses, such as a cloud metadata service. Until an option type lets Materialize
/// vet endpoints itself, [`ConnectorInfo::validate`] keeps such options unsafe-only.
const ENDPOINT_WORDS: &[&str] = &[
    "ADDRESS", "BROKER", "BROKERS", "ENDPOINT", "HOST", "HOSTS", "PORT", "SERVER", "SERVERS",
    "URI", "URL",
];

/// What Materialize needs to know about a connector before calling it.
#[derive(Clone, Debug)]
pub struct ConnectorInfo {
    /// The name used in SQL, as in `CREATE CONNECTION c TO <name>`, and reported as the source
    /// type. Lowercase ASCII letters, digits and underscores, starting with a letter.
    pub name: String,
    /// Reported in errors and logs.
    pub version: String,
    /// One line for documentation.
    pub description: String,
    pub capabilities: Capabilities,
    /// Options of `CREATE CONNECTION ... TO <name> (...)`.
    pub connection_options: Vec<OptionSpec>,
    /// Options of `CREATE SOURCE ... FROM <name> CONNECTION c (...)`.
    pub source_options: Vec<OptionSpec>,
}

impl ConnectorInfo {
    pub fn options(&self, scope: OptionScope) -> &[OptionSpec] {
        match scope {
            OptionScope::Connection => &self.connection_options,
            OptionScope::Source => &self.source_options,
        }
    }

    /// Checks that the description is well formed: valid and unique names, no option name that
    /// Materialize interprets itself, consistent defaults, and no endpoint option outside unsafe
    /// mode. The conformance suite and a test of the connector list in `mz-source-connectors` run
    /// it.
    pub fn validate(&self) -> Result<(), String> {
        if !is_connector_name(&self.name) {
            return Err(format!("invalid connector name {:?}", self.name));
        }
        for scope in [OptionScope::Connection, OptionScope::Source] {
            let mut names = BTreeSet::new();
            for spec in self.options(scope) {
                let name = &spec.name;
                if !is_option_name(name) {
                    return Err(format!("invalid option name {name:?}"));
                }
                if !names.insert(name.as_str()) {
                    return Err(format!("duplicate {scope:?} option {name}"));
                }
                if RESERVED_OPTION_NAMES.contains(&name.as_str()) {
                    return Err(format!(
                        "{scope:?} option {name} is reserved for Materialize"
                    ));
                }
                let names_endpoint = name.split(' ').any(|word| ENDPOINT_WORDS.contains(&word));
                if names_endpoint && !spec.unsafe_only {
                    return Err(format!(
                        "option {name} names a network endpoint, so it must be unsafe-only until \
                         Materialize vets endpoint options"
                    ));
                }
                if spec.required && spec.default.is_some() {
                    return Err(format!("required option {name} has a default"));
                }
                if let Some(default) = &spec.default {
                    if !spec.ty.admits_default(default) {
                        return Err(format!("option {name} has a default of the wrong type"));
                    }
                }
            }
        }
        Ok(())
    }
}

fn is_connector_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

fn is_option_name(name: &str) -> bool {
    name.split(' ').all(|word| {
        let mut chars = word.chars();
        chars.next().is_some_and(|c| c.is_ascii_uppercase())
            && chars.all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
    })
}

/// Static properties that change how Materialize drives a connector, built with
/// [`Capabilities::new`] and its setters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Capabilities {
    /// Whether the reader leaves the upstream unchanged, so Materialize may run it in read-only
    /// mode during a zero-downtime upgrade. A connector whose `open` or `committed` changes
    /// upstream state, for example by creating a replication slot, must leave this false.
    pub read_only_safe: bool,
    /// Whether Materialize should run the source on one replica of a multi-replica cluster, for
    /// example because concurrent readers would compete for an upstream resource. Otherwise every
    /// replica runs a reader.
    pub prefers_single_replica: bool,
}

impl Capabilities {
    /// Every property false.
    pub fn new() -> Self {
        Self::default()
    }

    pub fn read_only_safe(mut self) -> Self {
        self.read_only_safe = true;
        self
    }

    pub fn prefers_single_replica(mut self) -> Self {
        self.prefers_single_replica = true;
        self
    }
}

/// The statement an option belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum OptionScope {
    Connection,
    Source,
}

/// One option a connector accepts in SQL.
///
/// Materialize validates statements against these specs, applies defaults, resolves secrets, and
/// redacts values in logs. Stored statements are re-planned against the current
/// specs at every boot, so an option may only be added as optional or with a default, and an
/// existing option may never be removed or change type.
#[derive(Clone, Debug)]
pub struct OptionSpec {
    /// Uppercase words separated by single spaces, for example `EMULATOR HOST`.
    pub name: String,
    pub ty: OptionType,
    /// Whether every statement must set the option.
    pub required: bool,
    pub default: Option<ConfigValue>,
    /// Whether `ALTER CONNECTION` or `ALTER SOURCE` may change the option.
    pub alterable: bool,
    /// Whether the option is only accepted in unsafe mode, for test settings such as an emulator
    /// endpoint.
    pub unsafe_only: bool,
    /// User-facing description, used in documentation and errors.
    pub description: String,
}

impl OptionSpec {
    /// An optional, unalterable option with no default.
    pub fn new(name: impl Into<String>, ty: OptionType, description: impl Into<String>) -> Self {
        OptionSpec {
            name: name.into(),
            ty,
            required: false,
            default: None,
            alterable: false,
            unsafe_only: false,
            description: description.into(),
        }
    }

    pub fn required(mut self) -> Self {
        self.required = true;
        self
    }

    pub fn default(mut self, value: ConfigValue) -> Self {
        self.default = Some(value);
        self
    }

    pub fn alterable(mut self) -> Self {
        self.alterable = true;
        self
    }

    pub fn unsafe_only(mut self) -> Self {
        self.unsafe_only = true;
        self
    }
}

/// The type of an option's value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum OptionType {
    Text,
    Int,
    Bool,
    /// Written as an interval string, for example `'10s'`.
    Duration,
    /// A reference to a Materialize secret, written `SECRET name`. Literals are rejected.
    Secret,
}

impl OptionType {
    fn admits_default(&self, value: &ConfigValue) -> bool {
        matches!(
            (self, value),
            (OptionType::Text, ConfigValue::Text(_))
                | (OptionType::Int, ConfigValue::Int(_))
                | (OptionType::Bool, ConfigValue::Bool(_))
                | (OptionType::Duration, ConfigValue::Duration(_))
        )
    }
}
