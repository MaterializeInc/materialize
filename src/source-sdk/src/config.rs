// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Option values as a connector receives them.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use crate::error::ConnectorError;

/// The options of one scope (connection, source or table), keyed by option name.
///
/// Materialize builds it from a statement and the connector's
/// [`OptionSpec`](crate::OptionSpec)s: every value has its spec's type, defaults are applied,
/// required options are present, and secrets and connections are resolved. The getters still
/// return errors instead of panicking, so a mismatch between a connector's spec and its own
/// getters surfaces as an [internal](crate::ErrorKind::Internal) error that names the option.
#[derive(Clone, Debug, Default)]
pub struct Config {
    values: BTreeMap<String, ConfigValue>,
}

impl Config {
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets option `name`, replacing any previous value.
    pub fn insert(&mut self, name: impl Into<String>, value: ConfigValue) {
        self.values.insert(name.into(), value);
    }

    /// Returns the value of a required option, or of an option with a default.
    pub fn get<'a, T: FromConfigValue<'a>>(&'a self, name: &str) -> Result<T, ConnectorError> {
        self.get_opt(name)?
            .ok_or_else(|| ConnectorError::internal(format!("option {name} is not set")))
    }

    /// Returns the value of an option that may be unset.
    pub fn get_opt<'a, T: FromConfigValue<'a>>(
        &'a self,
        name: &str,
    ) -> Result<Option<T>, ConnectorError> {
        let Some(value) = self.values.get(name) else {
            return Ok(None);
        };
        T::from_config_value(value).map(Some).ok_or_else(|| {
            ConnectorError::internal(format!(
                "option {name} has type {}, expected {}",
                value.type_name(),
                T::EXPECTED,
            ))
        })
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &ConfigValue)> {
        self.values
            .iter()
            .map(|(name, value)| (name.as_str(), value))
    }
}

/// The value of one option.
#[derive(Clone, Debug, PartialEq)]
pub enum ConfigValue {
    Text(String),
    Int(i64),
    Bool(bool),
    Duration(Duration),
    Secret(Secret),
    Connection(ResolvedConnection),
}

impl ConfigValue {
    /// A short name for the value's type, for error messages.
    pub fn type_name(&self) -> &'static str {
        match self {
            ConfigValue::Text(_) => "text",
            ConfigValue::Int(_) => "integer",
            ConfigValue::Bool(_) => "boolean",
            ConfigValue::Duration(_) => "duration",
            ConfigValue::Secret(_) => "secret",
            ConfigValue::Connection(_) => "connection",
        }
    }
}

/// The contents of a Materialize secret.
///
/// `Debug` prints a placeholder and there is no `Display`, so formatting cannot leak a secret into
/// logs or error messages.
#[derive(Clone, PartialEq)]
pub struct Secret(Vec<u8>);

impl Secret {
    pub fn new(bytes: Vec<u8>) -> Self {
        Secret(bytes)
    }

    pub fn expose(&self) -> &[u8] {
        &self.0
    }

    /// Returns the secret as text, or a transient error if it is not valid UTF-8, which the user
    /// can fix with `ALTER SECRET`.
    pub fn expose_str(&self) -> Result<&str, ConnectorError> {
        std::str::from_utf8(&self.0).map_err(|_| {
            ConnectorError::transient("secret is not valid UTF-8")
                .with_hint("Store the secret as UTF-8 text with ALTER SECRET.")
        })
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(<redacted>)")
    }
}

/// Another Materialize connection that an option refers to, with its secrets resolved.
#[derive(Clone, Debug, PartialEq)]
pub enum ResolvedConnection {
    Gcp(GcpConnection),
}

/// A `CREATE CONNECTION ... TO GCP` connection.
#[derive(Clone, Debug, PartialEq)]
pub struct GcpConnection {
    /// A service account key in Google's JSON key format.
    pub service_account_key: Secret,
}

/// A Rust type that an option value can be read as.
pub trait FromConfigValue<'a>: Sized {
    /// The option type named in errors.
    const EXPECTED: &'static str;

    /// Returns `None` if `value` has a different type.
    fn from_config_value(value: &'a ConfigValue) -> Option<Self>;
}

impl<'a> FromConfigValue<'a> for &'a str {
    const EXPECTED: &'static str = "text";
    fn from_config_value(value: &'a ConfigValue) -> Option<Self> {
        match value {
            ConfigValue::Text(text) => Some(text),
            _ => None,
        }
    }
}

impl<'a> FromConfigValue<'a> for i64 {
    const EXPECTED: &'static str = "integer";
    fn from_config_value(value: &'a ConfigValue) -> Option<Self> {
        match value {
            ConfigValue::Int(int) => Some(*int),
            _ => None,
        }
    }
}

impl<'a> FromConfigValue<'a> for bool {
    const EXPECTED: &'static str = "boolean";
    fn from_config_value(value: &'a ConfigValue) -> Option<Self> {
        match value {
            ConfigValue::Bool(b) => Some(*b),
            _ => None,
        }
    }
}

impl<'a> FromConfigValue<'a> for Duration {
    const EXPECTED: &'static str = "duration";
    fn from_config_value(value: &'a ConfigValue) -> Option<Self> {
        match value {
            ConfigValue::Duration(duration) => Some(*duration),
            _ => None,
        }
    }
}

impl<'a> FromConfigValue<'a> for &'a Secret {
    const EXPECTED: &'static str = "secret";
    fn from_config_value(value: &'a ConfigValue) -> Option<Self> {
        match value {
            ConfigValue::Secret(secret) => Some(secret),
            _ => None,
        }
    }
}

impl<'a> FromConfigValue<'a> for &'a ResolvedConnection {
    const EXPECTED: &'static str = "connection";
    fn from_config_value(value: &'a ConfigValue) -> Option<Self> {
        match value {
            ConfigValue::Connection(connection) => Some(connection),
            _ => None,
        }
    }
}
