// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Planning for connectors from the [`mz_source_sdk::registry`].
//!
//! The parser cannot know a connector's options, so it accepts any option name and value. This
//! module checks them against the connector's [`OptionSpec`]s.

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use itertools::Itertools;
use mz_ore::error::ErrorExt;
use mz_repr::SqlScalarType;
use mz_repr::adt::interval::Interval;
use mz_source_sdk::config::{Config, ConfigValue, Secret};
use mz_source_sdk::registry;
use mz_source_sdk::spec::OptionType;
use mz_source_sdk::{ConnectorError, OptionScope, OptionSpec, SourceConnector};
use mz_sql_parser::ast::{SdkOption, SdkOptionName, Value, WithOptionValue};
use mz_storage_types::connections::sdk::{SdkOptionValue, SdkOptions};

use crate::catalog::SessionCatalog;
use crate::names::Aug;
use crate::plan::with_options::{self, TryFromValue};
use crate::plan::{PlanError, StatementContext, literal};
use crate::session::vars::{ENABLED_SOURCE_CONNECTORS, Var};

/// Returns the registered connector named `name`.
pub(crate) fn lookup_connector(name: &str) -> Result<&'static dyn SourceConnector, PlanError> {
    registry::connector(name).ok_or_else(|| {
        let connectors = registry::connectors();
        let hint = match connectors
            .iter()
            .find(|connector| connector.info().name.eq_ignore_ascii_case(name))
        {
            Some(connector) => format!(
                "Connector names are lowercase: {}. Write the name without quotes.",
                connector.info().name
            ),
            None => format!(
                "Source connectors: {}.",
                connectors
                    .iter()
                    .map(|connector| connector.info().name.as_str())
                    .join(", ")
            ),
        };
        PlanError::SourceConnector {
            message: format!("unknown source connector {name}"),
            detail: None,
            hint: Some(hint),
        }
    })
}

/// Checks that `enabled_source_connectors` lists `connector`.
///
/// Call it only for statements a user issues, never when re-planning a stored statement, so that
/// disabling a connector never breaks existing objects.
pub(crate) fn require_enabled(
    catalog: &dyn SessionCatalog,
    connector: &dyn SourceConnector,
) -> Result<(), PlanError> {
    let name = &connector.info().name;
    if catalog.system_vars().source_connector_enabled(name) {
        return Ok(());
    }
    Err(PlanError::SourceConnector {
        message: format!("the {name} source connector is not available"),
        detail: Some(format!(
            "The requested feature ({}) is in private preview.",
            ENABLED_SOURCE_CONNECTORS.name()
        )),
        hint: Some(
            "Contact support to discuss enabling the feature in your Materialize region.".into(),
        ),
    })
}

/// Whether a statement is new or a stored one being re-planned.
///
/// Re-planning skips the checks that may tighten after an object exists: the gate,
/// unsafe-only options, and [`SourceConnector::validate_config`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Origin {
    New,
    Stored,
}

impl Origin {
    /// Classifies by the plan context, which is absent exactly when re-planning a stored
    /// statement, as at boot or after `ALTER CONNECTION` rewrites one.
    pub(crate) fn of(scx: &StatementContext) -> Self {
        if scx.pcx.is_some() {
            Origin::New
        } else {
            Origin::Stored
        }
    }
}

fn scope_noun(scope: OptionScope) -> &'static str {
    match scope {
        OptionScope::Connection => "connections",
        OptionScope::Source => "sources",
        OptionScope::Table => "tables",
    }
}

fn option_error(connector: &dyn SourceConnector, scope: OptionScope, message: String) -> PlanError {
    let specs = connector.info().options(scope);
    let hint = if specs.is_empty() {
        format!(
            "{} {} take no options.",
            connector.info().name,
            scope_noun(scope)
        )
    } else {
        format!(
            "Valid options: {}.",
            specs.iter().map(|spec| spec.name.as_str()).join(", ")
        )
    };
    PlanError::SourceConnector {
        message,
        detail: None,
        hint: Some(hint),
    }
}

/// Finds the spec for option `name`, or returns an error that lists the valid options.
pub(crate) fn spec<'c>(
    connector: &'c dyn SourceConnector,
    scope: OptionScope,
    name: &SdkOptionName,
) -> Result<&'c OptionSpec, PlanError> {
    connector
        .info()
        .options(scope)
        .iter()
        .find(|spec| spec.name == name.as_str())
        .ok_or_else(|| {
            option_error(
                connector,
                scope,
                format!(
                    "{} {} do not support option {name}",
                    connector.info().name,
                    scope_noun(scope)
                ),
            )
        })
}

/// Converts one option value to the type its spec declares.
pub(crate) fn plan_value(
    catalog: &dyn SessionCatalog,
    spec: &OptionSpec,
    origin: Origin,
    value: WithOptionValue<Aug>,
) -> Result<SdkOptionValue, PlanError> {
    check_unsafe_only(spec, origin, catalog.system_vars().allow_unsafe())?;
    let planned = match spec.ty {
        OptionType::Text => String::try_from_value(value).map(SdkOptionValue::Text),
        OptionType::Int => i64::try_from_value(value).map(SdkOptionValue::Int),
        OptionType::Bool => bool::try_from_value(value).map(SdkOptionValue::Bool),
        OptionType::Duration => Duration::try_from_value(value).map(SdkOptionValue::Duration),
        OptionType::Secret => {
            with_options::Secret::try_from_value(value).map(|id| SdkOptionValue::Secret(id.into()))
        }
        ty => Err(PlanError::Unsupported {
            feature: format!("option {} of type {ty:?}", spec.name),
            discussion_no: None,
        }),
    };
    planned.map_err(|err| PlanError::InvalidOptionValue {
        option_name: spec.name.clone(),
        err: Box::new(err),
    })
}

/// Rejects an unsafe-only option in a new statement outside unsafe mode.
fn check_unsafe_only(
    spec: &OptionSpec,
    origin: Origin,
    allow_unsafe: bool,
) -> Result<(), PlanError> {
    if spec.unsafe_only && origin == Origin::New && !allow_unsafe {
        return Err(PlanError::SourceConnector {
            message: format!("option {} is only available in unsafe mode", spec.name),
            detail: Some(
                "The option is meant only for internal development and testing of Materialize."
                    .into(),
            ),
            hint: None,
        });
    }
    Ok(())
}

/// Checks `options` against `connector`'s specs for `scope` and returns them with defaults
/// applied, ready to store in the catalog.
pub(crate) fn plan_options(
    catalog: &dyn SessionCatalog,
    connector: &dyn SourceConnector,
    scope: OptionScope,
    origin: Origin,
    options: &[SdkOption<Aug>],
) -> Result<SdkOptions, PlanError> {
    let mut planned = BTreeMap::new();
    for option in options {
        let spec = spec(connector, scope, &option.name)?;
        let value = plan_value(catalog, spec, origin, option.value.clone())?;
        if planned.insert(spec.name.clone(), value).is_some() {
            return Err(PlanError::SourceConnector {
                message: format!("option {} specified more than once", spec.name),
                detail: None,
                hint: None,
            });
        }
    }
    finish_options(connector, scope, origin, planned)
}

/// Applies defaults to options that already passed [`plan_value`], checks that every required
/// option is set, and runs [`SourceConnector::validate_config`] on new statements.
pub(crate) fn finish_options(
    connector: &dyn SourceConnector,
    scope: OptionScope,
    origin: Origin,
    mut options: SdkOptions,
) -> Result<SdkOptions, PlanError> {
    let info = connector.info();
    let mut missing = vec![];
    for spec in info.options(scope) {
        if options.contains_key(&spec.name) {
            continue;
        }
        match &spec.default {
            Some(default) => {
                options.insert(spec.name.clone(), stored_default(default)?);
            }
            None if spec.required => missing.push(spec.name.as_str()),
            None => {}
        }
    }
    if !missing.is_empty() {
        return Err(PlanError::SourceConnector {
            message: format!(
                "{} {} require option{} {}",
                info.name,
                scope_noun(scope),
                if missing.len() == 1 { "" } else { "s" },
                missing.join(", ")
            ),
            detail: None,
            hint: None,
        });
    }
    if origin == Origin::New {
        let config = validation_config(&options);
        let result = mz_ore::panic::catch_unwind_str(AssertUnwindSafe(|| {
            connector.validate_config(scope, &config)
        }))
        .map_err(|panic| {
            ConnectorError::internal(format!(
                "connector {} {} panicked: {panic}",
                info.name, info.version
            ))
        })
        .and_then(|result| result);
        result.map_err(|error| connector_error(connector, error))?;
    }
    Ok(options)
}

fn stored_default(default: &ConfigValue) -> Result<SdkOptionValue, PlanError> {
    Ok(match default {
        ConfigValue::Text(text) => SdkOptionValue::Text(text.clone()),
        ConfigValue::Int(int) => SdkOptionValue::Int(*int),
        ConfigValue::Bool(b) => SdkOptionValue::Bool(*b),
        ConfigValue::Duration(duration) => SdkOptionValue::Duration(*duration),
        // `ConnectorInfo::validate`, which the registry runs, rejects other defaults.
        default => {
            return Err(internal_err!(
                "source connector option default of type {}",
                default.type_name()
            ));
        }
    })
}

/// The [`Config`] that [`SourceConnector::validate_config`] sees. Planning reads no secrets, so
/// each secret is an empty placeholder.
fn validation_config(options: &SdkOptions) -> Config {
    let mut config = Config::new();
    for (name, value) in options {
        let value = match value {
            SdkOptionValue::Text(text) => ConfigValue::Text(text.clone()),
            SdkOptionValue::Int(int) => ConfigValue::Int(*int),
            SdkOptionValue::Bool(b) => ConfigValue::Bool(*b),
            SdkOptionValue::Duration(duration) => ConfigValue::Duration(*duration),
            SdkOptionValue::Secret(_) => ConfigValue::Secret(Secret::new(Vec::new())),
        };
        config.insert(name.clone(), value);
    }
    config
}

/// Writes `value` in the option grammar of `CREATE CONNECTION ... TO <connector>`, so that a
/// statement storing it re-parses and re-plans to `value`.
pub(crate) fn unplan_value(
    catalog: &dyn SessionCatalog,
    value: &SdkOptionValue,
) -> Result<WithOptionValue<Aug>, PlanError> {
    match value {
        SdkOptionValue::Secret(id) => with_options::Secret::from(*id)
            .try_into_value(catalog)
            .ok_or_else(|| internal_err!("secret {id} cannot be written as an option value")),
        value => Ok(WithOptionValue::Value(unplan_literal(value)?)),
    }
}

fn unplan_literal(value: &SdkOptionValue) -> Result<Value, PlanError> {
    Ok(match value {
        SdkOptionValue::Text(text) => Value::String(text.clone()),
        SdkOptionValue::Int(int) => Value::Number(int.to_string()),
        SdkOptionValue::Bool(b) => Value::Boolean(*b),
        SdkOptionValue::Duration(duration) => {
            // `plan_value` admits only durations that fit an interval.
            let interval = Interval::from_duration(duration)
                .map_err(|_| internal_err!("duration {duration:?} does not fit an interval"))?;
            Value::Interval(literal::unplan_interval(&interval))
        }
        SdkOptionValue::Secret(_) => return Err(internal_err!("a secret is not a literal")),
    })
}

/// The type that a column of a source connector table declares in its `CREATE TABLE` statement.
///
/// Array types take no type modifiers in SQL (`scalar_type_from_catalog` rejects them), so an
/// array of scaled numerics is declared as an array of unconstrained numerics.
pub fn declared_type(ty: &SqlScalarType) -> SqlScalarType {
    match ty {
        SqlScalarType::Array(element) if matches!(**element, SqlScalarType::Numeric { .. }) => {
            SqlScalarType::Array(Box::new(SqlScalarType::Numeric { max_scale: None }))
        }
        ty => ty.clone(),
    }
}

/// Converts an error a connector returned into the error shown to the user.
pub(crate) fn connector_error(connector: &dyn SourceConnector, error: ConnectorError) -> PlanError {
    let detail = error
        .detail()
        .map(Into::into)
        .or_else(|| std::error::Error::source(&error).map(|cause| cause.to_string_with_causes()));
    PlanError::SourceConnector {
        message: format!("{}: {}", connector.info().name, error.message()),
        detail,
        hint: error.hint().map(Into::into),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::LazyLock;

    use async_trait::async_trait;
    use mz_ore::collections::CollectionExt;
    use mz_repr::CatalogItemId;
    use mz_repr::adt::numeric::NumericMaxScale;
    use mz_source_sdk::catalog::Discovery;
    use mz_source_sdk::{
        Capabilities, ConnectorContext, ConnectorInfo, Offset, OpenRequest, SourceReader,
    };
    use mz_sql_parser::ast::Statement;
    use mz_sql_parser::ast::display::AstDisplay;

    use super::*;

    /// A connector whose connections need exactly one of `TOKEN` and the unsafe-only `HOST`.
    struct Fake(ConnectorInfo);

    #[async_trait]
    impl SourceConnector for Fake {
        fn info(&self) -> &ConnectorInfo {
            &self.0
        }
        fn validate_config(
            &self,
            scope: OptionScope,
            config: &Config,
        ) -> Result<(), ConnectorError> {
            let set = |name: &str| config.iter().any(|(n, _)| n == name);
            match (scope, set("TOKEN"), set("HOST")) {
                (OptionScope::Connection, true, true) => Err(ConnectorError::definite(
                    "TOKEN and HOST cannot both be set",
                )),
                (OptionScope::Connection, false, false) => Err(ConnectorError::definite(
                    "one of TOKEN and HOST must be set",
                )),
                _ => Ok(()),
            }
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

    static CONNECTORS: LazyLock<&'static [&'static dyn SourceConnector]> = LazyLock::new(|| {
        let fake = Fake(ConnectorInfo {
            name: "fake".into(),
            version: "0".into(),
            description: String::new(),
            capabilities: Capabilities::new(),
            connection_options: vec![
                OptionSpec::new("DATABASE", OptionType::Text, "").required(),
                OptionSpec::new("REGION", OptionType::Text, "").required(),
                OptionSpec::new("TOKEN", OptionType::Secret, ""),
                OptionSpec::new("HOST", OptionType::Text, "").unsafe_only(),
            ],
            source_options: vec![OptionSpec::new("STREAM", OptionType::Text, "").required()],
            table_options: vec![],
        });
        let fake: &'static dyn SourceConnector = Box::leak(Box::new(fake));
        Box::leak(Box::new([fake]))
    });

    fn fake() -> &'static dyn SourceConnector {
        registry::install(*CONNECTORS);
        lookup_connector("fake").unwrap()
    }

    fn connection_options(auth: &[(&str, SdkOptionValue)]) -> SdkOptions {
        let mut options = SdkOptions::new();
        for name in ["DATABASE", "REGION"] {
            options.insert(name.into(), SdkOptionValue::Text("x".into()));
        }
        for (name, value) in auth {
            options.insert(name.to_string(), value.clone());
        }
        options
    }

    fn message(result: Result<SdkOptions, PlanError>) -> String {
        result.unwrap_err().to_string()
    }

    #[mz_ore::test]
    fn validate_config_sees_secrets_as_present() {
        let options =
            connection_options(&[("TOKEN", SdkOptionValue::Secret(CatalogItemId::User(1)))]);
        let finished = finish_options(
            fake(),
            OptionScope::Connection,
            Origin::New,
            options.clone(),
        );
        assert_eq!(finished.unwrap(), options);
    }

    #[mz_ore::test]
    fn validate_config_runs_only_for_new_statements() {
        let options = connection_options(&[
            ("TOKEN", SdkOptionValue::Secret(CatalogItemId::User(1))),
            ("HOST", SdkOptionValue::Text("localhost:9010".into())),
        ]);
        assert_eq!(
            message(finish_options(
                fake(),
                OptionScope::Connection,
                Origin::New,
                options.clone()
            )),
            "fake: TOKEN and HOST cannot both be set"
        );
        let finished = finish_options(
            fake(),
            OptionScope::Connection,
            Origin::Stored,
            options.clone(),
        );
        assert_eq!(finished.unwrap(), options);
    }

    #[mz_ore::test]
    fn unsafe_only_options_need_unsafe_mode_in_new_statements() {
        let name = SdkOptionName::new("HOST").unwrap();
        let host = spec(fake(), OptionScope::Connection, &name).unwrap();
        let error = check_unsafe_only(host, Origin::New, false).unwrap_err();
        assert_eq!(
            error.to_string(),
            "option HOST is only available in unsafe mode"
        );
        check_unsafe_only(host, Origin::New, true).unwrap();
        // Re-planning at boot must not break an object created in unsafe mode.
        check_unsafe_only(host, Origin::Stored, false).unwrap();
        let name = SdkOptionName::new("TOKEN").unwrap();
        let token = spec(fake(), OptionScope::Connection, &name).unwrap();
        check_unsafe_only(token, Origin::New, false).unwrap();
    }

    #[mz_ore::test]
    fn missing_required_options_are_listed() {
        let options = SdkOptions::from([("TOKEN".into(), SdkOptionValue::Text("x".into()))]);
        assert_eq!(
            message(finish_options(
                fake(),
                OptionScope::Connection,
                Origin::Stored,
                options
            )),
            "fake connections require options DATABASE, REGION"
        );
        assert_eq!(
            message(finish_options(
                fake(),
                OptionScope::Source,
                Origin::New,
                SdkOptions::new()
            )),
            "fake sources require option STREAM"
        );
    }

    #[mz_ore::test]
    fn unknown_options_list_the_valid_ones() {
        let name = SdkOptionName::new("REGION").unwrap();
        let err = spec(fake(), OptionScope::Source, &name).unwrap_err();
        assert_eq!(err.to_string(), "fake sources do not support option REGION");
        assert_eq!(err.hint().as_deref(), Some("Valid options: STREAM."));
    }

    #[mz_ore::test]
    fn unknown_connectors_hint_at_the_registered_ones() {
        fake();
        let hint = |name| {
            lookup_connector(name)
                .map(|_| ())
                .unwrap_err()
                .hint()
                .unwrap()
        };
        assert!(hint("Fake").starts_with("Connector names are lowercase: fake."));
        assert!(hint("fkae").contains("fake"));
    }

    #[mz_ore::test]
    fn upstream_names_fit_sql_identifiers() {
        assert_eq!(
            mz_source_sdk::validate::MAX_NAME_LENGTH,
            mz_sql_parser::ast::Ident::MAX_LENGTH
        );
    }

    #[mz_ore::test]
    fn arrays_of_scaled_numerics_are_declared_unconstrained() {
        let numeric = SqlScalarType::Numeric {
            max_scale: Some(NumericMaxScale::try_from(9_i64).unwrap()),
        };
        assert_eq!(declared_type(&numeric), numeric);
        assert_eq!(
            declared_type(&SqlScalarType::Array(Box::new(numeric))),
            SqlScalarType::Array(Box::new(SqlScalarType::Numeric { max_scale: None }))
        );
    }

    /// A value `ALTER CONNECTION` stores must survive printing and parsing `create_sql`.
    #[mz_ore::test]
    fn unplanned_literals_reparse_to_the_same_value() {
        let cases = [
            SdkOptionValue::Text("it's".into()),
            SdkOptionValue::Int(-5),
            SdkOptionValue::Int(i64::MAX),
            SdkOptionValue::Bool(false),
            SdkOptionValue::Duration(Duration::from_millis(90_500)),
        ];
        for value in cases {
            let literal = unplan_literal(&value).unwrap();
            let sql = format!(
                "CREATE CONNECTION c TO x (SOME OPTION = {})",
                literal.to_ast_string_stable()
            );
            let statement = mz_sql_parser::parser::parse_statements(&sql)
                .unwrap_or_else(|e| panic!("{sql}: {e}"))
                .into_element()
                .ast;
            let Statement::CreateConnection(statement) = statement else {
                panic!("{sql} is not CREATE CONNECTION");
            };
            let WithOptionValue::Value(parsed) = statement.sdk_values.into_element().value else {
                panic!("{sql} has no literal");
            };
            let replanned = match &value {
                SdkOptionValue::Text(_) => {
                    SdkOptionValue::Text(String::try_from_value(parsed).unwrap())
                }
                SdkOptionValue::Int(_) => SdkOptionValue::Int(i64::try_from_value(parsed).unwrap()),
                SdkOptionValue::Bool(_) => {
                    SdkOptionValue::Bool(bool::try_from_value(parsed).unwrap())
                }
                SdkOptionValue::Duration(_) => {
                    SdkOptionValue::Duration(Duration::try_from_value(parsed).unwrap())
                }
                SdkOptionValue::Secret(_) => unreachable!(),
            };
            assert_eq!(replanned, value, "{sql}");
        }
    }
}
