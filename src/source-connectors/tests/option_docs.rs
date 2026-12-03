// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Generates the user documentation of each registered connector's options from its specs, so
//! that the docs cannot drift from what planning accepts. User docs include the generated file
//! with `{{< include-headless "/headless/source-connectors/<name>-options" >}}`. Refresh the
//! files with:
//!
//! ```text
//! REWRITE=1 cargo test -p mz-source-connectors --test option_docs
//! ```

use std::fmt::Write;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use mz_source_sdk::config::ConfigValue;
use mz_source_sdk::spec::{ConnectionKind, OptionType};
use mz_source_sdk::{ConnectorInfo, OptionScope};

fn docs_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../doc/user/content/headless/source-connectors")
}

fn type_name(ty: OptionType) -> &'static str {
    match ty {
        OptionType::Text => "text",
        OptionType::Int => "integer",
        OptionType::Bool => "boolean",
        OptionType::Duration => "interval",
        OptionType::Secret => "secret",
        OptionType::Connection(ConnectionKind::Gcp) => "GCP connection",
    }
}

/// `duration` as an interval literal, in its largest whole unit.
fn interval(duration: Duration) -> String {
    let secs = duration.as_secs();
    if duration.subsec_nanos() != 0 {
        return format!("'{}ms'", duration.as_millis());
    }
    match secs {
        0 => "'0s'".into(),
        s if s % 3600 == 0 => format!("'{}h'", s / 3600),
        s if s % 60 == 0 => format!("'{}m'", s / 60),
        s => format!("'{s}s'"),
    }
}

fn default(value: &ConfigValue) -> String {
    match value {
        ConfigValue::Text(text) => format!("`'{}'`", text.replace('\'', "''")),
        ConfigValue::Int(int) => format!("`{int}`"),
        ConfigValue::Bool(b) => format!("`{b}`"),
        ConfigValue::Duration(duration) => format!("`{}`", interval(*duration)),
        // `ConnectorInfo::validate` rejects these defaults.
        ConfigValue::Secret(_) | ConfigValue::Connection(_) => unreachable!("no such default"),
    }
}

/// The options of `scope` that users can set, as a Markdown table, or nothing if there are none.
fn table(info: &ConnectorInfo, scope: OptionScope, out: &mut String) {
    // Unsafe-only options are test settings, not for users.
    let specs: Vec<_> = info
        .options(scope)
        .iter()
        .filter(|s| !s.unsafe_only)
        .collect();
    if specs.is_empty() {
        return;
    }
    let (statement, alter) = match scope {
        OptionScope::Connection => (
            format!("CREATE CONNECTION ... TO {}", info.name),
            "ALTER CONNECTION",
        ),
        OptionScope::Source => (
            format!("CREATE SOURCE ... FROM {}", info.name),
            "ALTER SOURCE",
        ),
        OptionScope::Table => ("CREATE TABLE ... FROM SOURCE".to_string(), "ALTER TABLE"),
    };
    writeln!(out, "Options of `{statement}`:\n").unwrap();
    writeln!(out, "| Option | Type | Default | Description |").unwrap();
    writeln!(out, "|---|---|---|---|").unwrap();
    for spec in specs {
        let default = match (&spec.default, spec.required) {
            (Some(value), _) => default(value),
            (None, true) => "Required".into(),
            (None, false) => String::new(),
        };
        let mut description = spec.description.replace('\n', " ").replace('|', "\\|");
        if spec.alterable {
            write!(description, " Can be changed with `{alter}`.").unwrap();
        }
        writeln!(
            out,
            "| `{}` | {} | {default} | {description} |",
            spec.name,
            type_name(spec.ty)
        )
        .unwrap();
    }
    writeln!(out).unwrap();
}

fn render(info: &ConnectorInfo) -> String {
    let mut out = format!(
        "---\nheadless: true\n# Generated from the {} connector's option specs by\n\
         # `REWRITE=1 cargo test -p mz-source-connectors --test option_docs`. Do not edit.\n---\n\n",
        info.name
    );
    for scope in [
        OptionScope::Connection,
        OptionScope::Source,
        OptionScope::Table,
    ] {
        table(info, scope, &mut out);
    }
    out.truncate(out.trim_end().len());
    out.push('\n');
    out
}

#[mz_ore::test]
fn option_docs_match_the_specs() {
    let dir = docs_dir();
    let rewrite = std::env::var_os("REWRITE").is_some();
    for connector in mz_source_connectors::connectors() {
        let info = connector.info();
        let path = dir.join(format!("{}-options.md", info.name));
        let current = render(info);
        if fs::read_to_string(&path).ok().as_deref() == Some(current.as_str()) {
            continue;
        }
        if rewrite {
            fs::create_dir_all(&dir).expect("create the docs directory");
            fs::write(&path, current).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        } else {
            panic!(
                "{} does not match the {} connector's option specs. Rerun with REWRITE=1 to \
                 regenerate it, and commit it.",
                path.display(),
                info.name
            );
        }
    }
}

#[mz_ore::test]
fn intervals_use_their_largest_whole_unit() {
    assert_eq!(interval(Duration::from_secs(7200)), "'2h'");
    assert_eq!(interval(Duration::from_secs(90)), "'90s'");
    assert_eq!(interval(Duration::from_secs(120)), "'2m'");
    assert_eq!(interval(Duration::from_millis(100)), "'100ms'");
}
