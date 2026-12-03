// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Pins what the catalog stores or re-derives for objects of registered connectors, so that a
//! change that would keep existing objects from planning at boot fails here first.
//!
//! The files in `tests/golden` record each connector's option specs, the Materialize type of
//! every [`DataType`], and every encoding of `CREATE TABLE ... FROM SOURCE` `DETAILS` that a
//! release has written. Compatible changes only need the files refreshed:
//!
//! ```text
//! REWRITE=1 cargo test -p mz-source-connectors --test golden
//! ```
//!
//! `REWRITE` never accepts an incompatible change. Such a change needs a catalog migration for
//! existing objects, and the golden file is then edited by hand in the same change.

use std::fs;
use std::path::{Path, PathBuf};

use mz_source_sdk::catalog::{ChangeShape, Column, Details, TableDesc, TableRef};
use mz_source_sdk::types::DataType;
use mz_source_sdk::{Offset, OptionScope, OptionSpec};
use mz_storage_types::sources::SdkSourceExportStatementDetails;
use mz_storage_types::sources::sdk::type_mapping::scalar_type;
use serde_json::{Value, json};

const RULE: &str = "Every boot re-plans existing connections, sources and tables from their \
stored statements with the current connector and type mapping. A connector may only add \
options that are optional or have a default, and may not remove or rename an option or change \
its type or default (defaults are not stored). A data type may not change the Materialize type \
it maps to, and every DETAILS encoding a release has written must keep decoding to the same \
value. An intended incompatible change needs a catalog migration, after which the golden file \
is edited by hand.";

fn golden_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden")
}

fn rewrite() -> bool {
    std::env::var_os("REWRITE").is_some()
}

fn read(path: &Path) -> Option<Value> {
    let text = fs::read_to_string(path).ok()?;
    Some(serde_json::from_str(&text).unwrap_or_else(|e| panic!("{}: {e}", path.display())))
}

fn write(path: &Path, value: &Value) {
    let text = serde_json::to_string_pretty(value).expect("JSON") + "\n";
    fs::write(path, text).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
}

/// Fails on `problems`, else refreshes `path` with `current` under `REWRITE` or fails if it is
/// out of date.
fn conclude(path: &Path, golden: Option<&Value>, current: &Value, problems: Vec<String>) {
    assert!(
        problems.is_empty(),
        "incompatible change to {}:\n- {}\n\n{RULE}",
        path.display(),
        problems.join("\n- ")
    );
    if golden == Some(current) {
        return;
    }
    if rewrite() {
        write(path, current);
    } else if golden.is_none() {
        panic!(
            "{} does not exist yet. Rerun with REWRITE=1 to create it, and commit it.",
            path.display()
        );
    } else {
        panic!(
            "{} is out of date. The change is compatible: rerun with REWRITE=1 to bless it.",
            path.display()
        );
    }
}

fn option_specs(specs: &[OptionSpec]) -> Value {
    specs
        .iter()
        .map(|spec| {
            json!({
                "name": spec.name,
                "type": format!("{:?}", spec.ty),
                "required": spec.required,
                "default": spec.default.as_ref().map(|default| format!("{default:?}")),
                "alterable": spec.alterable,
                "unsafe_only": spec.unsafe_only,
            })
        })
        .collect()
}

fn option_problems(scope: &str, golden: &Value, current: &Value) -> Vec<String> {
    let empty = vec![];
    let golden = golden[scope].as_array().unwrap_or(&empty);
    let current = current[scope].as_array().unwrap_or(&empty);
    let find = |options: &[Value], name: &Value| {
        options
            .iter()
            .find(|option| option["name"] == *name)
            .cloned()
    };
    let mut problems = vec![];
    for old in golden {
        let name = &old["name"];
        let Some(new) = find(current, name) else {
            problems.push(format!("{scope} option {name} was removed"));
            continue;
        };
        for field in ["type", "default"] {
            if old[field] != new[field] {
                problems.push(format!(
                    "{scope} option {name} changed its {field} from {} to {}",
                    old[field], new[field]
                ));
            }
        }
        if old["required"] == false && new["required"] == true && new["default"].is_null() {
            problems.push(format!(
                "{scope} option {name} became required without a default"
            ));
        }
    }
    for new in current {
        if find(golden, &new["name"]).is_none()
            && new["required"] == true
            && new["default"].is_null()
        {
            problems.push(format!(
                "new {scope} option {} is required without a default",
                new["name"]
            ));
        }
    }
    problems
}

#[mz_ore::test]
fn connector_specs_only_grow() {
    let dir = golden_dir().join("connectors");
    let mut pinned: Vec<String> = fs::read_dir(&dir)
        .map(|entries| {
            entries
                .map(|entry| entry.expect("directory entry").file_name())
                .filter_map(|name| name.to_str()?.strip_suffix(".json").map(String::from))
                .collect()
        })
        .unwrap_or_default();
    for connector in mz_source_connectors::connectors() {
        let info = connector.info();
        pinned.retain(|name| *name != info.name);
        let current = json!({
            "snapshot": format!("{:?}", info.capabilities.snapshot),
            "connection": option_specs(info.options(OptionScope::Connection)),
            "source": option_specs(info.options(OptionScope::Source)),
            "table": option_specs(info.options(OptionScope::Table)),
        });
        let path = dir.join(format!("{}.json", info.name));
        let golden = read(&path);
        let mut problems = vec![];
        if let Some(golden) = &golden {
            if golden["snapshot"] != current["snapshot"] {
                problems.push(format!(
                    "snapshot mode changed from {} to {}",
                    golden["snapshot"], current["snapshot"]
                ));
            }
            for scope in ["connection", "source", "table"] {
                problems.extend(option_problems(scope, golden, &current));
            }
        }
        conclude(&path, golden.as_ref(), &current, problems);
    }
    assert!(
        pinned.is_empty(),
        "connectors {pinned:?} are no longer registered. Existing objects that use them cannot \
         plan; keep a stub that refuses to open instead.\n\n{RULE}"
    );
}

/// One of each [`DataType`], and an array of each type an array may hold.
fn sample_types() -> Vec<DataType> {
    let scalars = vec![
        DataType::Bool,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::Float32,
        DataType::Float64,
        DataType::Numeric {
            precision: None,
            scale: None,
        },
        DataType::Numeric {
            precision: Some(38),
            scale: Some(9),
        },
        DataType::Text,
        DataType::Bytes,
        DataType::Date,
        DataType::Time,
        DataType::Timestamp,
        DataType::TimestampTz,
        DataType::Interval,
        DataType::Uuid,
        DataType::Jsonb,
        DataType::Unsupported {
            upstream_type: "GEOGRAPHY".into(),
        },
    ];
    for ty in &scalars {
        // Fails to compile when `DataType` gains a variant, which needs a sample above.
        match ty {
            DataType::Bool
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Numeric { .. }
            | DataType::Text
            | DataType::Bytes
            | DataType::Date
            | DataType::Time
            | DataType::Timestamp
            | DataType::TimestampTz
            | DataType::Interval
            | DataType::Uuid
            | DataType::Jsonb
            | DataType::Array(_)
            | DataType::Unsupported { .. } => {}
        }
    }
    let arrays: Vec<_> = scalars
        .iter()
        .map(|element| DataType::Array(Box::new(element.clone())))
        .collect();
    scalars.into_iter().chain(arrays).collect()
}

#[mz_ore::test]
fn type_mapping_only_grows() {
    let current: serde_json::Map<String, Value> = sample_types()
        .iter()
        .map(|ty| {
            let mapped = match scalar_type(ty) {
                Some(mapped) => format!("{mapped:?}"),
                None => "text only".into(),
            };
            (format!("{ty:?}"), Value::String(mapped))
        })
        .collect();
    let current = Value::Object(current);
    let path = golden_dir().join("types.json");
    let golden = read(&path);
    let mut problems = vec![];
    if let Some(Value::Object(golden)) = &golden {
        for (ty, old) in golden {
            match current.get(ty) {
                None => problems.push(format!("type {ty} no longer exists")),
                Some(new) if new != old => {
                    problems.push(format!("type {ty} changed from {old} to {new}"))
                }
                Some(_) => {}
            }
        }
    }
    conclude(&path, golden.as_ref(), &current, problems);
}

fn sample_details() -> Vec<SdkSourceExportStatementDetails> {
    let columns: Vec<Column> = sample_types()
        .into_iter()
        .enumerate()
        .map(|(i, ty)| Column {
            name: format!("c{i}"),
            ty,
            nullable: i != 0,
        })
        .collect();
    let shapes = [
        ChangeShape::Upsert { key: vec![0] },
        ChangeShape::Differential { key: None },
        ChangeShape::Differential { key: Some(vec![0]) },
    ];
    shapes
        .into_iter()
        .map(|shape| SdkSourceExportStatementDetails {
            connector: "sample".into(),
            table: TableDesc {
                reference: TableRef(vec!["schema".into(), "Table".into()]),
                columns: columns.clone(),
                shape,
                details: Details {
                    version: 3,
                    bytes: vec![0, 1, 255],
                },
            },
            snapshot_frontier: Offset(42),
        })
        .collect()
}

#[mz_ore::test]
fn stored_details_keep_decoding() {
    let path = golden_dir().join("details.json");
    let golden = read(&path);
    let mut entries = match &golden {
        Some(Value::Array(entries)) => entries.clone(),
        _ => vec![],
    };
    let mut problems = vec![];
    for entry in &entries {
        let version = u32::try_from(entry["version"].as_u64().expect("version")).expect("u32");
        let json = entry["json"].as_str().expect("json");
        match SdkSourceExportStatementDetails::decode(version, json.as_bytes()) {
            Ok(decoded) if format!("{decoded:?}") == entry["decoded"] => {}
            Ok(decoded) => problems.push(format!(
                "version {version} DETAILS {json} now decode to {decoded:?}"
            )),
            Err(e) => problems.push(format!(
                "version {version} DETAILS {json} fail to decode: {e}"
            )),
        }
    }
    for details in sample_details() {
        let (version, bytes) = details.encode();
        let json = String::from_utf8(bytes).expect("DETAILS are JSON");
        let known = entries
            .iter()
            .any(|entry| entry["version"] == version && entry["json"] == json.as_str());
        if !known {
            entries.push(json!({
                "version": version,
                "json": json,
                "decoded": format!("{details:?}"),
            }));
        }
    }
    conclude(&path, golden.as_ref(), &Value::Array(entries), problems);
}
