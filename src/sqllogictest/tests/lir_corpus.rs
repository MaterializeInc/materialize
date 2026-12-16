// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Checks on the LIR corpus in `test/sqllogictest/lir-corpus`.
//!
//! The corpus files are ordinary sqllogictest files, written in a restricted
//! dialect so that a reader other than the sqllogictest runner can replay them:
//! setup statements first, then queries, each of which can be wrapped in a
//! materialized view. `lir_corpus_dialect` enforces the dialect.
//! `lir_corpus_covers_lir` wraps every query in a materialized view, pins the
//! plans, and checks that the pins reach every variant of the LIR enums.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use itertools::Itertools;
use mz_compute_types::plan::LIR_VERSION;
use mz_compute_types::plan::pinned;
use mz_environmentd::test_util;
use mz_ore::error::ErrorExt;
use mz_sql_parser::ast::display::AstDisplay;
use mz_sql_parser::ast::{Raw, Statement};
use mz_sqllogictest::ast::{Mode, Output, Record, Sort};
use mz_sqllogictest::parser::Parser;
use postgres::SimpleQueryMessage;
use regex::Regex;
use serde_json::Value;

/// Enums whose variants the corpus need not reach. These are vocabularies
/// carried inside plans, not plan structure.
const EXEMPT_ENUMS: &[(&str, &str)] = &[
    (
        "AggregateFunc",
        "functions, recorded by the builtin registry",
    ),
    ("BinaryFunc", "functions, recorded by the builtin registry"),
    ("TableFunc", "functions, recorded by the builtin registry"),
    ("UnaryFunc", "functions, recorded by the builtin registry"),
    (
        "VariadicFunc",
        "functions, recorded by the builtin registry",
    ),
    ("DateTimeField", "a function payload"),
    ("DateTimeFormatNode", "a function payload"),
    ("DateTimeUnits", "a function payload"),
    ("LagLeadType", "a function payload"),
    ("MatcherImpl", "a function payload"),
    ("OrdinalMode", "a function payload"),
    ("Timezone", "a function payload"),
    ("WindowFrameBound", "a function payload"),
    ("WindowFrameUnits", "a function payload"),
    ("ReprScalarType", "column types"),
    ("SqlScalarType", "column types"),
    ("CatalogItemId", "the namespaces of ids"),
    ("GlobalId", "the namespaces of ids"),
];

/// Variants the corpus cannot reach, of enums it must otherwise cover.
const EXEMPT_VARIANTS: &[(&str, &str, &str)] = &[
    (
        "BasicPlan",
        "Multiple",
        "`ReduceReduction` (in `fixpoint_logical_02`) gives each basic aggregate a reduce of \
         its own",
    ),
    (
        "PinnedSinkKind",
        "MetricSink",
        "the coordinator pins no metric sink yet, so this exemption goes when it does",
    ),
];

/// The corpus directory, relative to the repository root.
const CORPUS: &str = "test/sqllogictest/lir-corpus";

fn corpus_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(CORPUS)
}

/// The corpus files, sorted, with their contents.
fn corpus_files() -> Vec<(String, String)> {
    let mut files: Vec<_> = fs::read_dir(corpus_dir())
        .expect("the corpus directory exists")
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "slt"))
        .map(|path| {
            let name = path.file_stem().unwrap().to_str().unwrap().to_owned();
            // Each file runs in a schema named after it.
            assert!(
                name.chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'),
                "{}: corpus file names are lowercase identifiers",
                path.display()
            );
            (name, fs::read_to_string(&path).unwrap())
        })
        .collect();
    files.sort();
    assert!(!files.is_empty(), "the corpus has files");
    files
}

/// A corpus file, split into the SQL of its setup statements and its queries.
struct CorpusFile {
    setup: Vec<String>,
    queries: Vec<Query>,
}

struct Query {
    sql: String,
    outcome: Outcome,
}

/// What a corpus query returns.
enum Outcome {
    /// Rows, with this many columns.
    Rows { columns: usize },
    /// An error whose text matches this regex.
    Error(String),
}

/// The one statement the dialect allows outside `statement ok` and `query`:
/// the DATUMS load generator is behind a feature flag.
const ENABLE_DATUMS: &str = "ALTER SYSTEM SET enable_load_generator_datums = true";

/// Parses a corpus file, panicking on anything outside the dialect.
fn parse_corpus_file(name: &str, contents: &str) -> CorpusFile {
    let mut parser = Parser::new(name, contents);
    let records = parser
        .parse_records()
        .unwrap_or_else(|e| panic!("{name}: {e}"));
    let mut file = CorpusFile {
        setup: vec![],
        queries: vec![],
    };
    for record in records {
        match record {
            Record::Statement {
                location,
                expected_error,
                rows_affected: _,
                sql,
            } => {
                assert!(
                    expected_error.is_none(),
                    "{location}: setup statements expect no errors"
                );
                assert!(
                    file.queries.is_empty(),
                    "{location}: setup statements come before all queries"
                );
                let statement = parse_one(&location.to_string(), sql);
                assert!(
                    matches!(
                        statement,
                        Statement::CreateTable(_)
                            | Statement::CreateTableFromSource(_)
                            | Statement::CreateSource(_)
                            | Statement::CreateIndex(_)
                            | Statement::CreateView(_)
                            | Statement::Insert(_)
                            | Statement::Update(_)
                            | Statement::Delete(_)
                    ),
                    "{location}: setup statements only create relations and change \
                     their contents: {sql}"
                );
                if let Statement::CreateSource(source) = &statement {
                    let datums = format!(
                        "CREATE SOURCE {} FROM LOAD GENERATOR DATUMS",
                        source.name.to_ast_string_simple()
                    );
                    assert_eq!(
                        statement.to_ast_string_simple(),
                        datums,
                        "{location}: the only source is DATUMS, without options, since it \
                         is the one deterministic one"
                    );
                }
                file.setup.push(sql.to_owned());
            }
            Record::Query {
                location,
                sql,
                output,
            } => {
                let statement = parse_one(&location.to_string(), sql);
                assert!(
                    matches!(&statement, Statement::Select(select) if select.as_of.is_none()),
                    "{location}: queries are plain SELECTs, so a materialized view can wrap them"
                );
                let outcome = match output {
                    Ok(output) => {
                        assert_eq!(
                            output.mode,
                            Mode::Cockroach,
                            "{location}: files use `mode cockroach`, which fixes how expected \
                             rows are sorted and formatted"
                        );
                        assert_eq!(
                            output.sort,
                            Sort::Row,
                            "{location}: queries use rowsort, since a materialized view has no \
                             order"
                        );
                        assert!(
                            matches!(output.output, Output::Values(_)),
                            "{location}: queries list their expected rows"
                        );
                        Outcome::Rows {
                            columns: output.types.len(),
                        }
                    }
                    Err(pattern) => {
                        Regex::new(pattern).unwrap_or_else(|e| panic!("{location}: {e}"));
                        Outcome::Error(pattern.to_owned())
                    }
                };
                file.queries.push(Query {
                    sql: sql.to_owned(),
                    outcome,
                });
            }
            Record::Simple {
                location,
                conn,
                user,
                sql,
                ..
            } => assert!(
                conn == Some("mz_system") && user == Some("mz_system") && sql == ENABLE_DATUMS,
                "{location}: the only simple record allowed is `{ENABLE_DATUMS}` as mz_system"
            ),
            other => panic!("{name}: not in the corpus dialect: {other:?}"),
        }
    }
    file
}

fn parse_one(location: &str, sql: &str) -> Statement<Raw> {
    let mut statements =
        mz_sql_parser::parser::parse_statements(sql).unwrap_or_else(|e| panic!("{location}: {e}"));
    assert_eq!(statements.len(), 1, "{location}: one statement per record");
    statements.pop().unwrap().ast
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function
fn lir_corpus_dialect() {
    for (name, contents) in corpus_files() {
        let file = parse_corpus_file(&name, &contents);
        assert!(!file.queries.is_empty(), "{name}: has queries");
    }
}

/// The LIR schema at the current `LIR_VERSION`: container name to format.
fn lir_schema() -> BTreeMap<String, Value> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
        "../compute-types/tests/snapshots/lir_v{LIR_VERSION}.json"
    ));
    serde_json::from_slice(&fs::read(&path).unwrap()).unwrap()
}

/// Walks a pin's JSON along the schema and records every enum variant in it.
struct VariantWalk<'a> {
    schema: &'a BTreeMap<String, Value>,
    seen: BTreeSet<(String, String)>,
}

impl VariantWalk<'_> {
    fn container(&mut self, name: &str, value: &Value, path: &str) {
        let format = self
            .schema
            .get(name)
            .unwrap_or_else(|| panic!("{path}: {name} is not in the LIR schema"));
        if format == "UNITSTRUCT" {
            return;
        }
        let (kind, body) = single_entry(format, path);
        match kind {
            "STRUCT" => self.fields(body, value, path),
            "NEWTYPESTRUCT" => self.format(body, value, path),
            "TUPLESTRUCT" => self.tuple(body, value, path),
            "ENUM" => {
                let (variant, payload) = match value {
                    Value::String(variant) => (variant.as_str(), None),
                    Value::Object(_) => {
                        let (variant, payload) = single_entry(value, path);
                        (variant, Some(payload))
                    }
                    _ => panic!("{path}: {name} is not an enum value: {value}"),
                };
                let variant_format = body
                    .get(variant)
                    .unwrap_or_else(|| panic!("{path}: {name} has no variant {variant}"));
                self.seen.insert((name.to_owned(), variant.to_owned()));
                let path = format!("{path}.{variant}");
                match (variant_format, payload) {
                    (Value::String(unit), None) if unit == "UNIT" => {}
                    (variant_format, Some(payload)) => {
                        let (kind, body) = single_entry(variant_format, &path);
                        match kind {
                            "NEWTYPE" => self.format(body, payload, &path),
                            "TUPLE" => self.tuple(body, payload, &path),
                            "STRUCT" => self.fields(body, payload, &path),
                            _ => panic!("{path}: unexpected variant format {kind}"),
                        }
                    }
                    _ => panic!("{path}: {name}::{variant} does not match its format"),
                }
            }
            _ => panic!("{path}: unexpected container format {kind}"),
        }
    }

    fn fields(&mut self, fields: &Value, value: &Value, path: &str) {
        let fields = fields.as_object().unwrap();
        let value = value
            .as_object()
            .unwrap_or_else(|| panic!("{path}: not a struct: {value}"));
        for (field, format) in fields {
            if let Some(field_value) = value.get(field) {
                self.format(format, field_value, &format!("{path}.{field}"));
            }
        }
    }

    fn tuple(&mut self, formats: &Value, value: &Value, path: &str) {
        let formats = formats.as_array().unwrap();
        let values = value
            .as_array()
            .unwrap_or_else(|| panic!("{path}: not a tuple: {value}"));
        for (i, (format, value)) in formats.iter().zip_eq(values).enumerate() {
            self.format(format, value, &format!("{path}.{i}"));
        }
    }

    fn format(&mut self, format: &Value, value: &Value, path: &str) {
        mz_ore::stack::maybe_grow(|| self.format_inner(format, value, path))
    }

    fn format_inner(&mut self, format: &Value, value: &Value, path: &str) {
        // Primitives, including `UNIT`, carry no variants.
        let Value::Object(_) = format else { return };
        let (kind, body) = single_entry(format, path);
        match kind {
            "TYPENAME" => self.container(body.as_str().unwrap(), value, path),
            "OPTION" => {
                if !value.is_null() {
                    self.format(body, value, path);
                }
            }
            "SEQ" => {
                let values = value
                    .as_array()
                    .unwrap_or_else(|| panic!("{path}: not a sequence: {value}"));
                for (i, value) in values.iter().enumerate() {
                    self.format(body, value, &format!("{path}[{i}]"));
                }
            }
            "MAP" => {
                let entries = value
                    .as_object()
                    .unwrap_or_else(|| panic!("{path}: not a map: {value}"));
                for (key, value) in entries {
                    self.format(&body["VALUE"], value, &format!("{path}[{key}]"));
                }
            }
            "TUPLE" => self.tuple(body, value, path),
            _ => panic!("{path}: unexpected format {kind}"),
        }
    }
}

fn single_entry<'a>(value: &'a Value, path: &str) -> (&'a str, &'a Value) {
    let object = value
        .as_object()
        .unwrap_or_else(|| panic!("{path}: expected a single-entry object: {value}"));
    assert_eq!(object.len(), 1, "{path}: expected a single entry: {value}");
    let (key, value) = object.iter().next().unwrap();
    (key.as_str(), value)
}

/// The rows of a query as text, sorted, or its error as the sqllogictest runner
/// matches it.
#[allow(clippy::disallowed_methods)]
fn read(client: &mut postgres::Client, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
    let mut rows: Vec<Vec<Option<String>>> = client
        .simple_query(sql)
        .map_err(|e| e.to_string_with_causes())?
        .into_iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).map(str::to_owned))
                    .collect(),
            ),
            _ => None,
        })
        .collect();
    rows.sort();
    Ok(rows)
}

fn fallbacks(server: &test_util::TestServerWithRuntime) -> u64 {
    let name = "mz_pinned_plan_fallbacks_total";
    assert!(
        server
            .metrics_registry()
            .gather()
            .iter()
            .any(|family| family.name() == name),
        "{name} is registered"
    );
    test_util::get_counter_value(server.metrics_registry(), name, &[])
}

/// Wraps every corpus query in a materialized view, restarts so that the views
/// run their stored pins, and checks that the pins reach every LIR variant.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn lir_corpus_covers_lir() {
    let data_dir = tempfile::tempdir().unwrap();
    let pins_dir = tempfile::tempdir().unwrap();
    let harness = test_util::TestHarness::default()
        .unsafe_mode()
        .data_directory(data_dir.path())
        .with_pinned_plans_dir(pins_dir.path())
        .with_system_parameter_default("enable_load_generator_datums".into(), "true".into());

    // Each view's rows or error, keyed by schema-qualified name.
    let mut expected = BTreeMap::new();
    {
        let server = harness.clone().start_blocking();
        // Each file runs in a schema of its own, so files can reuse names.
        for (name, contents) in corpus_files() {
            let file = parse_corpus_file(&name, &contents);
            let mut client = server.connect(postgres::NoTls).unwrap();
            for sql in [
                format!("CREATE SCHEMA {name}"),
                format!("SET search_path = {name}"),
            ] {
                client.batch_execute(&sql).unwrap();
            }
            for sql in &file.setup {
                client
                    .batch_execute(sql)
                    .unwrap_or_else(|e| panic!("{name}: {sql}: {e:?}"));
            }
            for (i, Query { sql, outcome }) in file.queries.iter().enumerate() {
                let view = format!("{name}.q{i}");
                let columns = match outcome {
                    Outcome::Rows { columns } => *columns,
                    // An error record lists no column types.
                    Outcome::Error(_) => client
                        .prepare(sql)
                        .unwrap_or_else(|e| panic!("{view}: {sql}: {e:?}"))
                        .columns()
                        .len(),
                };
                // Output columns need not have distinct names, but a view's do.
                let columns = (0..columns).map(|c| format!("c{c}")).join(", ");
                client
                    .batch_execute(&format!(
                        "CREATE MATERIALIZED VIEW {view} ({columns}) AS {sql}"
                    ))
                    .unwrap_or_else(|e| panic!("{view}: {sql}: {e:?}"));
                let result = read(&mut client, &format!("SELECT * FROM {view}"));
                let direct = read(&mut client, sql);
                match outcome {
                    Outcome::Rows { .. } => {
                        assert!(result.is_ok(), "{view} returns rows: {result:?}: {sql}");
                        assert_eq!(
                            result, direct,
                            "{view} returns what its query returns: {sql}"
                        );
                    }
                    Outcome::Error(pattern) => {
                        let pattern = Regex::new(pattern).unwrap();
                        for (reader, read_result) in [("query", &direct), ("view", &result)] {
                            assert!(
                                read_result.as_ref().is_err_and(|e| pattern.is_match(e)),
                                "{view}: the {reader} fails with an error matching /{pattern}/, \
                                 not {read_result:?}: {sql}"
                            );
                        }
                    }
                }
                expected.insert(view, result);
            }
        }

        let mut client = server.connect(postgres::NoTls).unwrap();
        let items = client
            .query(
                "SELECT s.name || '.' || o.name, g.global_id
                 FROM mz_objects o
                 JOIN mz_schemas s ON o.schema_id = s.id
                 JOIN mz_internal.mz_object_global_ids g ON g.id = o.id
                 WHERE o.type IN ('materialized-view', 'index') AND o.id LIKE 'u%'",
                &[],
            )
            .unwrap();
        assert!(!items.is_empty());
        for item in items {
            let (name, id): (String, String) = (item.get(0), item.get(1));
            assert!(
                pins_dir.path().join(format!("{id}.json")).exists(),
                "{name} ({id}) has a pin"
            );
        }
        assert_eq!(fallbacks(&server), 0, "every pin was written");
    }

    // Boot loads and instantiates every pin.
    let server = harness.start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();
    assert_eq!(fallbacks(&server), 0, "every item runs its pinned plan");
    for (view, result) in &expected {
        assert_eq!(
            &read(&mut client, &format!("SELECT * FROM {view}")),
            result,
            "{view} returns the same rows or error from its pinned plan"
        );
    }

    let schema = lir_schema();
    let mut walk = VariantWalk {
        schema: &schema,
        seen: BTreeSet::new(),
    };
    for entry in fs::read_dir(pins_dir.path()).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|ext| ext == "json") {
            let pin: Value = pinned::from_json(&fs::read(&path).unwrap())
                .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            walk.container("PinnedDataflow", &pin, &path.display().to_string());
        }
    }

    let exempt_enums: BTreeSet<_> = EXEMPT_ENUMS.iter().map(|(name, _)| *name).collect();
    for name in &exempt_enums {
        assert!(
            schema
                .get(*name)
                .is_some_and(|format| format.get("ENUM").is_some()),
            "exempt enum {name} exists"
        );
    }
    for (name, variant, _) in EXEMPT_VARIANTS {
        assert!(
            schema
                .get(*name)
                .and_then(|format| format.get("ENUM"))
                .is_some_and(|variants| variants.get(*variant).is_some()),
            "exempt variant {name}::{variant} exists"
        );
    }
    let mut missing = vec![];
    for (name, format) in &schema {
        let Some(variants) = format.get("ENUM") else {
            continue;
        };
        if exempt_enums.contains(name.as_str()) {
            continue;
        }
        for variant in variants.as_object().unwrap().keys() {
            let seen = walk.seen.contains(&(name.clone(), variant.clone()));
            let exempt = EXEMPT_VARIANTS
                .iter()
                .any(|(e, v, _)| e == name && v == variant);
            assert!(
                !(seen && exempt),
                "{name}::{variant} is exempt but the corpus reaches it, so remove the exemption"
            );
            if !seen && !exempt {
                missing.push(format!("{name}::{variant}"));
            }
        }
    }
    assert!(
        missing.is_empty(),
        "no query in {CORPUS} plans to these LIR variants, so add one that does, or exempt \
         a variant that the corpus cannot reach in `EXEMPT_VARIANTS` with the reason \
         (see {CORPUS}/README.md): {missing:#?}"
    );
}
