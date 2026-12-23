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
use std::time::Duration;

use itertools::Itertools;
use mz_catalog::pinned_plans::{PinRecord, testing as pin_testing};
use mz_compute_types::plan::LIR_VERSION;
use mz_compute_types::plan::pinned::{self, PinnedDataflow};
use mz_environmentd::test_util;
use mz_ore::error::ErrorExt;
use mz_ore::retry::Retry;
use mz_persist_client::{PersistClient, ShardId};
use mz_sql_parser::ast::display::AstDisplay;
use mz_sql_parser::ast::{Raw, Statement};
use mz_sqllogictest::ast::{Mode, Output, Record, Sort};
use mz_sqllogictest::parser::Parser;
use postgres::SimpleQueryMessage;
use regex::Regex;
use serde_json::Value;

use crate::exemptions::{EXEMPT_ENUMS, EXEMPT_VARIANTS};

mod exemptions;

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
    /// The query's position, as `file:line`.
    location: String,
    sql: String,
    outcome: Outcome,
    /// The variants named in `# should cover:` comments directly above the
    /// query. Only diagnostics use them, see the corpus README.
    should_cover: Vec<Variant>,
}

/// An LIR enum variant, as enum name and variant name.
type Variant = (String, String);

/// Starts a comment that names, comma-separated, the variants the query below
/// it should cover.
const SHOULD_COVER: &str = "# should cover:";

/// What a view should return after the restart.
enum Expected {
    /// The rows that its query returned.
    Rows(Vec<Vec<Option<String>>>),
    /// An error that matches its query's pattern.
    Error(Regex),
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
    let path = format!("{CORPUS}/{name}.slt");
    let mut parser = Parser::new(&path, contents);
    let lines: Vec<_> = contents.lines().collect();
    // Indexes of the lines with a `# should cover:` comment that a query owns.
    let mut owned_claims = BTreeSet::new();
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
                // `location` is the query's first SQL line, below its header.
                let header = location.line - 2;
                assert!(
                    lines[header].starts_with("query"),
                    "{location}: the query header is on the line above"
                );
                let comments = (0..header).rev().take_while(|i| lines[*i].starts_with('#'));
                let should_cover = comments
                    .filter_map(|i| {
                        let names = lines[i].strip_prefix(SHOULD_COVER)?;
                        owned_claims.insert(i);
                        Some(names)
                    })
                    .flat_map(|names| names.split(','))
                    .map(|name| {
                        let (e, v) = name.trim().split_once("::").unwrap_or_else(|| {
                            panic!("{location}: `{name}` is not of the form Enum::Variant")
                        });
                        (e.to_owned(), v.to_owned())
                    })
                    .collect();
                file.queries.push(Query {
                    location: location.to_string(),
                    sql: sql.to_owned(),
                    outcome,
                    should_cover,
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
            other => panic!("{path}: not in the corpus dialect: {other:?}"),
        }
    }
    for (i, line) in lines.iter().enumerate() {
        assert!(
            !line.starts_with(SHOULD_COVER) || owned_claims.contains(&i),
            "{path}:{}: `{SHOULD_COVER}` comments sit directly above a query",
            i + 1
        );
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
    let required = required_variants(&lir_schema());
    let mut claimed = BTreeSet::new();
    for (name, contents) in corpus_files() {
        let file = parse_corpus_file(&name, &contents);
        assert!(!file.queries.is_empty(), "{name}: has queries");
        for query in file.queries {
            for variant in query.should_cover {
                let (e, v) = &variant;
                assert!(
                    required.contains(&variant),
                    "{}: {e}::{v} is not an LIR variant that the corpus must reach",
                    query.location
                );
                claimed.insert(variant);
            }
        }
    }
    let unclaimed: Vec<_> = required
        .difference(&claimed)
        .map(|(e, v)| format!("{e}::{v}"))
        .collect();
    assert!(
        unclaimed.is_empty(),
        "no query in {CORPUS} says that it should cover these LIR variants, so add a \
         query that plans to each, with a `{SHOULD_COVER}` comment above it, or exempt a \
         variant that the corpus cannot reach (see {CORPUS}/README.md): {unclaimed:#?}"
    );
}

/// The LIR schema at the current `LIR_VERSION`: container name to format.
fn lir_schema() -> BTreeMap<String, Value> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
        "../compute-types/tests/snapshots/lir_v{LIR_VERSION}.json"
    ));
    serde_json::from_slice(&fs::read(&path).unwrap()).unwrap()
}

/// The variants of the LIR enums that the corpus must reach: all but the
/// exempt ones.
fn required_variants(schema: &BTreeMap<String, Value>) -> BTreeSet<Variant> {
    let variants = |name: &str| schema.get(name).and_then(|format| format.get("ENUM"));
    let exempt_enums: BTreeSet<_> = EXEMPT_ENUMS.iter().map(|(name, _)| *name).collect();
    for name in &exempt_enums {
        assert!(variants(name).is_some(), "exempt enum {name} exists");
    }
    for (name, variant, _) in EXEMPT_VARIANTS {
        assert!(
            variants(name).is_some_and(|variants| variants.get(*variant).is_some()),
            "exempt variant {name}::{variant} exists"
        );
    }
    let mut required = BTreeSet::new();
    for name in schema.keys() {
        let Some(variants) = variants(name) else {
            continue;
        };
        if exempt_enums.contains(name.as_str()) {
            continue;
        }
        for variant in variants.as_object().unwrap().keys() {
            if !EXEMPT_VARIANTS
                .iter()
                .any(|(e, v, _)| e == name && v == variant)
            {
                required.insert((name.clone(), variant.clone()));
            }
        }
    }
    required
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

/// Each pin in the store at this release's LIR version, by global id.
fn pinned_records(
    server: &test_util::TestServerWithRuntime,
    persist: &PersistClient,
    shard_id: ShardId,
) -> BTreeMap<String, PinnedDataflow> {
    server
        .runtime()
        .block_on(pin_testing::records(persist, shard_id))
        .into_iter()
        .filter_map(|((id, lir_version), record)| match record {
            Ok(PinRecord::Pinned(pin)) if lir_version == LIR_VERSION => Some((id.to_string(), pin)),
            _ => None,
        })
        .collect()
}

/// Wraps every corpus query in a materialized view, restarts so that the views
/// run their stored pins, and checks that the pins reach every LIR variant.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn lir_corpus_covers_lir() {
    let data_dir = tempfile::tempdir().unwrap();
    let harness = test_util::TestHarness::default()
        .unsafe_mode()
        .data_directory(data_dir.path())
        .with_pinned_plan_instantiation()
        .with_system_parameter_default("enable_load_generator_datums".into(), "true".into());

    // What each view should return, keyed by schema-qualified name.
    let mut expected = BTreeMap::new();
    // The locations of the queries that should cover each variant.
    let mut should_cover: BTreeMap<Variant, Vec<String>> = BTreeMap::new();
    // Each pinned item's schema-qualified name, keyed by global id.
    let mut items = BTreeMap::new();
    {
        let server = harness.clone().start_blocking();
        // The views and indexes go on a cluster without replicas, so that they
        // first compute after the restart, from their pins. A view that
        // computed before it would seal if its input is finite, as constants
        // and DATUMS are, and its reads after the restart would come from
        // persist, not from its pin.
        server
            .connect(postgres::NoTls)
            .unwrap()
            .batch_execute("CREATE CLUSTER corpus (SIZE 'scale=1,workers=1', REPLICATION FACTOR 0)")
            .unwrap();
        // Each file runs in a schema of its own, so files can reuse names.
        for (name, contents) in corpus_files() {
            let file = parse_corpus_file(&name, &contents);
            // `direct` runs the queries themselves, and sources, on the default
            // cluster. `pinned` creates the items that are pinned.
            let mut direct = server.connect(postgres::NoTls).unwrap();
            direct
                .batch_execute(&format!("CREATE SCHEMA {name}"))
                .unwrap();
            let mut pinned = server.connect(postgres::NoTls).unwrap();
            for client in [&mut direct, &mut pinned] {
                client
                    .batch_execute(&format!("SET search_path = {name}"))
                    .unwrap();
            }
            pinned.batch_execute("SET cluster = corpus").unwrap();
            for sql in &file.setup {
                let client = match parse_one(&name, sql) {
                    Statement::CreateIndex(_) => &mut pinned,
                    _ => &mut direct,
                };
                client
                    .batch_execute(sql)
                    .unwrap_or_else(|e| panic!("{name}: {sql}: {e:?}"));
            }
            for (i, query) in file.queries.iter().enumerate() {
                let Query { sql, outcome, .. } = query;
                for variant in &query.should_cover {
                    should_cover
                        .entry(variant.clone())
                        .or_default()
                        .push(query.location.clone());
                }
                let view = format!("{name}.q{i}");
                let columns = match outcome {
                    Outcome::Rows { columns } => *columns,
                    // An error record lists no column types.
                    Outcome::Error(_) => direct
                        .prepare(sql)
                        .unwrap_or_else(|e| panic!("{view}: {sql}: {e:?}"))
                        .columns()
                        .len(),
                };
                // Output columns need not have distinct names, but a view's do.
                let columns = (0..columns).map(|c| format!("c{c}")).join(", ");
                pinned
                    .batch_execute(&format!(
                        "CREATE MATERIALIZED VIEW {view} ({columns}) AS {sql}"
                    ))
                    .unwrap_or_else(|e| panic!("{view}: {sql}: {e:?}"));
                let result = read(&mut direct, sql);
                let expectation = match outcome {
                    Outcome::Rows { .. } => Expected::Rows(
                        result.unwrap_or_else(|e| panic!("{view}: the query fails: {e}: {sql}")),
                    ),
                    Outcome::Error(pattern) => {
                        let pattern = Regex::new(pattern).unwrap();
                        assert!(
                            result.as_ref().is_err_and(|e| pattern.is_match(e)),
                            "{view}: the query fails with an error matching /{pattern}/, not \
                             {result:?}: {sql}"
                        );
                        Expected::Error(pattern)
                    }
                };
                expected.insert(view, (sql.clone(), expectation));
            }
        }

        let mut client = server.connect(postgres::NoTls).unwrap();
        let rows = client
            .query(
                "SELECT s.name || '.' || o.name, g.global_id
                 FROM mz_objects o
                 JOIN mz_schemas s ON o.schema_id = s.id
                 JOIN mz_internal.mz_object_global_ids g ON g.id = o.id
                 WHERE o.type IN ('materialized-view', 'index') AND o.id LIKE 'u%'",
                &[],
            )
            .unwrap();
        assert!(!rows.is_empty());
        for row in rows {
            let (name, id): (String, String) = (row.get(0), row.get(1));
            items.insert(id, name);
        }
        // Records land after the DDL that creates their item returns.
        let (persist, shard_id) = server.pinned_plan_shard();
        Retry::default()
            .max_duration(Duration::from_secs(120))
            .retry(|_state| {
                let pins = pinned_records(&server, &persist, shard_id);
                let unpinned: Vec<_> = items
                    .iter()
                    .filter(|(id, _)| !pins.contains_key(*id))
                    .collect();
                if unpinned.is_empty() {
                    Ok(())
                } else {
                    Err(format!("{unpinned:?}"))
                }
            })
            .unwrap_or_else(|unpinned| panic!("items without pins: {unpinned}"));
        assert_eq!(fallbacks(&server), 0, "every pin was written");
    }

    // Boot loads every pin, and the replica instantiates them.
    let server = harness.start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();
    client
        .batch_execute("ALTER CLUSTER corpus SET (REPLICATION FACTOR 1)")
        .unwrap();
    for (view, (sql, expectation)) in &expected {
        let result = read(&mut client, &format!("SELECT * FROM {view}"));
        match expectation {
            Expected::Rows(rows) => assert_eq!(
                result.as_ref(),
                Ok(rows),
                "{view} returns from its pinned plan what its query returned: {sql}"
            ),
            Expected::Error(pattern) => assert!(
                result.as_ref().is_err_and(|e| pattern.is_match(e)),
                "{view} fails from its pinned plan with an error matching /{pattern}/, not \
                 {result:?}: {sql}"
            ),
        }
    }
    assert_eq!(fallbacks(&server), 0, "every item runs its pinned plan");

    // The items that reach each variant.
    let schema = lir_schema();
    let mut reached: BTreeMap<Variant, BTreeSet<String>> = BTreeMap::new();
    let (persist, shard_id) = server.pinned_plan_shard();
    for (id, pin) in pinned_records(&server, &persist, shard_id) {
        let item = items.get(&id).cloned().unwrap_or_else(|| id.clone());
        // The walk reads the pin's serialized form, as the schema registry
        // describes it.
        let pin: Value =
            pinned::from_json(&pinned::to_json(&pin)).unwrap_or_else(|e| panic!("{item}: {e}"));
        let mut walk = VariantWalk {
            schema: &schema,
            seen: BTreeSet::new(),
        };
        walk.container("PinnedDataflow", &pin, &item);
        for variant in walk.seen {
            reached.entry(variant).or_default().insert(item.clone());
        }
    }

    for (name, variant, _) in EXEMPT_VARIANTS {
        assert!(
            !reached.contains_key(&(name.to_string(), variant.to_string())),
            "{name}::{variant} is exempt but the corpus reaches it, so remove the exemption"
        );
    }
    let missing: Vec<_> = required_variants(&schema)
        .into_iter()
        .filter(|variant| !reached.contains_key(variant))
        .map(|variant| {
            let claims = should_cover.get(&variant).map_or(String::new(), |queries| {
                format!(", which {} should cover", queries.join(" and "))
            });
            format!("{}::{}{claims}", variant.0, variant.1)
        })
        .collect();
    assert!(
        missing.is_empty(),
        "the pins reach none of these LIR variants. If a planning change altered the queries \
         that should cover one, change them, or add a query that plans to the variant. If no \
         query can reach it any more, exempt it (see {CORPUS}/README.md): {missing:#?}"
    );
}
