// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Project compilation, graph assembly, and deployment analysis.
//!
//! This module defines the compile contract for a Materialize project rooted on
//! disk. The result of compilation is an [`ir::graph::Project`].
//!
//! Compilation has two behavioral layers:
//!
//! 1. **Object compilation** — each logical object is discovered from source
//!    files, parsed, validated, and normalized independently. These object-local
//!    results are the unit of parallelism and the unit of persistent cache reuse.
//! 2. **Graph assembly** — the current object set is assembled into a compiled
//!    project and then into a dependency-aware project graph, where cross-object
//!    constraints and deployment ordering are enforced.
//!
//! The project module is organized by compiler responsibility:
//!
//! - **`compiler`** — compile orchestration, object validation, incremental
//!   caching, and assembly
//! - **`syntax`** — source-file discovery, parsed input structures, parser
//!   integration, profile variants, and variable substitution
//! - **`resolve`** — name qualification, normalization, and lowering transforms
//! - **`analysis`** — dependency extraction, topology, deployment snapshots,
//!   dirty propagation, and graph-wide validations
//! - **`ir`** — semantic identifiers, compiled project IR, and dependency graph IR
//!
//! [`plan_sync()`] is the canonical synchronous compiler entrypoint. It uses the
//! incremental compiler in [`compiler`] to reuse persisted object artifacts
//! across invocations. [`plan()`] is an async wrapper that runs this compile
//! contract on a blocking thread pool.
//!
//! The sibling modules in `analysis/` operate on the assembled project graph to
//! answer deployment questions such as which objects changed, which downstream
//! objects must be restaged, and whether runtime cluster rules are satisfied.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

pub(crate) mod analysis;
pub(crate) mod ast;
pub(crate) mod clusters;
pub(crate) mod compiler;
pub(crate) mod error;
pub(crate) mod ir;
pub(crate) mod network_policies;
pub(crate) mod resolve;
pub(crate) mod roles;
pub(crate) mod syntax;

// Re-export commonly used types
pub(crate) use ir::graph::ModStatement;

/// A `(database_name, schema_name)` pair identifying a schema within a project.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize)]
pub struct SchemaQualifier {
    pub database: String,
    pub schema: String,
}

impl SchemaQualifier {
    pub fn new(database: String, schema: String) -> Self {
        Self { database, schema }
    }

    /// Collect the distinct `(database, schema)` pairs from a slice of objects.
    pub fn collect_from(objs: &[&ir::graph::DatabaseObject]) -> BTreeSet<Self> {
        objs.iter()
            .map(|obj| {
                Self::new(
                    obj.id.expect_database().to_string(),
                    obj.id.schema().to_string(),
                )
            })
            .collect()
    }
}

/// Async wrapper around [`plan_sync`] that runs the CPU-bound compiler on a
/// blocking thread pool.
pub(crate) async fn plan(
    root: PathBuf,
    profile: Option<String>,
    profile_suffix: Option<String>,
    variables: BTreeMap<String, String>,
    fs: crate::fs::FileSystem,
) -> Result<ir::graph::Project, error::ProjectError> {
    mz_ore::task::spawn_blocking(
        || "project::plan",
        move || {
            plan_sync(
                &fs,
                root,
                profile.as_deref(),
                profile_suffix.as_deref(),
                &variables,
            )
        },
    )
    .await
}

#[cfg(test)]
mod plan_tests {
    use super::*;

    /// Write `files` under `models/app/public/` of a new project.
    fn project_with(files: &[(&str, &str)]) -> tempfile::TempDir {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("models/app/public");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(root.path().join("project.toml"), "").unwrap();
        for (name, sql) in files {
            std::fs::write(dir.join(name), sql).unwrap();
        }
        root
    }

    fn compile(
        root: &tempfile::TempDir,
        profile: Option<&str>,
        variables: &[(&str, &str)],
    ) -> Result<ir::graph::Project, error::ProjectError> {
        let variables = variables
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect();
        plan_sync(
            &crate::fs::FileSystem::new(),
            root.path(),
            profile,
            None,
            &variables,
        )
    }

    /// The SQL of the project's only object.
    fn only_stmt(project: &ir::graph::Project) -> String {
        let objects: Vec<_> = project.iter_objects().collect();
        assert_eq!(objects.len(), 1);
        objects[0].typed_object.stmt.to_string()
    }

    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn view_override_wins_over_the_default_file() {
        let root = project_with(&[
            ("v.sql", "CREATE VIEW v AS SELECT 'default' AS a;"),
            ("v#uk.sql", "CREATE VIEW v AS SELECT 'uk' AS a;"),
            ("v#us.sql", "CREATE VIEW v AS SELECT 'us' AS a;"),
        ]);
        for (profile, expected) in [
            (Some("uk"), "'uk'"),
            (Some("au"), "'default'"),
            (None, "'default'"),
        ] {
            let project = compile(&root, profile, &[]).unwrap();
            assert!(only_stmt(&project).contains(expected), "{profile:?}");
        }
    }

    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn undefined_variable_fails_only_the_active_variant() {
        let root = project_with(&[
            ("v.sql", "CREATE VIEW v AS SELECT 'default' AS a;"),
            ("v#uk.sql", "CREATE VIEW v AS SELECT :'uk_only' AS a;"),
        ]);
        let au = compile(&root, Some("au"), &[]).unwrap();
        assert!(only_stmt(&au).contains("'default'"));

        let err = compile(&root, Some("uk"), &[]).unwrap_err();
        assert!(err.to_string().contains("uk_only"), "{err}");
        let uk = compile(&root, Some("uk"), &[("uk_only", "x")]).unwrap();
        assert!(only_stmt(&uk).contains("'x'"));
    }

    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn view_override_cannot_change_statement_type() {
        let root = project_with(&[
            ("v.sql", "CREATE VIEW v AS SELECT 1 AS a;"),
            (
                "v#uk.sql",
                "CREATE MATERIALIZED VIEW v IN CLUSTER c AS SELECT 1 AS a;",
            ),
        ]);
        assert!(compile(&root, Some("au"), &[]).is_err());
    }

    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn object_without_matching_variant_is_recorded_with_its_tags() {
        let root = project_with(&[
            ("v#uk.sql", "CREATE VIEW v AS SELECT 1 AS a;"),
            ("v#us.sql", "CREATE VIEW v AS SELECT 2 AS a;"),
        ]);
        let project = compile(&root, Some("au"), &[]).unwrap();
        assert_eq!(project.iter_objects().count(), 0);
        assert_eq!(
            project.other_profile_objects,
            BTreeMap::from([(
                "app.public.v".parse().unwrap(),
                vec!["uk".to_string(), "us".to_string()]
            )])
        );
    }

    /// Overlay content replaces what's on disk: a project whose disk SQL would
    /// fail to parse compiles cleanly when an overlay provides valid SQL for
    /// the same file.
    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn plan_sync_uses_overlay_content() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join("project.toml"),
            "[project]\nname = \"t\"\n",
        )
        .unwrap();
        let model_dir = root.path().join("models/mydb/public");
        std::fs::create_dir_all(&model_dir).unwrap();
        let sql_path = model_dir.join("foo.sql");
        // Disk version is unparseable.
        std::fs::write(&sql_path, "THIS IS NOT VALID SQL").unwrap();

        // Without overlay, planning fails.
        let fs = crate::fs::FileSystem::new();
        assert!(
            plan_sync(&fs, root.path(), None, None, &Default::default()).is_err(),
            "disk-only plan should fail on unparseable SQL"
        );

        // With overlay supplying valid SQL for that path, planning succeeds.
        let mut overlay = BTreeMap::new();
        overlay.insert(sql_path, "CREATE VIEW foo AS SELECT 1 AS x;\n".to_string());
        let fs = crate::fs::FileSystem::with_overlay(overlay);
        let project = plan_sync(&fs, root.path(), None, None, &Default::default())
            .expect("overlay should supply parseable SQL");

        let id = ir::object_id::ObjectId::new(
            "mydb".to_string(),
            "public".to_string(),
            "foo".to_string(),
        );
        assert!(
            project.find_object(&id).is_some(),
            "overlay-defined view should be present in planned project"
        );
    }

    /// With a profile_suffix active, an object whose CREATE statement qualifies
    /// itself with the unsuffixed directory name still validates: the user
    /// writes the canonical database name in their SQL and the suffix is
    /// applied during assembly. The compiled statement and its ObjectId both
    /// carry the suffixed database name.
    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn plan_sync_with_profile_suffix_compiles_unsuffixed_qualified_name() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("project.toml"), "").unwrap();
        let schema_dir = root.path().join("models/mydb/public");
        std::fs::create_dir_all(&schema_dir).unwrap();
        // User writes the unsuffixed directory-derived database name.
        std::fs::write(
            schema_dir.join("foo.sql"),
            "CREATE VIEW mydb.public.foo AS SELECT 1 AS x;\n",
        )
        .unwrap();

        let fs = crate::fs::FileSystem::new();
        let project = plan_sync(&fs, root.path(), None, Some("_dev"), &Default::default())
            .expect("unsuffixed qualified name should validate when suffix is active");

        let id = ir::object_id::ObjectId::new(
            "mydb_dev".to_string(),
            "public".to_string(),
            "foo".to_string(),
        );
        let obj = project
            .find_object(&id)
            .expect("planned project should expose object under suffixed database");
        let ident = obj.typed_object.stmt.ident();
        assert_eq!(
            ident
                .database
                .as_ref()
                .map(mz_sql_parser::ast::Ident::as_str),
            Some("mydb_dev"),
            "compiled CREATE statement should carry the suffixed database name",
        );
    }

    /// Cross-database references inside a view body that target another
    /// project-owned database get rewritten to the suffixed form alongside the
    /// owning database, so the resulting SQL is internally consistent.
    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn plan_sync_with_profile_suffix_rewrites_cross_database_dependencies() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("project.toml"), "").unwrap();

        // Base table in db_a.
        let a_dir = root.path().join("models/db_a/public");
        std::fs::create_dir_all(&a_dir).unwrap();
        std::fs::write(
            a_dir.join("base.sql"),
            "CREATE TABLE db_a.public.base (id INT);\n",
        )
        .unwrap();

        // View in db_b that references db_a.public.base by its unsuffixed name.
        let b_dir = root.path().join("models/db_b/public");
        std::fs::create_dir_all(&b_dir).unwrap();
        std::fs::write(
            b_dir.join("derived.sql"),
            "CREATE VIEW db_b.public.derived AS SELECT id FROM db_a.public.base;\n",
        )
        .unwrap();

        let fs = crate::fs::FileSystem::new();
        let project = plan_sync(&fs, root.path(), None, Some("_dev"), &Default::default())
            .expect("cross-database references should compile under a profile suffix");

        let derived_id = ir::object_id::ObjectId::new(
            "db_b_dev".to_string(),
            "public".to_string(),
            "derived".to_string(),
        );
        let derived = project
            .find_object(&derived_id)
            .expect("derived view should appear under the suffixed database");

        // The dependency edge should target the *suffixed* db_a, not the
        // raw name the user wrote in the SELECT body.
        let base_id = ir::object_id::ObjectId::new(
            "db_a_dev".to_string(),
            "public".to_string(),
            "base".to_string(),
        );
        assert!(
            derived.dependencies.contains(&base_id),
            "cross-database dependency should be rewritten to the suffixed name; \
             got {:?}",
            derived.dependencies,
        );

        // The serialized statement body should mention the suffixed reference,
        // not the original one written by the user. (Catches regressions where
        // the AST rewrite skips the body or the statement's own name.)
        // The unsuffixed "db_a.public.base" cannot appear as a substring of
        // "db_a_dev.public.base" — the `_dev` interrupts the match — so a plain
        // `contains` check is enough to assert the original name is gone.
        let serialized = derived.typed_object.stmt.to_string();
        assert!(
            serialized.contains("db_a_dev.public.base"),
            "body should reference the suffixed db_a; got: {serialized}",
        );
        assert!(
            !serialized.contains("db_a.public.base"),
            "body should not retain the original db_a name; got: {serialized}",
        );
        assert!(
            serialized.contains("db_b_dev.public.derived"),
            "statement's own name should be suffixed; got: {serialized}",
        );
    }

    /// A cluster name that overflows the identifier length limit once the
    /// profile suffix is appended surfaces as a compile error, not a panic.
    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn plan_sync_cluster_name_too_long_after_suffix_errors() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("project.toml"), "").unwrap();
        let schema_dir = root.path().join("models/mydb/public");
        std::fs::create_dir_all(&schema_dir).unwrap();
        let long_cluster = "c".repeat(250);
        std::fs::write(
            schema_dir.join("v.sql"),
            format!(
                "CREATE MATERIALIZED VIEW mydb.public.v IN CLUSTER {long_cluster} AS SELECT 1 AS x;\n"
            ),
        )
        .unwrap();

        let fs = crate::fs::FileSystem::new();
        let err = plan_sync(
            &fs,
            root.path(),
            None,
            Some("__staging"),
            &Default::default(),
        )
        .expect_err("over-length suffixed cluster name must error, not panic");
        assert!(
            err.to_string().contains("too long"),
            "error should explain the length overflow; got: {err}",
        );
    }

    /// A supporting statement that references an object with too many
    /// qualification levels is reported as a validation error, not a panic.
    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn plan_sync_overqualified_reference_errors() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("project.toml"), "").unwrap();
        let schema_dir = root.path().join("models/mydb/public");
        std::fs::create_dir_all(&schema_dir).unwrap();
        std::fs::write(
            schema_dir.join("t.sql"),
            "CREATE TABLE mydb.public.t (id INT);\n\
             COMMENT ON COLUMN mydb.public.t.extra.id IS 'bad';\n",
        )
        .unwrap();

        let fs = crate::fs::FileSystem::new();
        let result = plan_sync(&fs, root.path(), None, None, &Default::default());
        assert!(
            result.is_err(),
            "over-qualified column reference must be a validation error, not a panic",
        );
    }

    /// A cross-database reference to a database whose name is not bare (needs
    /// SQL quoting, e.g. `café`) still gets its profile suffix. The name-map
    /// lookup must key off the raw identifier, not its quoted `Display` form.
    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn plan_sync_profile_suffix_suffixes_non_bare_database_name() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("project.toml"), "").unwrap();

        let a_dir = root.path().join("models/café/public");
        std::fs::create_dir_all(&a_dir).unwrap();
        std::fs::write(
            a_dir.join("base.sql"),
            "CREATE TABLE \"café\".public.base (id INT);\n",
        )
        .unwrap();

        let b_dir = root.path().join("models/app/public");
        std::fs::create_dir_all(&b_dir).unwrap();
        std::fs::write(
            b_dir.join("derived.sql"),
            "CREATE VIEW app.public.derived AS SELECT id FROM \"café\".public.base;\n",
        )
        .unwrap();

        let fs = crate::fs::FileSystem::new();
        let project = plan_sync(&fs, root.path(), None, Some("_dev"), &Default::default())
            .expect("non-bare cross-database reference should compile under a profile suffix");

        let derived = project
            .find_object(&ir::object_id::ObjectId::new(
                "app_dev".to_string(),
                "public".to_string(),
                "derived".to_string(),
            ))
            .expect("derived view should appear under the suffixed database");

        assert!(
            derived.dependencies.contains(&ir::object_id::ObjectId::new(
                "café_dev".to_string(),
                "public".to_string(),
                "base".to_string(),
            )),
            "non-bare database reference should be suffixed; got {:?}",
            derived.dependencies,
        );
    }

    /// A supporting statement on an unqualified object must still be rejected
    /// when it targets a different schema than the file's object.
    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn plan_sync_rejects_wrong_schema_grant_on_unqualified_object() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("project.toml"), "").unwrap();
        let dir = root.path().join("models/app/ingest");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("users.sql"),
            "CREATE TABLE users (id INT);\n\
             GRANT SELECT ON TABLE other_schema.users TO some_role;\n",
        )
        .unwrap();

        let fs = crate::fs::FileSystem::new();
        let result = plan_sync(&fs, root.path(), None, None, &Default::default());
        assert!(
            result.is_err(),
            "grant targeting a different schema than the file's object must be rejected",
        );
    }

    /// The same-schema control still validates: an unqualified object with a
    /// grant on its own (unqualified) name compiles cleanly.
    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn plan_sync_accepts_same_schema_grant_on_unqualified_object() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("project.toml"), "").unwrap();
        let dir = root.path().join("models/app/ingest");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("users.sql"),
            "CREATE TABLE users (id INT);\n\
             GRANT SELECT ON TABLE users TO some_role;\n",
        )
        .unwrap();

        let fs = crate::fs::FileSystem::new();
        plan_sync(&fs, root.path(), None, None, &Default::default())
            .expect("grant on the file's own object should validate");
    }
}

/// Compile a project root into a planned deployment representation.
///
/// Behaviorally, this function:
///
/// - discovers project-owned objects and mod statements
/// - reuses any valid persisted object artifacts for the active compile context
/// - recompiles cache misses in parallel
/// - assembles the current typed project and lowers it into a planned project
///
/// The returned plan is defined by the project sources, the active profile
/// configuration, and the compile-time variable bindings. Cached artifacts may
/// accelerate evaluation, but they do not change the result.
pub(crate) fn plan_sync<P: AsRef<Path>>(
    fs: &crate::fs::FileSystem,
    root: P,
    profile: Option<&str>,
    profile_suffix: Option<&str>,
    variables: &BTreeMap<String, String>,
) -> Result<ir::graph::Project, error::ProjectError> {
    compiler::compile_sync(fs, root, profile, profile_suffix, variables)
}
