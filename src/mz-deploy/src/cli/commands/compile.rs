// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Compile command — validate project and show deployment plan.
//!
//! Compiles the project through a multi-stage pipeline:
//!
//! 1. **Parse** — Load and parse SQL files from the project directory.
//! 2. **Validate** — Check project structure and dependencies.
//! 3. **Build graph** — Assemble the dependency-aware project graph.
//! 4. **Typecheck** — Incrementally validate SQL against Materialize. Only
//!    objects whose definitions changed since the last build are re-validated;
//!    unchanged builds skip typechecking entirely.
//! 5. **Display** — Print the deployment plan with dependencies and SQL.

use crate::cli::progress;
use crate::cli::{CliError, ColumnMismatch, ColumnShape};
use crate::config::Settings;
use crate::project::compiler::typecheck;
use crate::project::ir::graph::Project;
use crate::project::ir::object_id::ObjectId;
use crate::project::syntax::profile_files::parse_file_stem;
use crate::types::{ObjectKind, Types};
use crate::{project, verbose};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Instant;

/// Compile and validate the project, showing the deployment plan.
///
/// This command:
/// - Loads and parses SQL files from the project directory
/// - Validates the project structure and dependencies
/// - Type-checks SQL statements (incremental when possible)
/// - Displays the deployment plan including dependencies and SQL statements
///
/// Type checking uses compiler-owned incremental artifacts to identify dirty
/// runtime objects. Dependencies are restored lazily, and unchanged builds
/// skip type checking entirely.
///
/// # Arguments
/// * `settings` - Resolved project and profile configuration
/// * `show_progress` - If true, displays progress indicators during compilation
///
/// # Returns
/// Compiled planned project ready for deployment
///
/// # Errors
/// Returns `CliError::Project` if compilation or validation fails
pub async fn run(settings: &Settings, show_progress: bool) -> Result<Project, CliError> {
    run_with_fs(settings, show_progress, crate::fs::FileSystem::new()).await
}

/// Like [`run`] but uses the provided [`crate::fs::FileSystem`] (typically an
/// overlay built from unsaved editor buffers) instead of constructing a
/// disk-only one.
pub(crate) async fn run_with_fs(
    settings: &Settings,
    show_progress: bool,
    fs: crate::fs::FileSystem,
) -> Result<Project, CliError> {
    let settings = settings.clone();
    mz_ore::task::spawn_blocking(
        || "compile-run",
        move || run_inner(&settings, show_progress, false, fs),
    )
    .await
}

/// Compile the project without type checking.
///
/// Used by `apply` commands which create infrastructure objects that don't
/// exist yet in the database — type checking would fail because it validates
/// views against the live catalog, but the tables they reference haven't
/// been created yet.
pub async fn run_without_typecheck(
    settings: &Settings,
    show_progress: bool,
) -> Result<Project, CliError> {
    let settings = settings.clone();
    mz_ore::task::spawn_blocking(
        || "compile-run",
        move || run_inner(&settings, show_progress, true, crate::fs::FileSystem::new()),
    )
    .await
}

/// Compile every profile section of `project.toml`, and the active profile if it
/// has none, and check that each object with profile variants has the same columns
/// in all of them.
///
/// A project without profile sections compiles once with the active profile,
/// like [`run`].
///
/// # Errors
/// Returns `CliError::ProfilesFailed` with the problems of all profiles.
pub async fn run_all_profiles(settings: &Settings) -> Result<(), CliError> {
    let profiles = profiles_to_check(settings);
    if profiles.is_empty() {
        return run(settings, true).await.map(|_| ());
    }
    let settings = settings.clone();
    mz_ore::task::spawn_blocking(
        || "compile-all-profiles",
        move || run_all_profiles_inner(&settings, &profiles),
    )
    .await
}

/// The profiles for [`run_all_profiles`], or empty if there are no sections.
fn profiles_to_check(settings: &Settings) -> Vec<String> {
    let mut profiles = settings.profile_sections();
    if let Some(active) = settings.profile_name()
        && !profiles.is_empty()
        && !profiles.iter().any(|name| name == active)
    {
        profiles.push(active.to_string());
    }
    profiles
}

fn run_all_profiles_inner(settings: &Settings, profiles: &[String]) -> Result<(), CliError> {
    let start_time = Instant::now();
    print_compiling(settings);
    warn_unknown_overrides(settings);

    let fs = crate::fs::FileSystem::new();
    let mut compiled = Vec::new();
    let mut failures = Vec::new();
    let mut unused: Option<BTreeSet<ObjectId>> = None;
    for name in profiles {
        progress::action("Checking", name);
        let settings = settings.for_profile(name);
        match compile_profile(&settings, false, &fs) {
            Ok(output) => {
                if crate::log::verbose_enabled() {
                    print_verbose_details(&output.project);
                }
                // A dependency that only some regions read is not unused.
                unused = Some(match unused {
                    Some(unused) => &unused & &output.unused_dependencies,
                    None => output.unused_dependencies,
                });
                compiled.push((name.clone(), settings, output.project));
            }
            Err(error) => failures.push((name.clone(), error)),
        }
    }
    if failures.is_empty() {
        warn_unused_dependencies(&unused.unwrap_or_default());
    }

    let mismatches = find_column_mismatches(&compiled)?;
    if !failures.is_empty() || !mismatches.is_empty() {
        return Err(CliError::ProfilesFailed {
            failures,
            mismatches,
        });
    }

    progress::finished(
        &format!("compile for {} profiles", profiles.len()),
        start_time.elapsed(),
    );
    Ok(())
}

/// Find objects that resolve to different files in different profiles and do
/// not have the same column names, types, and order in all of them.
///
/// Nullability is ignored, because a region that lacks a column supplies `NULL`.
fn find_column_mismatches(
    compiled: &[(String, Settings, Project)],
) -> Result<Vec<ColumnMismatch>, CliError> {
    // Object IDs carry the profile suffix, so match objects by source location.
    let location = |path: &Path| -> Option<(PathBuf, String)> {
        let (name, _) = parse_file_stem(path.file_stem()?.to_str()?);
        Some((path.parent()?.to_path_buf(), name.to_string()))
    };
    let mut files: BTreeMap<(PathBuf, String), BTreeSet<&Path>> = BTreeMap::new();
    for (_, _, project) in compiled {
        for object in project.iter_objects() {
            let path = object.typed_object.path.as_path();
            if let Some(location) = location(path) {
                files.entry(location).or_default().insert(path);
            }
        }
    }
    files.retain(|_, paths| paths.len() > 1);
    if files.is_empty() {
        return Ok(Vec::new());
    }

    let mut shapes: BTreeMap<(PathBuf, String), Vec<ColumnShape>> = BTreeMap::new();
    for (profile, settings, project) in compiled {
        let varying: BTreeMap<ObjectId, (&Path, (PathBuf, String))> = project
            .iter_objects()
            .filter_map(|object| {
                let path = object.typed_object.path.as_path();
                let location = location(path).filter(|l| files.contains_key(l))?;
                Some((object.id.clone(), (path, location)))
            })
            .collect();
        let columns = typecheck::output_columns(
            &settings.directory,
            settings.profile_name().unwrap_or(""),
            settings.profile_suffix(),
            settings.variables(),
            project,
            &load_external_types(settings),
            &varying.keys().cloned().collect(),
        )?;
        for object in project.iter_objects() {
            if object.typed_object.stmt.kind() == ObjectKind::Table
                && varying.contains_key(&object.id)
                && !columns.contains_key(&object.id)
            {
                progress::warn(&format!(
                    "cannot compare the columns of {} in profile {profile}: run `mz-deploy lock \
                     --profile {profile}` to record them",
                    object.id
                ));
            }
        }
        for (id, columns) in columns {
            let (path, location) = &varying[&id];
            let mut columns: Vec<_> = columns.into_iter().collect();
            columns.sort_by_key(|(_, column)| column.position);
            let columns: Vec<_> = columns
                .into_iter()
                .map(|(name, column)| (name, column.r#type.to_string()))
                .collect();
            let file = path
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default();
            let shapes = shapes.entry(location.clone()).or_default();
            match shapes
                .iter_mut()
                .find(|shape| shape.file == file && shape.columns == columns)
            {
                Some(shape) => shape.profiles.push(profile.clone()),
                None => shapes.push(ColumnShape {
                    profiles: vec![profile.clone()],
                    file,
                    columns,
                }),
            }
        }
    }

    Ok(shapes
        .into_iter()
        .filter(|(_, shapes)| shapes.iter().any(|s| s.columns != shapes[0].columns))
        .map(|((directory, name), shapes)| {
            let mut parts: Vec<_> = directory
                .iter()
                .rev()
                .take(2)
                .map(|part| part.to_string_lossy().into_owned())
                .collect();
            parts.reverse();
            parts.push(name);
            ColumnMismatch {
                object: parts.join("."),
                shapes,
            }
        })
        .collect())
}

fn run_inner(
    settings: &Settings,
    show_progress: bool,
    skip_typecheck: bool,
    fs: crate::fs::FileSystem,
) -> Result<Project, CliError> {
    let start_time = Instant::now();

    if show_progress {
        print_compiling(settings);
        warn_unknown_overrides(settings);
    }

    let output = compile_profile(settings, skip_typecheck, &fs)?;
    warn_unused_dependencies(&output.unused_dependencies);

    if show_progress && crate::log::verbose_enabled() {
        print_verbose_details(&output.project);
    }

    if show_progress {
        let total_duration = start_time.elapsed();
        progress::finished("compile", total_duration);
    }

    Ok(output.project)
}

struct CompileOutput {
    project: Project,
    /// Dependencies declared in `project.toml` that the profile does not read.
    unused_dependencies: BTreeSet<ObjectId>,
}

/// Compile the project for the active profile.
fn compile_profile(
    settings: &Settings,
    skip_typecheck: bool,
    fs: &crate::fs::FileSystem,
) -> Result<CompileOutput, CliError> {
    let project = project::plan_sync(
        fs,
        settings.directory.clone(),
        settings.profile_name(),
        settings.profile_suffix(),
        settings.variables(),
    )?;

    let validation = project::analysis::deps::validate_dependencies(
        &settings.dependencies()?,
        &project.external_dependencies,
    );

    if !validation.undeclared.is_empty() {
        let undeclared: Vec<_> = validation.undeclared.into_iter().collect();
        let other_profiles: Vec<_> = undeclared
            .iter()
            .filter_map(|id| {
                let tags = project.other_profile_objects.get(id)?;
                Some((id.clone(), tags.clone()))
            })
            .collect();
        if !other_profiles.is_empty() {
            return Err(CliError::DefinedForOtherProfiles {
                profile: settings.profile_name().map(|name| name.to_string()),
                objects: other_profiles,
            });
        }
        return Err(CliError::UndeclaredDependencies { undeclared });
    }

    if !skip_typecheck {
        typecheck_project(settings, &project)?;
    }

    Ok(CompileOutput {
        project,
        unused_dependencies: validation.unused,
    })
}

fn print_compiling(settings: &Settings) {
    let canonical = settings.directory.canonicalize();
    let shown = canonical.as_deref().unwrap_or(&settings.directory);
    progress::action("Compiling", &shown.display().to_string());
}

fn warn_unknown_overrides(settings: &Settings) {
    for path in settings.unknown_override_files() {
        progress::warn(&format!(
            "{} matches no profile section in project.toml",
            path.strip_prefix(&settings.directory)
                .unwrap_or(&path)
                .display()
        ));
    }
}

fn warn_unused_dependencies(unused: &BTreeSet<ObjectId>) {
    for dep in unused {
        progress::warn(&format!(
            "unused dependency: \"{}\" is declared in project.toml but not referenced",
            dep
        ));
    }
}

fn load_external_types(settings: &Settings) -> Types {
    crate::types::load_types_lock(&settings.directory, settings.profile_name()).unwrap_or_default()
}

/// Perform type checking using the in-process catalog backend.
fn typecheck_project(settings: &Settings, planned_project: &Project) -> Result<(), CliError> {
    let directory = &settings.directory;
    let (_, stats) = typecheck::run(
        directory,
        settings.profile_name().unwrap_or(""),
        settings.profile_suffix(),
        settings.variables(),
        planned_project,
        load_external_types(settings),
    )?;
    crate::verbose!(
        "typecheck: ran={} skipped={} schema_stable={} schema_changed={}",
        stats.ran,
        stats.skipped,
        stats.schema_stable,
        stats.schema_changed,
    );

    Ok(())
}

/// Print verbose details about the project (only shown with VERBOSE env var)
fn print_verbose_details(planned_project: &Project) {
    print_external_dependencies(planned_project);
    print_cluster_dependencies(planned_project);
    print_dependency_graph(planned_project);
}

/// Prints dependencies that are referenced but not declared in this project tree.
///
/// These are the objects operators must provision externally before deployment.
fn print_external_dependencies(planned_project: &Project) {
    if planned_project.external_dependencies.is_empty() {
        return;
    }
    verbose!("\nExternal Dependencies (not defined in this project):");
    let mut external: Vec<_> = planned_project.external_dependencies.iter().collect();
    external.sort();
    for dep in external {
        verbose!("  - {}", dep);
    }
}

/// Prints cluster prerequisites inferred from object and index definitions.
fn print_cluster_dependencies(planned_project: &Project) {
    if planned_project.cluster_dependencies.is_empty() {
        return;
    }
    verbose!("\nCluster Dependencies:");
    let mut clusters: Vec<_> = planned_project.cluster_dependencies.iter().collect();
    clusters.sort_by_key(|c| &c.name);
    for cluster in clusters {
        verbose!("  - {}", cluster.name);
    }
}

/// Prints per-object dependency edges for troubleshooting deployment ordering.
///
/// External dependencies are annotated inline to separate project-internal edges
/// from dependencies that are expected to pre-exist.
fn print_dependency_graph(planned_project: &Project) {
    verbose!("\nDependency Graph:");
    for (object_id, deps) in &planned_project.dependency_graph {
        if deps.is_empty() {
            continue;
        }
        verbose!("  {} depends on:", object_id);
        for dep in deps {
            if planned_project.external_dependencies.contains(dep) {
                verbose!("    - {} (external)", dep);
            } else {
                verbose!("    - {}", dep);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const REGIONS: &str = r#"
        [au_dev]
        profile_suffix = "_dev"
        [au_prod]
        [uk_prod.variables]
        uk_only = "x"
    "#;

    fn compile_all(project_toml: &str, files: &[(&str, &str)]) -> Result<(), CliError> {
        compile_all_in(&tempfile::tempdir().unwrap(), project_toml, files)
    }

    fn compile_all_in(
        root: &tempfile::TempDir,
        project_toml: &str,
        files: &[(&str, &str)],
    ) -> Result<(), CliError> {
        let models = root.path().join("models/app");
        std::fs::write(root.path().join("project.toml"), project_toml).unwrap();
        for (name, sql) in files {
            let path = models.join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, sql).unwrap();
        }
        let settings = Settings::load(root.path().to_path_buf(), None, None, false, None).unwrap();
        run_all_profiles_inner(&settings, &profiles_to_check(&settings))
    }

    fn unwrap_failed(
        result: Result<(), CliError>,
    ) -> (Vec<(String, CliError)>, Vec<ColumnMismatch>) {
        match result {
            Err(CliError::ProfilesFailed {
                failures,
                mismatches,
            }) => (failures, mismatches),
            other => panic!("expected ProfilesFailed, got {other:?}"),
        }
    }

    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn variants_with_equal_columns_pass() {
        // The variants differ in nullability and in the variables they use.
        compile_all(
            REGIONS,
            &[
                (
                    "core/v.sql",
                    "CREATE VIEW v AS SELECT 1 AS id, 'a'::text AS s;",
                ),
                (
                    "core/v#uk_prod.sql",
                    "CREATE VIEW v AS WITH c AS (SELECT :'uk_only'::text AS x) \
                     SELECT 1 AS id, NULL::text AS s FROM c;",
                ),
            ],
        )
        .unwrap();
    }

    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn renamed_retyped_and_reordered_columns_are_mismatches() {
        for uk in [
            "SELECT 1 AS id, 'a'::text AS state",
            "SELECT 1::bigint AS id, 'a'::text AS s",
            "SELECT 'a'::text AS s, 1 AS id",
            "SELECT 1 AS id",
        ] {
            let result = compile_all(
                REGIONS,
                &[
                    (
                        "core/v.sql",
                        "CREATE VIEW v AS SELECT 1 AS id, 'a'::text AS s;",
                    ),
                    ("core/v#uk_prod.sql", &format!("CREATE VIEW v AS {uk};")),
                ],
            );
            let (failures, mismatches) = unwrap_failed(result);
            assert!(failures.is_empty());
            assert_eq!(mismatches.len(), 1, "{uk}");
            assert_eq!(mismatches[0].object, "app.core.v");
        }
    }

    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn mismatch_groups_profiles_that_share_a_file() {
        let result = compile_all(
            REGIONS,
            &[
                (
                    "core/v.sql",
                    "CREATE VIEW v AS SELECT 1 AS id, 'a'::text AS status;",
                ),
                (
                    "core/v#uk_prod.sql",
                    "CREATE VIEW v AS SELECT 1 AS id, 'a'::text AS state;",
                ),
            ],
        );
        let (_, mismatches) = unwrap_failed(result);
        assert_eq!(
            mismatches[0].to_string(),
            "app.core.v has different columns across profiles\n  \
             au_dev, au_prod (v.sql): id int4, status text\n  \
             uk_prod (v#uk_prod.sql): id int4, state text"
        );
    }

    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn table_variants_are_compared() {
        let result = compile_all(
            REGIONS,
            &[
                ("raw/t.sql", "CREATE TABLE t (id int);"),
                ("raw/t#uk_prod.sql", "CREATE TABLE t (id bigint);"),
            ],
        );
        let (_, mismatches) = unwrap_failed(result);
        assert_eq!(mismatches[0].object, "app.raw.t");
    }

    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn locked_and_declared_table_types_compare_equal() {
        // The lock file spells the type `integer`, while the planner reports
        // `int4` for the table declared in the project.
        let compile_with_lock = |locked_type: &str| {
            let root = tempfile::tempdir().unwrap();
            std::fs::write(
                root.path().join("types.au_prod.lock"),
                format!(
                    "version = 1\n[[table]]\nname = \"app.raw.t\"\ncolumns = [\n    \
                     {{ name = \"id\", type = \"{locked_type}\", nullable = true }},\n]\n"
                ),
            )
            .unwrap();
            compile_all_in(
                &root,
                REGIONS,
                &[
                    (
                        "raw/t.sql",
                        "CREATE TABLE t FROM SOURCE app.src.s (REFERENCE public.t);",
                    ),
                    ("raw/t#uk_prod.sql", "CREATE TABLE t (id int);"),
                    (
                        "src/s.sql",
                        "CREATE SOURCE s IN CLUSTER c FROM LOAD GENERATOR AUCTION;",
                    ),
                ],
            )
        };
        compile_with_lock("integer").unwrap();
        let (_, mismatches) = unwrap_failed(compile_with_lock("bigint"));
        assert_eq!(mismatches[0].object, "app.raw.t");
    }

    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn default_profile_without_a_section_is_checked() {
        let root = tempfile::tempdir().unwrap();
        crate::config::write_mzprofile(root.path(), "us_prod").unwrap();
        let result = compile_all_in(
            &root,
            REGIONS,
            &[
                ("core/a.sql", "CREATE VIEW a AS SELECT 1 AS id;"),
                ("core/a#us_prod.sql", "CREATE VIEW a AS SELECT 1 AS other;"),
                ("core/b.sql", "CREATE VIEW b AS SELECT 1 AS id;"),
                ("core/b#us_prod.sql", "CREATE VIEW b AS SELECT nope AS id;"),
            ],
        );
        let (failures, _) = unwrap_failed(result);
        let failed: Vec<_> = failures.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(failed, ["us_prod"]);

        std::fs::remove_file(root.path().join("models/app/core/b#us_prod.sql")).unwrap();
        let (failures, mismatches) = unwrap_failed(compile_all_in(&root, REGIONS, &[]));
        assert!(failures.is_empty());
        assert_eq!(mismatches[0].object, "app.core.a");
    }

    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn failure_in_one_profile_does_not_hide_other_problems() {
        let result = compile_all(
            REGIONS,
            &[
                ("core/a.sql", "CREATE VIEW a AS SELECT 1 AS id;"),
                ("core/a#au_dev.sql", "CREATE VIEW a AS SELECT nope AS id;"),
                ("core/b.sql", "CREATE VIEW b AS SELECT 1 AS id;"),
                ("core/b#uk_prod.sql", "CREATE VIEW b AS SELECT 1 AS other;"),
            ],
        );
        let (failures, mismatches) = unwrap_failed(result);
        let failed: Vec<_> = failures.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(failed, ["au_dev"]);
        assert_eq!(mismatches.len(), 1);
        assert_eq!(mismatches[0].object, "app.core.b");
    }

    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn object_missing_from_a_profile_fails_only_if_read() {
        let only_uk = ("core/v#uk_prod.sql", "CREATE VIEW v AS SELECT 1 AS id;");
        compile_all(REGIONS, &[only_uk]).unwrap();

        let reader = ("core/r.sql", "CREATE VIEW r AS SELECT id FROM app.core.v;");
        let (failures, _) = unwrap_failed(compile_all(REGIONS, &[only_uk, reader]));
        let failed: Vec<_> = failures.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(failed, ["au_dev", "au_prod"]);
        assert!(
            failures
                .iter()
                .all(|(_, error)| matches!(error, CliError::DefinedForOtherProfiles { .. }))
        );
    }
}
