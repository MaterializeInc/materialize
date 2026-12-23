# compile — Validate and type-check SQL without connecting to a remote database

Parses every SQL file in the project, resolves dependencies, builds a
deployment plan, and type-checks every statement locally. Nothing is
executed remotely — this is a pure validation step suitable for local
development and CI pipelines.

## Usage

    mz-deploy compile [FLAGS]

By default, `compile` checks every profile that has a section in
`project.toml`. Pass `--profile <name>`, or set `MZ_DEPLOY_PROFILE`, to check one
profile. The default recorded by `mz-deploy profile set` does not narrow the
check. A project without profile sections compiles once.

## Behavior

For each profile:

1. Loads all `.sql` files from the `models/` directory tree, including every
   profile variant (`name#<profile>.sql`). The active profile determines
   which variant is used — see `mz-deploy help profiles` for details.
2. Resolves inter-object dependencies and performs a topological sort
   (circular dependencies are rejected).
3. Reports a summary of objects, schemas, and dependencies found.
4. Type-checks every statement using the project's type information. Loads
   external types from the profile's lock file (see `mz-deploy help lock`)
   and validates column types, function
   signatures, and dependency schemas. Incremental — re-runs are fast.

After all profiles compile, objects with profile variants must have the same
columns in every profile where they exist. Column names, types, and order are
compared. Nullability is not, so a region that lacks a column can select a typed
`NULL` for it. Any difference is an error.

A section that other profiles extend is skipped if it only holds what they
inherit. It is checked if it sets `profile_suffix`, `security`, or `emulator`,
or if it has its own lock file. To check a skipped profile, name it with
`--profile`.

With `--profile`, columns are not compared across profiles, and variants that
the profile does not use are only parsed. `stage`, `apply`, and `test` also look
at a single profile, so run a plain `compile` in CI before you deploy.

With `-v`, also prints the full dependency graph, deployment order, and
generated SQL plan for each profile. A passing `compile` guarantees that `stage` and
`apply` will not fail at the SQL-parsing stage.

## Examples

    mz-deploy compile      # Full validation of every profile
    mz-deploy compile --profile staging   # Check one profile
    mz-deploy compile -v   # Verbose: show dependency graph,
                           #   deployment order, and full SQL plan

## Error Recovery

- **Circular dependency detected** — Restructure your SQL so no two objects
  depend on each other. `compile -v` prints the dependency graph to help
  locate the cycle.
- **Type-check failure** — The reported error mirrors what Materialize would
  return. Fix the SQL, or if the error involves an external dependency, run
  `mz-deploy lock` to refresh the lock file.
- **Different columns across profiles** — The error lists the columns that each
  file produces. Change the variants so that the names, types, and order match.
- **Stale incremental cache** — Delete the `target/` build directory and
  re-run.

## Exit Codes

- **0** — Project parsed, validated, and type-checked successfully.
- **1** — Parse error, validation error, dependency cycle, type-check failure, or
  different columns across profiles.

## Related Commands

- `mz-deploy stage` — Deploys the compiled plan to a staging environment.
- `mz-deploy test` — Runs unit tests, which also compile the project first.
- `mz-deploy lock` — Refresh the lock file for type checking.
