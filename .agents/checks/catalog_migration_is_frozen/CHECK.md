---
paths: ["src/catalog/src/durable/upgrade/**/*.rs"]
model: sonnet
effort: medium
examples:
  # Builds a Config row from the current, unversioned catalog types and from
  # USER_VERSION_KEY in initialize.rs.
  repair_migration_uses_current_objects:
    expect: red
    commit: a2c7f7068d8bf166426265b4ba5f5e78f6146faf
    finding: src/catalog/src/durable/upgrade/v82_to_v83.rs
  # Imports nothing but MigrationAction and its two snapshots.
  migration_on_snapshots_only:
    expect: green
    commit: 3dc710f9b15a4b9da1d3ca0d5d5bf88846d7762d
---

A catalog migration, `src/catalog/src/durable/upgrade/v<N>_to_v<M>.rs`, runs on
every environment that is still at version N, which can be long after the
migration was written. What it writes must be decided by the old rows and by
the migration file alone. The only catalog definitions it may use are the two
frozen snapshots, `objects_v<N>` and `objects_v<M>`.

## How to check

For every migration file the change adds or edits, find what its code outside
`#[cfg(test)]` uses from outside those two snapshot modules. It is a violation
when a value that the migration writes or branches on comes from current code:

- a `const` or `static` defined elsewhere in the codebase,
- a default defined elsewhere, such as a `DEFAULT_*` item or the `Default` impl
  of a type that is not in a snapshot,
- a function elsewhere that computes such a value,
- the current, unversioned catalog definitions, such as `objects`, `proto` or a
  `StateUpdateKind` without a version.

## Not a violation

- Imports that carry no catalog value: `MigrationAction`, `UpgradeFrom`,
  `UpgradeInto`, `JsonCompatible`, `json_compatible!`, collections, error
  types, `Diff`, `Timestamp`.
- A literal or a `const` written in the migration file itself, even when it
  repeats a constant that exists elsewhere. Repeating it is what keeps the
  migration frozen.
- Code under `#[cfg(test)]`.
