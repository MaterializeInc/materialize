---
name: mz-pr-review
description: >
  Local code review of current branch vs Materialize standards. Trigger:
  "review my code", "review my changes", "check my diff", "does this look ok",
  "what do you think of this PR", "code review", or look over changes before
  merging. Also PR number + wants feedback on quality, style, correctness.
  For changes under `console/`, use mz-console-review instead.
argument-hint: [base-branch]
allowed-tools: [Bash, Read, Grep, Glob, Task]
---

Perform a local code review of the current branch's changes against Materialize project standards.

## Steps

1. Parse arguments from: $ARGUMENTS — a PR number, base branch, or nothing.
2. Get the diff using the first method that works:
   - **PR number given** (e.g. `123`): `gh pr diff 123`
   - **git available**: `git diff <base>...HEAD` (default base: `main`)
   - **jj available**: `jj diff -r <revset>` (default: diff from trunk)
3. Get the file list from the same diff (add `--stat` for git, `--stat` for jj, or `gh pr diff 123 --stat` for PR).
4. Review the diff against the checklists below.
5. Present findings organized as: **Blocking**, **Strong suggestions**, **Nits**.

## Review checklist

The overall developer guide for reviewing changes is defined in `doc/developer/guide-changes.md`, always read and follow its guidance.

### Tests
- Every behavior change has at least one new or modified test.
- SQL/query behavior → look for `.slt` in `test/sqllogictest/`.
- Wire/protocol behavior → look for `.pt` in `test/pgtest/`.
- Rust logic/types/APIs → add or extend a Rust unit test in the crate (e.g. `#[cfg(test)]` or `tests/`); run with `cargo test -p mz-<crate>`.
- Prefer testing observable behavior (SQL results, wire protocol) over implementation details.
- Red flag: behavior change with no test changes.
- For more testing guidelines, read `doc/developer/guide-testing.md`

### LIR schema registry
Applies when the diff changes the serde-visible shape of a type the LIR
schema reaches: `src/compute-types/src/plan.rs`,
`src/compute-types/src/plan/**`, a `*Func` payload, or a plan-reachable type
in `mz-expr` or `mz-repr`.
- `src/compute-types/tests/snapshots/lir_v{N}.json` is regenerated in the
  same PR, and the diff matches the intended format change. Red flag: a
  serde-visible change to a plan type with no snapshot diff.
- If `LIR_VERSION` in `src/compute-types/src/plan.rs` had shipped, it is
  bumped and the old `lir_v{N}.json` is left untouched rather than rewritten.
- `Row` and `EvalError` never appear directly in plan types, only as
  `StableRow` / `StableEvalError`, enforced by
  `lir_schema_contains_only_stable_types`.

### Function registry
Applies when the diff touches `UnaryFunc`, `BinaryFunc`, `VariadicFunc`,
`AggregateFunc`, or `TableFunc` (`src/expr/src/scalar/func.rs`,
`src/expr/src/scalar/func/**`, `#[sqlfunc]` bodies,
`src/expr/src/relation/func.rs`), an aggregate's reduction type in
`src/compute-types/src/plan/reduce.rs`, or a SQL-defined builtin function
body.
- A changed SQL-defined function body moves
  `builtin_registry_source.json` only. The PR description states whether pins
  made before the change must pick it up, which means bumping `LIR_VERSION`
  and migrating the pins whose `inlined_builtins` list it.
- The registry snapshots under `src/catalog/tests/snapshots/` are
  regenerated in the same PR. A property change moves `builtin_registry.json`
  and the current version's entry in `builtin_registry_digests.json`, a
  `#[sqlfunc]` declaration or body change moves `builtin_registry_source.json`
  alone, and a change to a hand-written variant's body moves neither.
- Every new variant with a payload has a `Sample` in
  `src/expr/src/scalar/func/registry.rs`, with a labeled second sample when a
  property depends on the payload.
- A removed function, a changed property, or a `body_fingerprint` change that
  alters results for some input bumps `LIR_VERSION` in
  `src/compute-types/src/plan.rs` if that version has shipped, and leaves the
  old digest in `builtin_registry_digests.json` untouched. Additions need no
  bump.
- The PR description names the added, removed, and changed functions and,
  for body changes, states whether results change.

### Code style (Rust)
- **Imports:** `std` → external crates → `crate::`; one `use` per module; prefer `crate::` over `super::` in non-test code.
- **Errors:** Structured with `thiserror`; no bare `anyhow!("...")`. `Display` should not print full error chain.
- **Async:** Use `ore::task::spawn` / `spawn_blocking`, not raw `tokio::spawn`.
- **Tests:** `#[mz_ore::test]`; panic in tests rather than returning `Result`.

### Code style (SQL)
- Keywords capitalized (`SELECT`, `FROM`); identifiers lowercase.
- No space between function name and `(`.

### Error messages
- Primary: short, factual, lowercase first letter, no trailing punctuation.
- Detail/hint: complete sentences, capitalized, period.
- No "unable", "bad", "illegal", "unknown"; say what kind of object.

### Sensitive data handling
- Types holding passwords, keys, tokens, or credentials should use `mz_ore::secure::{SecureString, SecureVec}` or `zeroize::Zeroizing<T>` (from `mz_ore::secure`).
- Sensitive types should **not** derive `Clone` or `Debug` (use custom `Debug` that redacts).
- Stack-local buffers holding derived keys, nonces, or HMAC outputs should be wrapped in `Zeroizing<T>`.
- See the module docs in `src/ore/src/secure.rs` for full guidance and `src/ssh-util/src/keys.rs` for a reference implementation.

### Architecture
- **Simplicity:** No incidental complexity; simplify redundant logic.
- **No special casing:** Prefer composable design over extra booleans/branches.
- **Encapsulation:** sql-parser = grammar only (no semantic validation); sql = planning + semantics.
- **Dependencies:** New crates must be justified.
- For more design guidelines read: `doc/developer/best-practices.md`

### Polish
- No leftover `// XXX`, `// FIXME`, `dbg!`, `println!`, or commented-out code.
- No unrelated formatting changes in untouched code.
- New public items should have doc comments.

### Release notes

Release notes are auto-generated per release from PR descriptions (the [`/mz-release-notes` skill](https://github.com/MaterializeInc/mz-skills/blob/main/.agents/skills/mz-release-notes/SKILL.md));
authors don't write them. So for a user-visible change, check that the PR *description* states the
user-observable effect in user-facing terms — not only implementation detail — so the classifier includes it.

### CI coverage of the change
For a PR number, check what CI has actually exercised before leaning on it:
- Has CI run on the current head SHA? A PR untouched for weeks carries checks from its last push,
  while `main` has moved on beneath it. Say how far behind `main` the branch is and whether the
  files it touches changed there since.
- Did the run execute the changed code path? A code path that only runs under a condition, such
  as a retry after a flagged regression, can sit behind a green check without ever running. When
  it did not run, say which CI run would force it, rather than asking for a plain re-run.

## Posting comments on GitHub
Only when the user asks for comments to be posted or a pending review to be edited:
- A `suggestion` block can only replace lines inside the PR's diff hunks. Check the line against
  `gh pr diff` before posting. GraphQL's `addPullRequestReviewThread` on a line outside every hunk
  returns `"thread": null` with no error, so a missing thread is a failed post, not a slow one.
  When the fix needs such a line (a new import, say), state it in the nearby comment's prose.
- Read back the pending review after editing it and confirm every comment and suggestion is there.

## One semantic change rule

The PR should do one thing. If it spans multiple CODEOWNERS areas (e.g. sql-parser + sql planner), consider suggesting a split.

## Rules

- Review the code, not the author. Explain the *why* behind suggestions.
- Use **nit:** for preferences where reasonable people could disagree.
- If the PR improves overall codebase health and blocking items are addressed, say so.
- Do NOT make any changes — this is read-only review.

## Posting to GitHub

Only post when the user asks. The findings go out under the user's name, so the
user curates them, see [AI-assisted review](/doc/developer/guide-changes.md#ai-assisted-review).

- Create a pending review with line comments. The user edits and submits it.
  Submit only when the user explicitly asks, and ask first whether to approve,
  comment, or request changes. The user chooses.
- Rate each finding on two axes: factual accuracy and worth posting. Post only
  Blocking and Strong-suggestion findings that rate high on both. List the
  others in the local report with their ratings, so the user can ask for a
  deeper investigation or check them directly. Leave nits in the local report.
- Structure each comment as a one-line claim followed by the supporting analysis
  in a blockquote headed `Agent analysis:`. The user turns the claim into their
  own position and keeps, trims, or drops the quote.
- Never write in the user's voice ("I think", "I'd prefer"). The claim states
  the issue, and the user adds their own stance.
- Keep the analysis short: the failing input or state, the wrong outcome, and
  the line that causes it. Add a proposed fix when you have one, as a GitHub
  suggestion block when it is small.
- Put one line disclosing AI assistance in the review body.
- Do not reply to existing review threads on the user's behalf.
