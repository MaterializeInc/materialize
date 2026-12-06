---
paths: ["src/**/*.rs"]
model: sonnet
effort: low
examples:
  # A refactor of all visitors that was reverted. children() of the window
  # expressions descended into the argument instead of yielding it, so mz_now()
  # there was no longer seen as temporal.
  visitor_refactor_skips_window_args:
    expect: red
    commit: dfce26ef97a338c55dcfb77bb4ceefca3ebc5fad
    finding: src/sql/src/plan/hir.rs
  # An extraction of about 180 changed lines that states "No behavior change".
  extract_temporal_bounds:
    expect: green
    commit: b98eb35aa476a970416e8c23892f68fb03e9a37e
  # A mechanical rename across six files.
  mechanical_rename:
    expect: green
    commit: b7c30cce490a0759afc8e59d14c7c2d07bb9cb90
---

A change that presents itself as behavior-preserving gets a lighter review, so
it must not change behavior. This check applies only when the description of
the change, or failing that its commit messages, say that it is a refactor, a
rename, a move, an extraction, a cleanup, or that it has no functional or
behavior change. For any other change it passes.

## How to check

Go through the diff hunk by hunk and compare the code before and after. Moved,
renamed, extracted, inlined and reformatted code must do the same thing in the
same order as before. It is a violation when the new code can produce a
different result, error, panic or side effect than the old code for some input:

- a condition, comparison or bound that changed,
- a constant, default or argument that changed,
- a guard, check or early return that is gone, or new,
- an error that is now swallowed, or raised where it was not,
- an operation with different overflow, ordering or evaluation behavior, such
  as `saturating_sub` turned into `-`,
- a traversal or iteration that visits different elements.

When code was restructured and not just moved, read the old and the new version
of each piece side by side. Do not trust that it was copied faithfully.

## Not a violation

- A behavior change that the description names. Only what the description
  leaves out counts.
- Changes to tests, comments, documentation, logging and metrics.
- Changes in visibility, naming, module layout, types or signatures that leave
  every caller's result the same.
- A difference in performance alone.
