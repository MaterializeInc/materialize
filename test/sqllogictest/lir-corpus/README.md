# LIR corpus

These files reach every variant of every LIR enum, though not every combination
of optional fields and flags. `src/sqllogictest/tests/lir_corpus.rs` wraps each
query in a materialized view, pins its plan, restarts so the views run their
pins, and fails when the pins miss a variant, naming it. That test runs in
Nightly. A test can then replay the
corpus against stored pins, for example across an upgrade, to check that a
pinned plan still computes the same rows.

The files are ordinary sqllogictest files and run with the rest of the suite.
They keep to a restricted dialect, so that readers other than the sqllogictest
runner can replay them. `lir_corpus_dialect` enforces it:

* Files use `mode cockroach`, so expected rows are sorted and values are
  formatted as sqllogictest does in that mode: split on whitespace, with `␠`
  for a space inside a value.
* Setup statements come first. They create tables, views, indexes, and
  sources, and change table contents. The only source is
  `LOAD GENERATOR DATUMS`, without options. Nothing is dropped and no session
  variable is set.
* Then come queries, each a plain `SELECT` that a materialized view can wrap,
  with `rowsort` and its expected rows listed.
* A query may instead expect an evaluation error, as `query error <pattern>`.
  The view that wraps it is created and fails on every read. The pattern must
  match both the query's error and the view's, which can differ in a prefix
  (`division by zero` matches both), and the query must have only one possible
  error, since which of several is reported is unspecified.
* No statement expects an error.
* The one other record allowed enables the `DATUMS` load generator, the only
  deterministic append-only input, which the monotonic plans need.

Each file runs in a schema of its own, so files can reuse names. Queries may
read only user objects and stable builtin functions, since a plan that reads a
builtin relation or an unstable builtin is not pinned. The dialect check does
not catch these, but the coverage test fails on them, since such an item has no
pin.

When a new plan variant appears, add a query here that plans to it. A variant
that the corpus cannot reach goes in the exemptions in `lir_corpus.rs`, with the
reason.
