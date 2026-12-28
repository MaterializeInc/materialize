# LIR corpus

These files reach every variant of every LIR enum, though not every combination
of optional fields and flags. `src/sqllogictest/tests/lir_corpus/main.rs` wraps
each query in a materialized view, pins its plan, restarts so the views run
their pins, and fails when the pins miss a variant, naming it. A test can then
replay the corpus against stored pins, for example across an upgrade, to check
that a pinned plan still computes the same rows.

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

A `# should cover: Enum::Variant, ...` comment directly above a query names
the variants that it is there to reach. Every variant that the corpus must
reach has at least one such query, which `lir_corpus_dialect` checks. The
comments only point at queries: a query that stops reaching its variants fails
nothing while another query reaches them. Most variants are reached by two
queries of different shapes, so that one planning change rarely loses a
variant. Write queries that force their variant by what they mean, not by how
the optimizer happens to plan them today: read tables rather than literals,
which constant folding absorbs, and use the SQL construct the variant
implements.

When the coverage test fails, it names the queries that should cover each lost
variant. If a planning change altered them, change them, or add a query, so
that the variant is reached again. `EXPLAIN PHYSICAL PLAN` shows a query's
plan. A new variant needs a query and a `# should cover:` comment.

A variant that no SQL can reach goes in
`src/sqllogictest/tests/lir_corpus/exemptions.rs`, with the reason. As a last resort, a variant that SQL can reach but no corpus
query yet does can go there with a `TODO` naming a Linear issue. The adapter
and cluster teams own the corpus, so an exemption needs their review.
