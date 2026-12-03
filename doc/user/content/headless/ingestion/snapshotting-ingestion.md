---
headless: true
---

<!--
Generic (syntax-agnostic) version of the "existing tables blocked" behavior.
Keep in sync with the syntax-specific version in
headless/ingestion/snapshotting-queries.md.
-->

When you create additional tables for a source that already has tables ingesting
data, the existing tables remain queryable while the new tables snapshot.

- For PostgreSQL and MySQL sources, ingestion for the existing tables continues
  during the snapshot. The cluster needs extra memory and CPU to snapshot and
  ingest at the same time.

- For other source types, ingestion for the existing tables is blocked, so they
  stop advancing until the new tables' snapshots complete.
