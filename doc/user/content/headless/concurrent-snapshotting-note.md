---
headless: true
---
In Materialize Cloud, PostgreSQL and MySQL sources snapshot a new table without
blocking ingestion for existing tables. This uses more memory and CPU.
Single-worker replica sizes (`25cc` or `50cc`) might not have enough capacity
to keep both the new table and existing tables fresh, so before you add a
table, use a source cluster size of `100cc` or larger. If the source dataflow
restarts before the snapshot finishes, for example after a replica resize or
another table change, the existing tables pause until Materialize catches back
up on the replication stream.

In Materialize Self-Managed, and for other source types, ingestion for the
existing tables of the same source is blocked during the snapshot. To speed up
the snapshot, you can resize the cluster, then resize it back for steady state.

You can monitor snapshot progress on the source's overview page in the
Materialize Console.
