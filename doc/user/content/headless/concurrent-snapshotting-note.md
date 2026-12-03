---
headless: true
---
For PostgreSQL and MySQL sources, Materialize snapshots a new table without
blocking ingestion for existing tables. This uses more memory and CPU.
Single-worker replica sizes (`25cc` or `50cc`) might not have enough capacity
to keep both the new table and existing tables fresh. Use a source cluster size
of `100cc` or larger, or temporarily resize it up for the snapshot. You can
monitor snapshot progress on the source's overview page in the Materialize
Console.
