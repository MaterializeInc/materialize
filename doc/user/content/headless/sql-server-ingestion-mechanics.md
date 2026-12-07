---
headless: true
---
### Snapshot latency for inactive databases

When a new Source is created, Materialize performs a snapshotting operation to sync
the data. However, for a new SQL Server source, if none of the replicating tables
are receiving write queries, snapshotting may take up to an additional 5 minutes
to complete. The 5 minute interval is due to a hardcoded interval in the SQL Server
Change Data Capture (CDC) implementation which only notifies CDC consumers every
5 minutes when no changes are made to replicating tables.

See [Monitoring freshness status](/ingest-data/monitoring-data-ingestion/#monitoring-hydrationdata-freshness-status)

### Row-level security

Materialize must be able to read every row of the tables it ingests. SQL Server
[row-level security](https://learn.microsoft.com/en-us/sql/relational-databases/security/row-level-security)
has no bypass privilege. A security policy's filter predicate applies to every
user, including members of `db_owner` and `db_datareader`. If a replicated
table has a security policy, write its predicate function so that it returns
all rows for the Materialize user, for example by adding a condition such as
`OR USER_NAME() = 'materialize'`.

Materialize does not detect security policies. Filter predicates apply to the
initial snapshot, which reads the table directly, but not to changes read from
CDC. If the predicate filters rows for the Materialize user, the snapshot
silently omits them while later changes to those rows are still replicated,
leaving the data in Materialize inconsistent with the upstream table.

### Capture Instance Selection

When a new source is created, Materialize selects a capture instance for each
table. SQL Server permits at most two capture instances per table, which are
listed in the
[`sys.cdc_change_tables`](https://learn.microsoft.com/en-us/sql/relational-databases/system-tables/cdc-change-tables-transact-sql)
system table. For each table, Materialize picks the capture instance with the
most recent `create_date`.

If two capture instances for a table share the same timestamp (unlikely given the millisecond resolution), Materialize selects the `capture_instance` with the lexicographically larger name.

### Unique keys

Materialize records at most one unique key for each table it ingests from SQL
Server: the `PRIMARY KEY` or `UNIQUE` constraint that the capture instance uses
to identify rows. The capture instance's index is listed in the `index_name`
column of
[`cdc.change_tables`](https://learn.microsoft.com/en-us/sql/relational-databases/system-tables/cdc-change-tables-transact-sql).

- By default, the capture instance uses the table's primary key, so the
  `PRIMARY KEY` constraint becomes the key.
- If the capture instance was created with
  [`@index_name`](https://learn.microsoft.com/en-us/sql/relational-databases/system-stored-procedures/sys-sp-cdc-enable-table-transact-sql#----index_name),
  the constraint of that name becomes the key instead.
- The table gets no key if the capture instance has no index, for example
  because the table has no primary key, or if `@index_name` names an index
  created with `CREATE UNIQUE INDEX`, which is not a constraint.

Other `PRIMARY KEY` and `UNIQUE` constraints on the table are not recorded as
keys, because SQL Server lets them be dropped at any time without notifying
Materialize. A `UNIQUE` constraint over nullable columns is never recorded,
because SQL Server does not accept it as a capture instance index.

Materialize uses the recorded key when optimizing queries, for example to
remove a redundant `DISTINCT`. See [Changing
constraints](/ingest-data/sql-server/#changing-constraints) for when the
constraint that the capture instance uses can be dropped upstream.

### Adding a table to an existing source

{{% include-headless "/headless/alter-source-snapshot-blocking-behavior" %}}
