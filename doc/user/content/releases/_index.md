---
title: "Releases"
description: "Materialize release notes"
disable_list: true
menu:
  main:
    identifier: "releases"
    name: "Release notes"
    weight: 130
aliases:
  - /self-managed/v25.1/release-notes/
  - /self-managed/v25.2/release-notes/
  - /self-managed/v25.2/release-notes/compatibility/
  - /self-managed/v25.2/release-notes/versioning_lifecycle/
  - /self-managed/v25.2/release-notes/compatibility/
---

{{< note >}}
Starting with the v26.1.0 release, Materialize releases on a weekly schedule for
both Cloud and Self-Managed. See [Release schedule](/releases/schedule) for details.
{{</ note >}}

## v26.57.0
*Released to Materialize Cloud: 2027-01-07* <br>
*Released to Materialize Self-Managed: 2027-01-08* <br>

### Improvements {#v26.57-improvements}
- **Per-profile view definitions in `mz-deploy`**: A project can now give a view or materialized view a `name#<profile>.sql` override, share a top-level `[variables]` section across profiles, keep a lock file per profile, and have `compile` check every profile at once, so one project can deploy different logic to different regions.
- **Materialized view sinks spill under memory pressure by default**: Correction buffers for materialized view sinks now spill to the process buffer pool, and the pool's budget grows into the heap's free headroom, without setting any flag; this has been on in Materialize Cloud since v26.55 and now reaches Self-Managed deployments, on replicas that have swap and run under a cgroup memory limit.
- **Per-environment node placement**: The `Materialize` resource accepts `environmentdNodeSelector`, `environmentdTolerations`, `clusterdNodeSelector`, and `clusterdTolerations`, so each environment can be placed on its own node pool instead of sharing the operator's process-wide settings (<red>*Materialize Self-Managed only*</red>).
- **Kafka source errors name the schema that failed**: When a Kafka source cannot fetch a writer schema, its status now reports the schema id or version that failed to resolve alongside the registry's error, and a watermark fetch failure reports the full cause chain instead of only the top-level message.
- **Faster Console pages on environments with many objects**: The Console's arrangement memory, workflow graph, and non-running sources queries now join their object ids instead of listing them inline, which cut a 2,000-id arrangement memory query from about 4,756 ms to about 207 ms in a local measurement.
- **New regions show as ready sooner**: While an environment is being created or is booting, the Console now polls that region every second instead of every 5 to 30 seconds, which cut the delay between the region API reporting a second region ready and the Console showing it from as much as 15.5 s to under a second, measured in a headless browser against a simulated region API.

### Bug Fixes {#v26.57-bug-fixes}
- Fixed `string_agg` over a `NOT NULL` column being typed `NOT NULL` where it can still return `NULL` — for a group whose rows are all rejected by a `FILTER`, and for an empty window frame — which panicked a replica on the first `NULL` in a materialized view, made `IS NULL` return false, and failed `COALESCE` with an internal error; such a column becomes nullable on upgrade, which stalls an existing Iceberg sink on the view with a schema mismatch.
- Fixed Materialize storing JSON numbers that cannot be read back, and rejecting integers that do not fit in 64 bits, which affected webhooks and Avro sources carrying JSON in a map or a reordered field; numbers already stored are not repaired, an out-of-range one still panics on read, and an Avro upsert key whose digits changed no longer matches its stored row after the upgrade.
- Fixed a PostgreSQL source table including rows from the upstream table's inheritance children at snapshot time, where later changes to those rows were never applied; tables created before the fix keep the extra rows and must be recreated to remove them.
- Fixed a PostgreSQL source crash-looping its replica when a publication column list omits an ingested column, or when a column was renamed upstream and back while the source was behind; the affected table now reports a permanent error naming the missing columns, and the source's other tables keep ingesting.
- Fixed a PostgreSQL source stalling and restarting indefinitely when its replication slot was dropped upstream or lost to a base-backup rebuild; it now fails with `replication slot "<name>" does not exist` and seals its tables, so downstream objects can be replaced.
- Fixed new Iceberg sinks writing a `jsonb` string scalar as its bare contents rather than as JSON, so `'"hello"'::jsonb` landed in the table as `hello` and `'"123"'::jsonb` was indistinguishable from the number `123`; existing sinks keep the old encoding, and picking up the fix means dropping the Iceberg table and recreating the sink.
- Fixed `jq` object lookups finding a different entry on each evaluation when a float key equals two integer keys, which left rows in a materialized view after its input was deleted, and fixed `sort` panicking on such numbers.
- Fixed `to_jsonb` of a `NULL` record returning an object of JSON nulls instead of SQL `NULL`, or instead of JSON null inside an array, list, or record.
- Fixed a read in a transaction that created an object, such as `BEGIN; CREATE SOURCE s FROM LOAD GENERATOR AUCTION; SELECT * FROM s`, aborting `environmentd`; such reads are now refused before planning.
- Fixed `COPY FROM` never completing when a worker reconciled after another had already started a new ingestion and dropped its part of the dataflow.
- Fixed a panic caught while a CPU profile was being captured crashing `environmentd` or `clusterd`.
- Fixed the TPC-H load generator drawing the same supplier twice for a part, although `(ps_partkey, ps_suppkey)` is declared a key, which made plans that rely on that key return wrong results or fail with "Invalid data in source"; existing sources keep their old `partsupp` rows and must be recreated.
- Fixed `mz-deploy promote` dropping a changed materialized view's dependents in other schemas, on the first deployment after a schema was set to `SET api = stable`.
- Fixed the MCP server's tool descriptions rounding the maximum response size up, so they overstated the size a response may reach, and its hints suggesting read tools when both are disabled.
- Fixed the MCP server accepting a blank or whitespace-only cluster override, and returning an error for a legacy ping request.
- Fixed the Console offering Create New with a permission error for an organization that is blocked or has no environment, and keeping the blocked screen until a reload after the organization was unblocked.
- Fixed signing out of the Console sometimes leaving a blank `/account/logout` page with the session still active, until the page was reloaded.
- Fixed pressing Enter in a Console confirmation dialog running a destructive action, such as deleting an app password, without the required confirmation text.

## v26.56.0
*Released to Materialize Self-Managed: 2026-12-23* <br>

### Improvements {#v26.56-improvements}
- **Faster point-lookup planning**: Planning a prepared point lookup now skips optimizer passes that cannot change its plan, which reduces `environmentd` CPU use, especially on wide tables.

### Bug Fixes {#v26.56-bug-fixes}
- Fixed `EXPLAIN ANALYZE CLUSTER` and `mz_introspection.mz_mappable_objects` reporting a transient ID for materialized views. Queries that join `mz_mappable_objects` to `mz_lir_mapping` on `global_id`, including saved `EXPLAIN ANALYZE ... AS SQL` output, must now join on `part_global_id`.
- Fixed `COPY INTO ... FROM` a CSV or Parquet file without a column list storing values in the wrong columns when two columns shared a type and a `DEFAULT`.
- Fixed `datediff` for weeks and finer units returning whole units elapsed instead of unit boundaries crossed.
- Fixed a cancel request for an idle session canceling that session's next statement.
- Fixed MySQL sources crash-looping on tagged GTIDs from MySQL 8.3 and later.
- Fixed PostgreSQL sources not detecting an upstream promotion for several minutes. Existing sources now fail as soon as they reconnect after a promotion, and sources created within minutes of one fail on their first start.
- Fixed Kafka sources with `INCLUDE TIMESTAMP` crash-looping on records with no timestamp and storing `NULL` for out-of-range timestamps. Both are now reported as errors.
- Fixed SQL Server sources shifting `datetimeoffset` values by their own offset. Existing tables must be recreated to pick up the fix.
- Fixed a replica halting with `cannot serve requested as_of` after a `SUBSCRIBE` was dropped under memory pressure.
- Fixed panics when dropping a materialized view before its dataflow was created, or a collection with a write in flight.
- Fixed dropped tables leaking resources until the next restart.
- Fixed internal certificate specs with `privateKeyAlgorithm: RSA` and no `privateKeySize` blocking reconciliation, a regression introduced in v26.54 (<red>*Materialize Self-Managed only*</red>).
- Fixed the Console serving an old external certificate after rotation. Consoles that already serve TLS restart once after the operator upgrade (<red>*Materialize Self-Managed only*</red>).
- Fixed the Console's SQL Shell failing to render `NULL` arrays.
- Fixed the MCP server accepting some malformed requests, such as fractional request IDs.

## v26.55.0
*Released to Materialize Cloud: 2026-12-17* <br>
*Released to Materialize Self-Managed: 2026-12-18* <br>

### Up to 4x faster hydration for materialized views that spill to disk {#v26.55-mv-hydration}

<red>*Materialize Cloud only*</red>

![Hydration times for materialized views that do not fit in memory, old versus new: first hydration on an M.1-1.5xlarge cluster drops from 11.6–14.4 minutes to 6.1–7.6 minutes, 35% to 58% less time, and rehydration on an M.1-medium cluster drops from 38.0–52.8 minutes to 13.1–14.6 minutes, 62% to 75% less time](/images/releases/v2655_mv_hydration.png)

Materialize is now better at spilling materialized views to disk. Previously, Materialize relied on the operating system to decide what stayed in memory and what went to disk. Materialize now uses its own buffer pool, the same one [upsert sources use](#v26.48-upsert-hydration), and handles this itself. This means fewer swap stalls for materialized views that spill heavily to disk, so small clusters are more viable than before.

We ran our performance tests on Materialize Cloud, with materialized views over the TPC-H `lineitem` table at scale factor 150, about 900 million rows, that did not fit in their cluster's memory. We measured how long a view took to hydrate when it was created (first hydration) and when its replica restarted (rehydration).

The improvements are most impactful for materialized views that spill heavily to disk. Materialized views that fit in memory hydrate in about the same time as before.

The buffer pool now also adapts its memory budget. It uses memory that the rest of the cluster is not using, and gives it back when the cluster needs it. As a result, clusters with upsert sources may occasionally report higher memory usage than before. In our tests, an upsert source whose data compresses well used 5% to 14% more memory at peak.

This change is rolling out to all Materialize Cloud environments and applies to all existing and new clusters. It will be enabled by default in Materialize Self-Managed in the coming weeks.

### Up to 2x faster cutover during version upgrades {#v26.55-faster-upgrades}

Version upgrades now cut over faster from the old generation to a new generation.

We've done this by removing the need for `environmentd` to read through the catalog's audit log at startup. The impact is strongest in environments that have created, changed, or dropped a large number of objects, because the audit log records each of these changes. In our tests on an environment with 9.7 million audit-log entries, `environmentd` restarted in 41 seconds instead of 92 seconds.

- **Materialize Self-Managed**: You can see the shorter cutover when you follow an upgrade on the [Materialize Upgrade dashboard](#v26.44.1-operational-dashboards).
- **Materialize Cloud**: Materialize runs version upgrades for you, and the cutover during each scheduled upgrade is now shorter.

The improvements also speed up restarts of `environmentd`, so an environment recovers faster after a node failure or another unplanned restart. On Materialize Cloud, Materialize manages `environmentd` and handles these restarts for you. On Materialize Self-Managed, this means faster disaster recovery.

### Improvements {#v26.55-improvements}
- **Lower CPU for multi-process clusters**: `clusterd` uses 10-18% less CPU on reduce, top-k, sink, and `COPY FROM` workloads.
- **Faster queries and inserts**: Joins on `IS NOT DISTINCT FROM` are now planned as equi-joins, and batch `INSERT`s with many parameters use about 5x less CPU.
- **Faster Iceberg sinks**: Iceberg sinks now write rows in shared batches, about 2x faster in our benchmark.
- **Kafka sinks stall on an incompatible schema**: A sink whose schema the registry rejects now reports `stalled` and suspends instead of restarting in a loop; drop and recreate it to recover.
- **Better MCP errors**: MCP tool failures now return the SQL error to the agent, so it can correct its call.

### Guides {#v26.55-guides}
- [Reference architecture: Query offload](/fundamentals/architecture-patterns/query-offload/)
- [Reference architecture: Interactive vector search pipelines](/fundamentals/architecture-patterns/search-index/)
- [Reference architecture: Proactive agents](/fundamentals/architecture-patterns/proactive-agents/)
- [Reference architecture: Live business objects for context layers](/fundamentals/architecture-patterns/live-business-objects/)
- [Operating Materialize in production](/production-readiness/operating-materialize/)
- [Production readiness checklist](/production-readiness/checklist/)
- [Operating Self-Managed deployments](/production-readiness/self-managed-operations/) (<red>*Materialize Self-Managed only*</red>)
- [Customer responsibility model](/self-managed-deployments/customer-responsibilities/) (<red>*Materialize Self-Managed only*</red>)
- [Use AWS Context with the Materialize MCP server](/serve-results/agent-platforms/aws-context/)

### Bug Fixes {#v26.55-bug-fixes}
- **Security**: Materialize Cloud now rejects credentials whose role lacks database access on every connection path, role passwords are redacted from the activity log, and the MCP read-only query tools reject side-effecting functions.
- **Wrong results**: Fixed rows silently dropped by `jsonb` filter pushdown and by indexes on casts, and wrong numbers in Parquet exports of overflowing `numeric` values.
- **`mod` and `pow` in `FROM`**: Fixed these functions reading a same-named column from an outer query; views created before this release keep their previous behavior until you re-create them.
- **Kafka and other sinks**: Fixed Kafka sinks falling behind when commits were slow, and sinks reverting to an old definition after `ALTER SINK`.
- **PostgreSQL and SQL Server sources**: Fixed PostgreSQL snapshots restarting from zero on a short upstream idle timeout, and SQL Server snapshots stalling behind open upstream transactions.
- **Upgrades and operator**: Fixed panics that kept a zero-downtime upgrade from becoming ready, and the operator's `/metrics` endpoint failing to scrape with Prometheus 3.
- **`SUBSCRIBE` cursors**: Fixed a v26.54.0 regression where `FETCH` from an empty `SUBSCRIBE` cursor held back protocol messages until the first row.

## v26.54.0
*Released to Materialize Cloud: 2026-12-10* <br>
*Released to Materialize Self-Managed: 2026-12-11* <br>

### Improvements {#v26.54-improvements}
- **Better freshness when adding tables to PostgreSQL and MySQL sources, now enabled by default on Materialize Self-Managed**: Snapshotting a newly added [PostgreSQL](/sql/create-table/postgres/#source-populated-tables-and-snapshotting) or [MySQL](/sql/create-table/mysql/#source-populated-tables-and-snapshotting) table while reading the replication stream or binlog, so the source's existing tables keep making progress, is now on by default on Materialize Self-Managed, matching Materialize Cloud, where it became [generally available in v26.53](#v26.53-add-table-freshness). Use a source cluster size of `100cc` or larger when adding a table.
- **Additional CA certificates for Self-Managed deployments**: The `Materialize` resource now takes an `additionalTrustBundle` field, which points at a ConfigMap or Secret key holding PEM CA certificates that `environmentd` and `clusterd` trust in addition to the ones in their image. This unblocks OIDC against an identity provider with a private or self-signed CA, and applies to Kafka, schema registry, AWS, MySQL, SQL Server, and PostgreSQL connections that don't set their own `SSL CERTIFICATE AUTHORITY`. Requires v26.54 or later (<red>*Materialize Self-Managed only*</red>).
- **Faster WebSocket result streaming**: Rows from `SELECT` and `SUBSCRIBE` over the WebSocket API are now sent once per batch rather than once per row, which in a local benchmark streamed 1 million narrow rows in 0.27 seconds instead of 4.9 seconds.
- **Lower CPU per query**: A result's final rows are now sent in the same network write as its completion response, which cut `balancerd` CPU use per query by 25-30%; a client using the extended query protocol that needs a small result before issuing its next command should send `Flush`, as PostgreSQL documents.
- **Faster upsert rehydration**: Upsert sources rehydrate about 20% faster, by avoiding a copy of every record's value.
- **Lower memory per connection**: Each SQL connection now uses about 180 KiB less memory.
- **Lower memory during compaction**: Each compaction is now bounded to 512 MiB of memory by default, down from 1 GiB, so many concurrent compactions are less likely to push `environmentd` past its memory limit.
- **Iceberg sinks stall instead of restarting on unrecoverable errors**: An Iceberg sink that hits an error no restart can clear, such as being fenced off by a newer sink version or finding a schema it cannot merge, now stalls once and reports that error instead of restarting every few seconds.
- **Paced Kafka reconnects**: Kafka clients now wait out their reconnect backoff before retrying any broker connection, including ones refused or closed during the TLS handshake, which stops reconnect storms against an unavailable broker but can delay recovery after an outage by up to `reconnect.backoff.max.ms`.
- **Environment metrics from the operator**: The Materialize operator now publishes `mz_environment_info` and `mz_environment_active_generation`, one series per environment, naming the environment and the deployment generation serving it, and keeps reporting them while `environmentd` is down.
- **Graceful operator shutdown**: On `SIGTERM` the Materialize operator now finishes its in-flight reconciliations and releases its leader lease, so a standby takes over immediately instead of waiting for the lease to expire.
- **Stronger default certificate keys**: Operator-managed certificates now default to ECDSA P-384 instead of P-256 or Ed25519, taking effect as cert-manager renews each certificate, and an explicit `privateKeyAlgorithm` or `privateKeySize` still wins.
- **AES-256 preferred on TLS connections**: The SQL, HTTP, and `balancerd` TLS listeners now choose AES-256-GCM whenever the client offers it, without adding or removing any cipher suite, so every client that connected before still connects.

### Agent Skills {#v26.54-agent-skills}
- **mz-optimize-memory**: The skill now states the conditions under which each rewrite it proposes is exact, gives the exact alternative where one exists, and requires a declared or derived key or the user's confirmation, rather than a probe of today's data, before relying on a uniqueness, `NOT NULL`, or functional-dependency property.

### Bug Fixes {#v26.54-bug-fixes}
- Fixed a query optimization that could drop rows matching an `IS NULL` filter applied to a `CASE` expression.
- Fixed unbounded memory growth in statements using `RETURNING`, which could eventually exhaust `environmentd` memory.
- Fixed a panic when a sink was restarted after being dropped.
- Fixed a crash when describing a statement that evaluated an unsafe function, such as `EXECUTE p(mz_unsafe.mz_panic('x'))`.
- Fixed a coordinator panic when `CREATE SECRET` used the name of a builtin object in a system schema.
- Fixed a panic when creating cluster replicas with a tracing header containing non-ASCII characters.
- Fixed a soft panic when a multi-statement query containing more than one DDL statement followed an unsynchronized `Parse` in the extended query protocol.
- Fixed a webhook source `CHECK` clause accepting a `SECRET` that named a table or view, which then panicked at the next restart.
- `CREATE TABLE` now reports a SQL error for a column name that duplicates one from an earlier version of the table, instead of building the schema.
- Fixed a long-running read, such as a `SUBSCRIBE`, failing when garbage collection removed data the read still needed; a snapshot stream now holds its lease for as long as the stream is open, and a read that does lose its lease now restarts cleanly instead of panicking.
- `ALTER CONNECTION` now rejects direct edits to a generated SSH tunnel public key, which could otherwise leave Materialize advertising a public key with no matching private key; `ROTATE KEYS` remains the supported way to change key material.
- Fixed `mz-deploy` dropping an SSH tunnel connection's public keys on every re-apply, which made Materialize show public keys matching none of its private keys.
- The `query_system_catalog` MCP tool now binds every object name in a statement, including in `SHOW` and `EXPLAIN`, to a system catalog object, so it can no longer reach user objects; use the `query` tool for those.
- Fixed the Materialize Emulator refusing to start after a crash shortly after its first start, which could leave its environment ID file empty.

## v26.53.0
*Released to Materialize Cloud: 2026-12-03* <br>
*Released to Materialize Self-Managed: 2026-12-04* <br>

### Better freshness when adding tables to PostgreSQL and MySQL sources {#v26.53-add-table-freshness}

Better freshness when adding tables to [PostgreSQL](#v26.47-postgres-add-table-freshness) and [MySQL](#v26.51-mysql-add-table-freshness) sources is now generally available on Materialize Cloud. It will be available on Materialize Self-Managed next week.

When you add a table to a PostgreSQL or MySQL source, with `CREATE TABLE ... FROM SOURCE`, Materialize can now snapshot the new table while reading the replication stream or binlog. This means that existing tables continue making progress during the snapshot. Previously, if you added a new table, progress on existing tables would be halted until the new table's snapshot finished.

The snapshot and the replication stream now run at the same time on the same replica. On a single-worker replica (`25cc` or `50cc`), existing tables still fall behind during the snapshot. Before adding a table, use a source cluster size of `100cc` or larger, or temporarily resize it up for the snapshot.

### Write user-defined functions using `jq()` {#v26.53-jq-function}

{{< private-preview />}}

You can now write user-defined functions with [`jq`](/sql/functions/jq/), which applies a [jq program](https://jqlang.org/manual/) to a `jsonb` value and returns `jsonb`. In SQL, per-row logic such as sorting, filtering, or deduplicating a list means unnesting the list, aggregating it back, and joining it to the original row, which keeps several arrangements in memory. `jq` does the same work in a single step with no extra state, which can significantly reduce memory usage. In real-world usage, replacing a recursive SQL implementation with `jq` cut memory usage from 44.75 GB to 5.87 GB, an 87% reduction. It also cut hydration time by 30% and hydration CPU by about 13%, with no change to steady-state CPU.

jq programs have no evaluation limit, so test a program with ad hoc `SELECT` queries before using it in an index or a materialized view. To get started, see [Write functions with jq](/transform-data/user-defined-functions/jq/).

### Improvements {#v26.53-improvements}
- **Iceberg sinks, cluster autoscaling, AWS Glue Schema Registry, and excluding upstream constraints are generally available**: [Iceberg sinks](/sql/create-sink/iceberg/) and [Iceberg catalog connections](/sql/create-connection/#iceberg-catalog) (except GCP BigLake, which remains in private preview), [cluster autoscaling](/clusters/autoscaling/), [AWS Glue Schema Registry connections](/sql/create-connection/#aws-glue-schema-registry), and the `EXCLUDE CONSTRAINTS`, `EXCLUDE ALL CONSTRAINTS`, and `EXCLUDE ALL NOT NULL CONSTRAINTS` options for [handling an upstream constraint drop](/ingest-data/postgres/source-versioning/#handle-upstream-constraint-drop) are out of preview.
- **Faster prepared-statement execution**: A portal is no longer re-described on every execution, which removed a full planning pass per `SELECT` or DML and cut about 12% of `environmentd` CPU on a query with 50 bound parameters, and a transaction that runs many statements no longer searches portal names from the start, which made 10,000 single-row inserts in one transaction 75% faster.
- **Fewer AWS STS requests for IAM-authenticated sources**: PostgreSQL and MySQL connections that authenticate to Amazon RDS and Aurora with an AWS IAM token now reuse the credentials of an `ASSUME ROLE ARN` connection across connection attempts instead of assuming the role again for each one, which took creating and starting a PostgreSQL source from 22 `AssumeRole` calls to 2, and a source reconnect from 8 to 0, so a mass reconnect is much less likely to hit the account's STS rate limit.
- **Faster rehydration on Azure Blob Storage**: Dropping the segments of a fetched blob is cheaper, which in a quick test made rehydration from Azure Blob Storage about 30% faster.
- **Read-only root filesystems in Self-Managed deployments**: With the security context enabled, the operator now runs `environmentd`, `clusterd`, `balancerd`, and the Console with `readOnlyRootFilesystem: true`, writing only to dedicated temporary volumes, which clears Trivy KSV-0014 for those pods; upgrading the operator rolls the existing `balancerd` and Console deployments, because their pod templates change.
- **Self-Managed instances can keep their resource ID across a recreate**: A `Materialize` resource recreated during a restore can carry a `materialize.cloud/last-known-resource-id` annotation so the operator reuses the old resource ID, and so the names derived from it, instead of generating a new one; the operator validates the annotation's format and refuses an ID another resource already holds, and a malformed `materialize.cloud/last-known-active-generation` annotation now fails reconciliation with an error rather than panicking the operator.

### Agent Skills {#v26.53-agent-skills}
- **mz-debug-freshness and mz-optimize-memory**: Both skills now ask before running `EXPLAIN ANALYZE` and `mz_introspection` reads against a production replica, because those reads run as dataflows on the replica they read and can push the lag of its objects higher for a while, or risk a memory kill near the memory limit.

### Guides {#v26.53-guides}
- [Write functions with jq](/transform-data/user-defined-functions/jq/)
- [VS Code extension](/developer-tools/vs-code/)

### Bug Fixes {#v26.53-bug-fixes}
- Fixed renaming a view or materialized view being rejected when the destination name appears in the view's own query even though the name was free, and fixed a rename rewriting the input names stored in that query, which left `SHOW CREATE VIEW` displaying an input under the wrong name.
- Fixed `DELETE ... USING` resolving a reference to the target table at the wrong nesting depth, so a predicate can now refer to the intended target row from inside a subquery.
- Fixed negative Avro `decimal` values whose coefficient needs a wider intermediate representation decoding as their positive magnitude.
- Fixed chained list slices returning elements from outside a preceding slice when a later slice starts past that slice's end; such a slice now returns an empty list.
- Fixed `COPY FROM STDIN` in CSV format being unable to read back a one-column `NULL` written by `COPY TO STDOUT`; a blank line is now a record when one column or none is copied, so a stray blank line in a one-column file becomes a row or an error instead of being skipped, `CR` and `LF` are rejected as the CSV quote character for `STDIN`, and a quoted first field following a byte-order mark now loads as an empty string rather than `NULL`.
- Fixed the MCP developer endpoint's `query_system_catalog` tool matching relation names as text, which let a user schema named `information_schema`, or a quoted name such as `"MZ_CATALOG"`, make an approved query read a user object; the tool now binds every relation it reads to its built-in catalog ID.
- Fixed a Self-Managed rollout that uses `ImmediatelyPromoteCausingDowntime` or `forcePromote` hanging, answering every promotion attempt with `cannot promote leader while initializing`, when `environmentd` restarted after the skip-catchup request was sent.
- Fixed `mz-deploy stage` pointing at a cluster that was never created when the project's cluster name is not a bare identifier, and fixed an incremental stage failing when it recreated an index belonging to an unchanged object and the index collided with the production index of the same name.

## v26.52.0
*Released to Materialize Self-Managed: 2026-11-24* <br>

### Almost 10x better query throughput, compared to v26.48 {#v26.52-qps}

Read-only queries now register and retire in the session that runs them, and sessions now record [statement logging](/self-managed-deployments/query-history/) themselves instead of sending every event to the coordinator. Together with the improvements in [v26.49](#v26.49-qps) and [v26.51](#v26.51-qps), Materialize now serves almost 10 times as many queries per second as v26.48 with statement logging on and 128 or more concurrent clients, and more than 4 times as many as v26.51.

![Queries per second from 16 to 512 concurrent clients against environmentd running 32 CPUs, v26.48 versus v26.51 versus v26.52: with statement logging on, v26.52 improves QPS over v26.48 by 116% to 893%, for example from 3,302 to 32,179 at 512 clients, and with statement logging off, by 70% to 507%, for example from 5,918 to 32,553 at 512 clients](/images/releases/v2652_qps.png)

We tested v26.48, v26.51, and v26.52, running `environmentd` with 32 CPUs and between 16 and 512 concurrent clients issuing point lookups against an indexed view. At 512 clients, we observed throughput in v26.52 improve over v26.48 by 874% with statement logging on, and by 450% with statement logging off. With statement logging on, v26.52 now serves nearly as many queries per second as with it off: 32,179 compared to 32,553 at 512 clients.

### AWS IAM authentication for PostgreSQL connections {#v26.52-aws-iam-authentication-for-postgresql-connections}

`CREATE CONNECTION ... TO POSTGRES` now accepts an `AWS CONNECTION` option, which authenticates to Amazon RDS and Aurora PostgreSQL with a short-lived IAM token instead of a password. Materialize signs a fresh token every time it opens a connection.

The option cannot be combined with `PASSWORD` and requires SSL. For setup steps, see [`CREATE CONNECTION`: PostgreSQL](/sql/create-connection/#postgres-aws-connection-example).

### Query policies, to protect your cluster against expensive ad hoc queries {#v26.52-query-policies}

{{< private-preview />}}

Ad hoc queries can build temporary dataflows or read from object storage on a cluster that serves an application. These queries compete for memory and CPU with the queries your application depends on, and can cause the cluster to run out of memory. A query policy lets you warn about or reject these queries on a cluster, while the indexes and materialized views on the cluster keep running.

For example, to reject unindexed queries:

```mzsql
CREATE QUERY POLICY indexed_reads_only (
  MODE = 'enforce',
  RULES (
    no_temporary_dataflows (action = 'reject', metric = 'query_plan_includes', value = 'temporary_dataflow'),
    no_storage_reads (action = 'reject', metric = 'query_plan_includes', value = 'storage_read')
  )
);

ALTER CLUSTER serving SET (QUERY POLICY = indexed_reads_only);
```

If an unindexed query is run against the serving cluster, it will be rejected:
```mzsql
SET cluster = serving;
SELECT customer_id, sum(amount) FROM orders GROUP BY customer_id;
```
```nofmt
ERROR:  query rejected: this query would build a temporary dataflow
DETAIL:  Query policy "indexed_reads_only" rule "no_temporary_dataflows" applies to this query on cluster "serving".
HINT:  Run EXPLAIN to inspect the query plan. Create an index that serves the query on this cluster, or use a cluster whose query policy permits this plan.
```

To enable query policies, [contact our team](https://materialize.com/support/). For more information, see [Query policies](/clusters/query-policies/).

### Improvements {#v26.52-improvements}
- **`FAILOVER` option for PostgreSQL sources** (private preview): PostgreSQL 17 and later only synchronize a logical replication slot to standby servers if it was created with `FAILOVER`, and you can now set `FAILOVER` when you create a PostgreSQL source so its slot is created that way, for example `CREATE SOURCE pg_source FROM POSTGRES CONNECTION pg_connection (PUBLICATION 'mz_source', FAILOVER)`. The upstream database must be a PostgreSQL 17 or later primary.
- **Faster catalog column lookups**: `pg_attribute` is now indexed on `attrelid`, so the column-introspection queries that `psql \d`, SQLAlchemy, and the PostgreSQL JDBC driver issue become index lookups instead of full scans — in a local measurement with 6,400 objects, `pg_attribute WHERE attrelid = ...` went from 14.6 ms to 3.0 ms at p50 and a mixed catalog workload from 711 to 3,742 queries per second.
- **Smaller source and sink status indexes**: `mz_source_statuses` and `mz_sink_statuses` now keep roughly one copy of the status history rather than nine, so an object that reports a large error no longer inflates the indexes on `mz_catalog_server`.

### Guides {#v26.52-guides}
- [Query policies](/clusters/query-policies/)
- [Backup and restore](/self-managed-deployments/backup-and-restore/) (<red>*Materialize Self-Managed only*</red>)

### Bug Fixes {#v26.52-bug-fixes}
- Fixed a strict serializable read staying pending for the length of a sustained write flood, even after those same writes had advanced the timestamp oracle past the timestamp the read was waiting for.
- Fixed `ALTER CONNECTION` restoring the old public keys of a connection whose keys a concurrent `ROTATE KEYS` had already written to the secret store; connection statements are now replanned against the current catalog when their external validation finishes, and a rotation that conflicts with a catalog change is rejected instead of published.
- Fixed a panic when creating an index shortly after `ALTER TABLE ... ADD COLUMN`, where a writer could see the evolved schema as unregistered because it answered from cached state.
- Fixed a panic when committing writes whose timestamps are rewritten, including table writes and `COPY FROM STDIN`, if the batch being committed had spilled part of its contents into a nested run.
- Fixed `ALTER SYSTEM SET` and `RESET` emitting a misleading "no effect on the current session" notice for parameters that do take effect in the current session; the notice is now limited to the defaults copied into new sessions.
- Fixed any user being able to crash `environmentd`, and to keep it crash-looping through a role default, by setting the `failpoints` session variable; the variable is now `unsafe_failpoints` and is only visible in unsafe mode, and role defaults saved under the old name are dropped at boot.
- Fixed `SUBSCRIBE ... AS OF` on a query with no timeline, such as `SUBSCRIBE (SELECT 1) AS OF 5`, starting at the maximum timestamp instead of the requested one, which also made it fail with an absurd-bounds error when combined with `UP TO`.
- Fixed queries, indexes, and materialized views that filter the output of a window function silently dropping rows whose predicate failed to evaluate; errors such as an invalid cast or a division by zero are now reported as PostgreSQL does, which means an index or materialized view that hits this bug and currently looks healthy will start returning an error after upgrading, until the offending data or predicate is fixed.
- Fixed an Iceberg sink whose target table has an incompatible schema restarting every few seconds and failing the same way each time; it now reports `stalled` once and suspends its dataflow.
- Fixed `records_indexed` and `bytes_indexed` in the source statistics settling above the real key count after an upsert ingestion restarted, because the previous dataflow kept counting while it drained.
- Fixed an input that has never produced data, such as a materialized view on a cluster with no replicas, pinning the startup `as of` of the dataflows that read alongside it, which made indexes on shared inputs replay history they could not use and slowed the read-only phase of a zero-downtime upgrade.
- Fixed the MCP `query` tool requiring a cluster, which left a data product unreadable when discovery reported a null cluster because the role lacks `USAGE` on the product's index cluster; on the agent endpoint `cluster` is now optional and the read runs on the session's default cluster.
- Fixed the MCP server describing the hidden index cluster of a materialized view when reporting hydration, so a working read could be reported as `replica_count: 0`; hydration now follows the cluster the read actually uses.
- Fixed `drop_cluster` in `dbt-materialize` not quoting the cluster name, so a cluster created with a mixed-case name was logged as dropped and left running.
- Fixed installing `dbt-materialize` from PyPI with pip 26.3 or later failing with "Distributions from PyPI cannot declare direct URL dependencies", released as `dbt-materialize` 1.9.14.

## v26.51.1
*Released to Materialize Cloud: 2026-11-19 (v26.51.0)* <br>
*Released to Materialize Self-Managed: 2026-11-20* <br>

### Significant increases in query throughput {#v26.51-qps}

Read-only queries now finish in the session that runs them, instead of taking a round trip through the coordinator. Together with the [improvements in v26.49](#v26.49-qps), Materialize can now serve more than twice as many queries per second as v26.48 with 32 or more concurrent clients.

![Queries per second from 16 to 512 concurrent clients against environmentd running 32 CPUs, v26.48 versus v26.49 versus v26.51: with statement logging on, v26.51 improves QPS over v26.48 by 117% to 164%, for example from 3,302 to 7,487 at 512 clients, and with statement logging off, by 74% to 351%, for example from 5,918 to 24,514 at 512 clients](/images/releases/v2651_qps.png)

We tested v26.48, v26.49, and v26.51, running `environmentd` with 32 CPUs and between 16 and 512 concurrent clients issuing point lookups against an indexed view. At 512 clients, we observed throughput in v26.51 improved over v26.48 by 127% with [statement logging](/self-managed-deployments/query-history/) on, and by 314% with statement logging off. With statement logging off, the gain peaked at 351%, at 128 clients.

### Better freshness when adding tables to MySQL sources {#v26.51-mysql-add-table-freshness}

{{< private-preview />}}

When you add a table to a MySQL source, with `CREATE TABLE ... FROM SOURCE`, Materialize can now snapshot the new table while reading the binlog, as it can for [PostgreSQL sources](#v26.47-postgres-add-table-freshness). This means that existing tables continue making progress during the snapshot. Previously, if you added a new table, progress on existing tables would be halted until the new table's snapshot finished.

### Improvements {#v26.51-improvements}
- **Up to 88% faster hydration and up to 64% less memory for upsert sources, enabled by default on Materialize Self-Managed**: The [new upsert source implementation and buffer pool](#v26.48-upsert-hydration), which in real-world usage on Materialize Cloud cut upsert source hydration times by 49–88% and memory usage by 13–64%, are now enabled by default on Self-Managed, matching Materialize Cloud. This applies to all existing clusters and to new clusters, as long as they have swap enabled, which is the Self-Managed default. Clusters without swap keep the previous implementation. To revert, run `ALTER SYSTEM SET enable_upsert_v2 = false` (<red>*Materialize Self-Managed only*</red>).
- **Source creation in a transaction tolerates concurrent DDL**: Building on the [concurrent DDL support for rename and swap transactions](#v26.49-improvements) in v26.49, a transaction that creates a source no longer fails when another session commits an unrelated catalog change while it is running; the statements are replanned against the current catalog and committed atomically.
- **Faster reads from Google Cloud Storage**: Materialize now fetches a stored object in concurrent 8 MiB ranges rather than over a single connection, which took the median read of a 128 MiB object from about 520 ms to about 125 ms in a benchmark on an `n2-standard-16` instance.
- **A faster Console object explorer**: The workflow graph now draws from a synced copy of the object graph instead of waiting on queries. Opening another object's graph went from about 1,261 ms to about 21 ms in a local measurement. The Maintained Objects critical path panel now reads only the objects upstream of its probe rather than the whole environment, cutting its median call from about 1,400 ms to about 287 ms at 1,000 objects.
- **Consistent column defaults in the catalog**: `mz_catalog.mz_columns.default` now reports SQL `NULL` rather than the string `'NULL'` for table columns without a default, matching sources, views, and materialized views; if you manage tables with the Materialize Terraform provider, upgrade it to v0.11.13 or later before you upgrade Materialize.
- **Balancers drain connections on Self-Managed**: The operator now gives balancer pods a 10-minute termination grace period, configurable through the new `balancerd.terminationGracePeriodSeconds` Helm value, so an eviction, rollout, or node drain lets open client connections finish draining instead of cutting them after 30 seconds.
- **Iceberg sink schema errors name the offending column**: When an Iceberg sink finds an existing table whose schema does not match, the error now names the first field that differs and how it differs, for example `column_499` having type `string` in the table but `long` in the sink, instead of printing both schemas in full.
- **`dbt-materialize` 1.9.13**: Version 1.9.13 of the dbt adapter is released, fixing a `refresh_interval` that sets both `at` and `at_creation` rendering without a separating comma and failing to create the materialized view, `deploy_promote` stopping after the swap commits when `git` is not installed, the permission hints `deploy_init` prints not quoting names that need it, the non-empty-schema hint naming an operation that does not exist, and a profile pointing at PostgreSQL retrying instead of failing with a clear message.

### Guides {#v26.51-guides}
- [Serve results during source stalls](/serve-results/source-stalls/)
- [Handle upstream constraint changes](/ingest-data/sql-server/source-versioning/#handle-upstream-constraint-changes) for SQL Server sources
- [Bin packing](/self-managed-deployments/deployment-guidelines/bin-packing/) (<red>*Materialize Self-Managed only*</red>)
- [Observability tools](/observability/self-managed/o11y-tools/) (<red>*Materialize Self-Managed only*</red>)

### Bug Fixes {#v26.51-bug-fixes}
- Fixed a dataflow retaining memory proportional to the largest batch it consolidated until the dataflow was dropped, a regression introduced in v26.50.0 that affected consolidation during rendering, including the final consolidation of top-K results.
- Fixed `environmentd` dropping its connections to every healthy cluster replica at once when it had been too busy to poll them, because a connection read reported a timeout before the keepalives already waiting in its socket buffer.
- Fixed a cluster process halting with a "cannot serve requested as_of" error, and then repeatedly on replay, after the cluster's only replica reconnected following a network interruption.
- Fixed a replica crash-looping after a restart when a materialized view with a refresh schedule was being replaced and its replacement carried an error past the last refresh.
- Fixed a panic at startup when a materialized view awaiting replacement had read further than the view it replaces had written, for example when the replacement reads a table created after the original last wrote.
- Fixed `environmentd` aborting when the HTTP or WebSocket SQL API returned a `NULL` in an `ARRAY`, `LIST`, or `MAP` built from elements of differing nullability, such as `ARRAY[ROW(1), ROW(x)]`; these constructors now take their element type from all elements rather than the first, as `UNION`, `VALUES`, and `CASE` already do.
- Fixed `CREATE TABLE` silently accepting a column-level `COLLATE` clause that the planner never applied, which also left such a table unable to be re-planned at startup; unsupported collations are now rejected.
- Fixed `GRANT` and `REVOKE ... ON ALL ... IN SCHEMA mz_temp` not raising an error, as the other privilege statements against the temporary schema do.
- Fixed `array_fill` returning a one-dimensional empty array when a requested dimension was zero, and raising an array size error for an empty dimension list; it now returns a zero-dimensional empty array in both cases, matching PostgreSQL.
- Fixed a refresh schedule or hydration burst being stranded, and an otherwise allowed resize being blocked, when the set of sizes a cluster's owner may use shrank while the cluster controller was realizing a configuration that `ALTER CLUSTER` had already accepted.
- Fixed the MCP server's catalog-query validation missing three ways to reference a user object — `TABLE t`, a schema-qualified name shadowed by a common table expression, and the `[u1 AS …]` ID form — and rejecting valid catalog queries that use `TABLE` or `WITH MUTUALLY RECURSIVE`.
- Fixed the Console's role graph breaking every request in the browser tab, until reload, for anyone who opened it after a role named `__proto__` or `cache` was given a member.
- Updated the Console's nginx base image to nginx 1.31.9, the security update described in [v26.50.2](#v26502) (<red>*Materialize Self-Managed only*</red>).

## v26.50.2, v26.49.2, v26.44.2, v26.41.3 {#v26502}
*Released to Materialize Self-Managed: 2026-11-19* <br>

### Security {#v26.50.2-security}
- Updated the Console's nginx base image to nginx 1.31.9
  (`nginx/nginx-unprivileged:alpine`), which fixes the vulnerabilities in F5's
  advisory [K000163930](https://my.f5.com/manage/s/article/K000163930) and the
  [nginx security advisories](https://nginx.org/en/security_advisories.html)
  published with that release: CVE-2026-113425, CVE-2026-118899,
  CVE-2026-120967, CVE-2026-120993, CVE-2026-121810, CVE-2026-123007,
  CVE-2026-123633, CVE-2026-123634, CVE-2026-123640 and CVE-2026-125283.
  Shipped as a patch of every supported line in use: v26.50.2, v26.49.2,
  v26.44.2 and v26.41.3. Each contains only this change over its
  predecessor; v26.41.3 also carries the contents of v26.41.1 and v26.41.2.

## v26.50.1
*Released to Materialize Self-Managed: 2026-11-15* <br>

### Bug Fixes {#v26.50.1-bug-fixes}
- Fixed a dataflow retaining memory proportional to the largest batch it consolidated until the dataflow was dropped, a regression introduced in v26.50.0 that affected consolidation during rendering, including the final consolidation of top-K results.

## v26.50.0
*Released to Materialize Cloud: 2026-11-12* <br>
*Released to Materialize Self-Managed: 2026-11-13* <br>

### Update Azure node pools on your own schedule {#v26.50-azure-node-auto-provisioning}

<red>*Materialize Self-Managed only*</red>

Starting with v18.0.0 of the [Materialize Terraform modules](/self-managed-deployments/installation/#install-using-terraform-modules), the Azure modules provision Materialize nodes with AKS [Node Auto Provisioning](https://learn.microsoft.com/en-us/azure/aks/node-auto-provisioning) (NAP), Azure's managed Karpenter, instead of VMSS node pools. To change VM sizes, you no longer create a second node pool and migrate to it: update the NodePool, cordon the old nodes, and roll out Materialize, and NAP provisions new nodes and removes the old ones once they are empty. NAP does not drain nodes running Materialize pods when their spec changes, so you move the pods on your own schedule.

Moving to NAP is a breaking change. To migrate an existing deployment, follow the [v18.0.0 upgrade notes](https://github.com/MaterializeInc/materialize-terraform-self-managed/blob/v18.0.0/README.md#v1800). For more information, see [Resize node pools](/self-managed-deployments/deployment-guidelines/resize-node-pools/).

### Improvements {#v26.50-improvements}
- **Run Materialize pods in Kubernetes user namespaces**: The operator can now run the `environmentd`, `clusterd`, balancer, and Console pods with `hostUsers: false` through the new `operator.args.enableUserNamespaces` Helm value, so a container escape lands as an unprivileged user on the node rather than as root; it is off by default and requires nodes that permit user namespaces.
- **`dbt-materialize` 1.9.12**: Version 1.9.12 of the dbt adapter is released with fixes for blue/green deployments and error messages, support for dbt-postgres 1.11, and a strict-mode warning, which previously never fired, when a view, materialized view, or table is built in a schema reserved for sources, source tables, and sinks.

### Bug Fixes {#v26.50-bug-fixes}
- Fixed a cast to `time`, `timestamp`, or `timestamptz` failing to parse when a clause's `WITH` follows it, as in `COPY t TO 's3://b/' || now()::timestamp WITH (FORMAT = 'csv')`.
- Fixed a failed query sending a second, duplicate error when its transaction rolled back, which recent versions of client libraries such as `psycopg` reject.
- Fixed `ALTER CLUSTER` not validating a newly referenced hydration size when the hydration strategy was changed together with a resize or an unmanaged-to-managed conversion, rather than on its own.
- Fixed `mz_source_statistics` reporting `snapshot_committed` and a `rehydration_latency` for a table added to an existing source before that table's snapshot had started.
- Fixed a spurious internal consistency error at startup when `environmentd` restarted while a table newly added to a source was still snapshotting.
- Fixed the Console's Codex instructions telling you to run `codex mcp login materialize-agent` while writing the configuration under a different name, so the login command failed with "No MCP server named ... found".
- Fixed a panic in background storage maintenance when two processes raced to clean up the same collection and one found the work already done.

## v26.49.1
*Released to Materialize Cloud: 2026-11-05 (v26.49.0)* <br>
*Released to Materialize Self-Managed: 2026-11-06* <br>

### Serve more queries per second {#v26.49-qps}

Materialize now does less work per query, so it can serve more queries per second when many clients query it at once.

![Queries per second from 16 to 512 concurrent clients against environmentd running 32 CPUs, v26.48 versus v26.49: with statement logging on, QPS improves by 29% to 66%, for example from 3,302 to 4,265 at 512 clients, and with statement logging off, by 49% to 105%, for example from 5,918 to 8,813 at 512 clients](/images/releases/v2649_qps.png)

We tested v26.48 against v26.49, running `environmentd` with 32 CPUs and between 16 and 512 concurrent clients issuing point lookups against an indexed view. At 512 clients, we observed throughput improved by 29% with [statement logging](/self-managed-deployments/query-history/) on, and by 49% with statement logging off. At lower concurrency, the gains were larger, up to 66% with statement logging on and 105% with it off.

### Right size your clusters, using the new Hydration tab on the console {#v26.49-hydration-tab}

The Console's [redesigned cluster page](#v26.47-cluster-details-page) has a new **Hydration** tab that shows how long each replica took to hydrate and the resources required. Use this information to right size your clusters, or diagnose failed hydrations. The page also shows you progress made while a replica is hydrating. To try it, open a cluster and select **Show the new cluster details page** in the breadcrumb bar, and navigate to the "Hydration" tab.

![Hydration tab of the new cluster details page, showing the last successful hydration's duration, peak memory, disk, and heap, and each object's hydration time, slowest first](/images/releases/v2649_hydration.png)

### Advisory {#v26.49-advisory}

**Query plans and performance may change if a SQL Server source table is re-created**: Starting with this release, a table created from a SQL Server source records at most one key, the `PRIMARY KEY` or `UNIQUE` constraint behind its CDC capture instance's index. Previously, Materialize recorded every `PRIMARY KEY` and `UNIQUE` constraint on the upstream table. See [Unique keys](/ingest-data/sql-server/#unique-keys) to understand more.

Materialize uses these constraints to optimize query plans. This change means that moving forward, objects built on top of tables from SQL Server sources might see different performance. For example, a `DISTINCT` over the affected columns may use more memory or CPU as a result.

Query results do not change. However, if you re-ingest an upstream table, objects built on the new version of the upstream table might see different query performance.

Tables created before this release keep every key they recorded. Before you drop a `PRIMARY KEY` or `UNIQUE` constraint that the capture instance does not use from one of these tables, re-create the table in Materialize.

**Upgrade impact**: Before promoting a deployment that re-creates SQL Server source tables, for example through [source versioning](/ingest-data/sql-server/source-versioning/), compare the plans of the objects that depend on them with [`EXPLAIN PLAN`](/sql/explain-plan/). Certain objects, notably objects using `DISTINCT`, might require larger cluster sizes.

### Improvements {#v26.49-improvements}
- **Concurrent DDL for rename and swap transactions is now supported**: Transactions whose DDL consists only of `ALTER ... RENAME` or `ALTER ... SWAP` can now run concurrently while another session runs unrelated DDL. This means it is easier to manage large environments with several concurrent users, who are all concurrently deploying changes to Materialize. Previously, these transactions failed if any other session ran DDL before they committed, even DDL on unrelated objects, such as creating a new view. Transactions that conflict will still fail at commit, such as if a target was missing or a permission was revoked.
- **SQL Server tables key only on the capture instance's index**: A table created from a SQL Server source now records as its key only the `PRIMARY KEY` or `UNIQUE` constraint backing the index its CDC capture instance uses, which SQL Server does not allow dropping while that capture instance is the table's newest one. Other `UNIQUE` constraints are no longer recorded, so dropping one upstream can no longer cause queries in Materialize to return incorrect results. See [Unique keys](/ingest-data/sql-server/#unique-keys).
- **Freshness and cluster details pages on Self-Managed**: The Console's [Freshness page](#v26.48-freshness-page), which tracks p90, p99, p99.9, and maximum freshness across your environment's objects, and its [redesigned cluster details page](#v26.47-cluster-details-page), which charts each replica's CPU, memory, and disk use against its limits, marks when a replica was hydrating or ran out of memory, and ranks the objects using the most memory, are now available on Materialize Self-Managed. To try the cluster details page, open a cluster and select **Show the new cluster details page** in the breadcrumb bar.
- **Improved performance for materialized views on large replicas**: Materialize now batches small writes from materialized views more efficiently on replicas larger than 1600cc. In our tests, this reduced bytes written to the metadata database by 70% for materialized views with steady-state updates.
- **`DROP INDEX` no longer orphans the objects reading from an index**: `DROP INDEX`, with or without `CASCADE`, now fails with an error that names the dependent objects when a materialized view or another index reads from the index, instead of leaving those readers running on an orphaned dataflow, so drop the readers first and drop indexes on the same relation newest first; Terraform configurations that replace such an index need `lifecycle { replace_triggered_by = [...] }` on the materialized view that reads it.
- **Lower catalog server load when connections close**: Closing a connection no longer forces an immediate write to the system tables, which cut `mz_catalog_server` CPU per closed connection from 326 ms to 3 ms in testing, and a closed session can now remain visible in `mz_sessions` for up to about a second.
- **Faster Console views on large clusters**: The Console's freshness, hydration, index, and materialized view views now query catalog data more efficiently for clusters with more than 330 objects, which cut materialization lag queries at 2,000 objects from about 171 seconds to under one second in a benchmark on production-scale catalog data and is intended to reduce `mz_catalog_server` load.
- **Accurate query latency in the SQL Shell**: Below each result, the Console's SQL Shell shows both the round-trip time and the time Materialize spent on the statement, for example `Returned in 148.0ms · 12.0ms in Materialize`, so you can tell how much of a query's latency was spent in Materialize. See [Query timing](/developer-tools/console/sql-shell/#query-timing).
- **Faster TPC-H load generator snapshots**: TPC-H load generator sources now build their snapshot on every worker of the cluster instead of one, so in local testing on a scale-factor-1 source the `lineitem` table became readable after 7.7 seconds on 8 workers, down from 26.0 seconds on 1 worker.
- **PodDisruptionBudgets for the balancer and Console on Self-Managed**: The Materialize operator now creates a PodDisruptionBudget for the balancer and Console deployments, so a node drain evicts at most one of their pods at a time. Operators who manage RBAC outside the Helm chart must grant the operator access to `poddisruptionbudgets`.

### Agent Skills {#v26.49-agent-skills}
- **mz-docs**: The skill now finds pages through the live documentation's `llms.txt` index and fetches them from materialize.com instead of bundling a copy of the docs, so it reads the current documentation and needs network access to materialize.com.

### Guides {#v26.49-guides}
- [Build SCD Type 2 history from an Iceberg sink](/export-data/patterns/scd-type-2-iceberg/)

### Bug Fixes {#v26.49-bug-fixes}
- Fixed the Console's clusters list showing a dash in the Disk column for every replica in Self-Managed deployments that use swap, which now shows swap use as a share of the replica's heap limit.
- Fixed `CASE` expressions with many or deeply nested arms overflowing the stack when creating a view, using excessive memory, or taking time exponential in the nesting depth when the branches contain subqueries; creating one large machine-generated materialized view now raises memory use by 1.2 GiB instead of 3.8 GiB.
- Fixed saving the Console's Alter cluster form during a graceful resize or while a burst replica was running, which could cancel the resize even when only renaming the cluster, or keep the extra replicas of the resize or the burst replica.
- Fixed `SELECT DISTINCT` and `GROUP BY` returning duplicate rows on a view or materialized view column computed from a keyed column by a cast that rounds or truncates sub-microsecond `time`, `timestamp`, or `timestamptz` values.
- Fixed `SET LOCAL` values carrying over to a session's next transaction when a waiting `COMMIT` was canceled, which with connection pooling could make an unrelated query run with another transaction's isolation level or real-time recency setting.
- Fixed the HTTP and WebSocket SQL APIs and the simple query protocol reporting the statement that ends an implicit transaction as successful when the transaction then failed to commit, and fixed the HTTP and WebSocket APIs then continuing with the request's next query.
- Fixed name lookup and source creation in a transaction not seeing a schema renamed earlier in the same transaction, and fixed cluster replica renames in a transaction taking effect before commit and surviving a rollback.
- Fixed `ALTER MATERIALIZED VIEW ... APPLY REPLACEMENT` sometimes succeeding on a materialized view sealed by an unrecoverable source error, which left the catalog showing the new definition while the view's data stayed frozen, and made `CREATE REPLACEMENT MATERIALIZED VIEW` reject an already-sealed target.
- Fixed restarts without a version change re-optimizing every view created since the previous restart, which made startup slow on deployments that recreate views frequently, by caching the optimized plan of `CREATE VIEW` as `CREATE MATERIALIZED VIEW` and `CREATE INDEX` already do.

## v26.48.2
*Released to Materialize Cloud: 2026-10-29 (v26.48.0)* <br>
*Released to Materialize Self-Managed: 2026-10-30* <br>

### Improved hydration times and memory efficiency for upsert sources {#v26.48-upsert-hydration}

<red>*Materialize Cloud only*</red>

Upsert sources that spill to disk now hydrate faster, with significantly lower heap (memory + disk) usage.

![Hydration time and peak memory plus disk usage for an upsert source, old versus new: hydration time drops from 206.1 minutes to 107.9–113.3 minutes, and peak memory plus disk usage drops from 542 GiB to 183–208 GiB](/images/releases/v2648_upsert_hydration.png)

Materialize now uses its own buffer pool to keep hot data in memory and serve sequential work from disk. Previously, this was left to the operating system's swap. In addition, we now apply LZ4 compression to in-progress data while building an upsert source. See our [blog post](https://materialize.com/blog/materialize-out-of-core/) for details on how it works.

We ran our performance tests on Materialize Cloud. We set up a Kafka topic, with a single partition, of about 1.5B messages (roughly 100 GB), holding 956M distinct keys, with records around 100 bytes. We ingested this data into Materialize, using a Kafka Upsert source, on an M.1-1.5xlarge cluster. This cluster size has 98 GB of memory and 586 GB of disk. We measured hydration times as how long it took from `CREATE SOURCE` until every key was indexed and the source was keeping up with the topic. We ran the test four times and observed that hydration times dropped from 206 minutes to between 108 and 113 minutes. Peak memory and disk usage dropped from 542 GiB to between 183 and 208 GiB.

In real-world usage, we observed that hydration times improved by 49-88%. Real-world memory usage improved by 13-64%.

Note that the improved hydration times are most impactful for workloads that spill heavily to disk. Workloads that are fully resident in memory won't see a speedup.

This change has been rolled out to all Materialize Cloud environments and applies to all existing and new clusters. It will be enabled by default in Materialize Self-Managed in the coming weeks.

### Track environment-wide freshness using the new Freshness page in the Console {#v26.48-freshness-page}

<red>*Materialize Cloud only*</red>

The Console's new **Freshness** page lets you track aggregate freshness across your environment. Filter by cluster or schema, time range, and object type to see p90, p99, p99.9, and pMax freshness across the objects. If you're not meeting your freshness target, use the page to find the lagging objects, and start to debug why. The page is available today on Materialize Cloud, and will be available on Self-Managed in two weeks.

![Freshness page filtered to the materialized views on one cluster over 6 hours, showing p90, p99, p99.9, and pMAX lag, a lag over time chart with a 2-second threshold line, and a table of the objects that exceeded it](/images/releases/v2648_freshness.png)

### Use Kafka sink headers to deliver transactional updates to your consumers {#v26.48-kafka-sink-headers-ga}

Every Kafka sink now attaches a `materialize-sink-id` header to each message by default. This is especially useful if you load data from Kafka into an external system, like a warehouse or analytics store, and want that system to stay transactionally consistent with Materialize. Downstream loaders can use the header to match each message to the sink's progress topic and only expose fully committed timestamps, without querying Materialize. To get started, see [Transactional downstream updates using Kafka](/export-data/patterns/transactional-downstream-updates-kafka/).

The `HEADERS` option is also now generally available, after being in private preview. `HEADERS` adds the entries of a `map[text => text]` or `map[text => bytea]` column as headers on every message the sink produces, so you can attach custom headers to each message using data in Materialize. For more information, see [`CREATE SINK`: Headers](/sql/create-sink/kafka/#headers).

### Drop upstream `NOT NULL` constraints from your MySQL database, without downtime in Materialize {#v26.48-exclude-not-null-constraints}
Materialize now allows you to `EXCLUDE ALL NOT NULL CONSTRAINTS` when creating a table from a MySQL source, as it already did for PostgreSQL sources. When turned on, every column is ingested as nullable, so you can drop `NOT NULL` constraints upstream without causing your table to error. `PRIMARY KEY` and `UNIQUE` constraints are still recorded, and primary key columns remain `NOT NULL`.

```mzsql
CREATE TABLE orders
  FROM SOURCE mysql_source (REFERENCE mydb.orders)
  WITH (EXCLUDE ALL NOT NULL CONSTRAINTS);
```

For more details, see [`CREATE TABLE ... FROM SOURCE`](/sql/create-table/mysql/) for MySQL and the guide on [excluding nullability constraints](/ingest-data/mysql/source-versioning/#excluding-nullability-constraints).

### Improvements {#v26.48-improvements}
- **Fewer Kafka clients on replicas running many sources**: A worker now creates a Kafka reader consumer only once it is responsible for a partition of the source's topic, instead of one per source per worker, which on a four-worker replica with 11 mostly single-partition sources cut the replica's Kafka clients from 55 to 24. Each consumer runs a thread per broker, so the old count was what drove the CPU throttling and degraded freshness seen with a few hundred sources on one replica.
- **Time zone data updated to 2026e**: Materialize now ships IANA time zone data 2026e, in which `America/Winnipeg`, `Canada/Central`, `America/Rainy_River`, and `America/Inuvik` stop falling back on 2026-11-01 and keep their summer offsets year-round, and `EST5EDT`, `CST6CDT`, `MST7MDT`, and `PST8PDT` return to US federal rules.
- **External autoscaling for the connection balancer**: The `Materialize` resource gains a `balancerdExternallyScaled` field, and `Balancer` an `externallyScaled` field, that stop the Kubernetes operator from reasserting the balancerd Deployment's replica count on every reconcile, so a HorizontalPodAutoscaler can own it. `balancerdReplicas` then only seeds the count when the Deployment is first created.

### Guides {#v26.48-guides}
- [Fine tune for sub-second freshness](/transform-data/freshness/subsecond-freshness/)
- [Troubleshooting Iceberg sinks](/export-data/iceberg-troubleshooting/)
- [Iceberg sinks with S3-compatible storage and REST catalogs](/export-data/iceberg-rest/)
- [Transactional downstream updates using Kafka](/export-data/patterns/transactional-downstream-updates-kafka/)

### Bug Fixes {#v26.48-bug-fixes}
- Fixed PostgreSQL sources where a table whose ingestion had ended in an error (an upstream `TRUNCATE`, an incompatible schema change, or a dropped upstream table) resumed from its last position after a restart and silently skipped every upstream change made while it was in error, leaving the table with incorrect contents (<red>*Materialize Self-Managed only*</red>).
- Fixed PostgreSQL sources where an upstream `TRUNCATE` applied while a newly added table was still snapshotting left that table serving stale rows without reporting an error (<red>*Materialize Self-Managed only*</red>).
- Fixed a security vulnerability in the `rustls-webpki` dependency (RUSTSEC-2026-0382), where certificate verification could accept certificate paths containing distrusted emSign intermediates whose private keys are publicly known (<red>*Materialize Self-Managed only*</red>).
- Fixed a security vulnerability in the `ctutils` dependency (RUSTSEC-2026-0385), where operations intended to run in constant time could branch on secret values, potentially leaking them through side channels (<red>*Materialize Self-Managed only*</red>).
- Fixed a PostgreSQL source's replica growing until it was killed for running out of memory when upstream schema validation kept failing while the replication stream was silent. The validator retried without pausing and filled an unbounded error queue that is drained only on a keepalive. It now reports each failure once.
- Fixed `ALTER CONNECTION` panicking when run on an Iceberg catalog connection, or on the parent S3 or GCP connection that an S3 Tables or BigLake catalog uses.
- Fixed the `dbt-materialize` cluster and schema ownership checks that guard a blue/green deployment never raising anything, because they subtracted the set of objects under deployment the wrong way around. They now also treat membership in the owning role as ownership, which is how Materialize itself decides whether a role may run the swap that `deploy_promote` performs.

## v26.47.1
*Released to Materialize Cloud: 2026-10-29* <br>
*Released to Materialize Self-Managed: 2026-10-30* <br>

### Bug Fixes {#v26.47.1-bug-fixes}
- Fixed `DISTINCT ON` and per-group `LIMIT 1` queries returning no rows when an equality filter on a non-key column is applied on top of them, a regression present since v26.34.0.

## v26.47.0
*Released to Materialize Cloud: 2026-10-22* <br>
*Released to Materialize Self-Managed: 2026-10-23* <br>

### Turn cast errors into `NULL`s with `TRY_CAST` {#v26.47-try-cast}

`TRY_CAST(<expr> AS <type>)` evaluates an expression once and attempts to cast it to the target type. It produces `NULL` instead of an error when the value cannot be converted. This means that bad values in an ingest pipeline don't cause errors that block reads.

```mzsql
CREATE TABLE raw_orders (id int, amount text);
INSERT INTO raw_orders VALUES (1, '19.99'), (2, 'N/A'), (3, '250');

CREATE MATERIALIZED VIEW orders AS
  SELECT id, TRY_CAST(amount AS numeric(10, 2)) AS amount
  FROM raw_orders;

SELECT * FROM orders ORDER BY id;
```
```nofmt
 id | amount
----+--------
  1 |  19.99
  2 |
  3 |    250
```
In the example above, using `TRY_CAST` makes the materialized view `orders` gracefully handle errors, so that reads succeed. If you used just `CAST`, every read of `orders` would fail with `invalid input syntax for type numeric: "N/A"`.

Note that casts between a few Materialize-internal types, such as `regclass` and `mz_aclitem`, are not supported. For more details, see [`CAST` and `TRY_CAST`](/sql/functions/cast/#try_cast).

### View memory and disk usage on the new cluster details page {#v26.47-cluster-details-page}

The Console's redesigned cluster details page charts each replica's CPU, memory, and disk use against its limits, marks when a replica was hydrating or ran out of memory, and ranks the objects using the most memory. It is available today on Materialize Cloud, and will be available on Self-Managed next week. To try it, open a cluster and select **Show the new cluster details page** in the breadcrumb bar.

![Metrics tab of the new cluster details page, showing CPU and memory and disk usage against their limits, replica status with out-of-memory events, and the top 10 objects by memory](/images/releases/v2647_cluster_details.png)

### Safely drop upstream `NOT NULL` constraints in your Postgres sources {#v26.47-exclude-not-null-constraints}
Materialize now allows you to `EXCLUDE ALL NOT NULL CONSTRAINTS` when creating a table from a Postgres source. Every column is ingested as nullable, so you can drop `NOT NULL` constraints upstream without causing your table to error. `PRIMARY KEY` and `UNIQUE` constraints are still recorded, and primary key columns remain `NOT NULL`.

```mzsql
CREATE TABLE orders
  FROM SOURCE pg_source (REFERENCE public.orders)
  WITH (EXCLUDE ALL NOT NULL CONSTRAINTS);
```

For more details, see [`CREATE TABLE ... FROM SOURCE`](/sql/create-table/postgres/) for PostgreSQL and the guide on [handling upstream constraint drops](/ingest-data/postgres/source-versioning/#handle-upstream-constraint-drop).

### Better freshness when adding tables to PostgreSQL sources {#v26.47-postgres-add-table-freshness}

{{< private-preview />}}

When you add a table to a PostgreSQL source, with `CREATE TABLE ... FROM SOURCE`, Materialize can now snapshot the new table while reading the replication stream. This means that existing tables continue making progress during the snapshot. Previously, if you added a new table, progress on existing tables would be halted until the new table's snapshot finished.

Note that adding a table still briefly restarts the source dataflow, and if the dataflow restarts again before the snapshot finishes (for example, after a replica resize or another table change), the other tables pause until Materialize catches back up on the replication stream. The cluster also uses additional memory while the new table hydrates.

The snapshot and the replication stream now run at the same time on the same replica. On a single-worker replica (`25cc` or `50cc`), existing tables still fall behind during the snapshot. Before adding a table, use a source cluster size of `100cc` or larger, or temporarily resize it up for the snapshot.

### Improvements {#v26.47-improvements}
- **Zero-downtime upgrades wait less before promoting**: A rollout no longer applies a full stability wait to replicas created during that rollout, and no longer waits on collections or replicas that the outgoing deployment has not hydrated either.
- **Lower connection balancer memory per connection**: Idle connections through the connection balancer now use about a third less memory, so a self-managed deployment with the 256 MiB default is no longer killed for running out of memory at roughly 3,800 connections.
- **`min` and `max` over arrays and lists**: `min` and `max` now accept arrays and lists, and lists gain the `<>`, `<`, `<=`, `>`, and `>=` operators. Arrays with the same elements in differently shaped dimensions now sort as they do in PostgreSQL, which changes `<`, `ORDER BY`, `greatest`, and `least` for those arrays.

### Guides {#v26.47-guides}
- [Understand the query lifecycle](/serve-results/query-lifecycle/)
- [Optimize point lookups with long `IN` lists](/transform-data/optimization/#long-in-lists)

### Bug Fixes {#v26.47-bug-fixes}
- Fixed the liveness probe restarting `environmentd` during a slow startup once client connections had filled its external SQL port, which could cause a restart loop. The operator now probes `environmentd`'s internal SQL port, except in deployments using password, SASL, or OIDC authentication.
- Fixed `GRANT`, `REVOKE`, `ALTER ... OWNER`, and `ALTER CONNECTION` on a connection crashing Materialize, or rerunning a sink from its old definition, when a sink using that connection had been changed with `ALTER SINK ... SET FROM`.
- Fixed `environmentd` crashing when a query passes a non-constant first argument to `regexp_extract`; it now returns an error.
- Fixed Iceberg sinks over relations with nested columns, such as arrays, stalling with a schema mismatch error after a Materialize restart.
- Fixed a zero-downtime upgrade never becoming ready to promote when resuming an environment that had been stopped for more than two hours.
- Fixed freshness stalling after an automatic hydration burst ended, by keeping the burst replicas until a steady replica has caught up.
- Fixed up to 40 ms of added latency per parameterized query for clients that send each protocol message separately, such as node-postgres before 8.14.1.
- Fixed `mz_uptime()` returning a different value for each occurrence in a query, which made queries combining it with `INTERSECT` fail or return wrong results.
- Fixed a crash when a query that emits timestamp notices ran concurrently with a `DROP INDEX` on an index it reads.
- Fixed SQL Server sources failing to decode an update to a table with a `NOT NULL` large object column when the update did not change that column.
- Fixed the committed offset for a PostgreSQL source jumping backwards after a restart when a new table had been added to the source.
- Fixed `mz_cluster_replica_metrics_history` recording `NULL` CPU and memory for the second and later processes of multi-process replicas.
- Fixed the connection balancer dropping a query that a client sent in the same write as its password.

## v26.46.1
*Released to Materialize Cloud: 2026-10-20* <br>
*Released to Materialize Self-Managed: 2026-10-20* <br>

### Bug Fixes {#v26.46.1-bug-fixes}
- Fixed Iceberg sinks over a relation with a nested column, such as an array, stalling with `Iceberg table '...' schema does not match expected schema` when resuming against a table the catalog created, which happens after a Materialize restart; Materialize no longer requires the catalog's field IDs to match its own, and assigns field IDs to nested types in the breadth-first order most catalogs use.
- Fixed reduced persist read throughput in Self-Managed deployments that use Google Cloud Storage, which since v26.45.0 have sent all concurrent persist reads over a single HTTP/2 connection. To spread these reads across multiple connections, run `ALTER SYSTEM SET persist_blob_http_pool = 'gcs';` as the `mz_system` user, or add the setting to your [system parameters ConfigMap](https://materialize.com/docs/self-managed-deployments/configuration-system-parameters/); it takes effect without a restart.

## v26.46.0
*Released to Materialize Cloud: 2026-10-15* <br>
*Released to Materialize Self-Managed: 2026-10-16* <br>

### Kafka sink message attribution {#v26.46-kafka-sink-id-header}

{{< private-preview />}}

Kafka sinks can now attach a `materialize-sink-id` header carrying the sink's ID to every message they produce, so a consumer of a topic that several sinks write to can tell which sink produced each message. For more information, see [`CREATE SINK`: Headers](/sql/create-sink/kafka/#headers).

### Exclude upstream constraints from MySQL source tables {#v26.46-mysql-exclude-constraints}

{{< public-preview />}}

`CREATE TABLE ... FROM SOURCE` now accepts `EXCLUDE CONSTRAINTS` and `EXCLUDE ALL CONSTRAINTS` for MySQL sources, as it already did for PostgreSQL sources. This lets you drop a `PRIMARY KEY`, `UNIQUE`, or `NOT NULL` constraint upstream without stalling ingestion:

- `EXCLUDE CONSTRAINTS` excludes the `PRIMARY KEY` and `UNIQUE` constraints you name.
- `EXCLUDE ALL CONSTRAINTS` excludes every constraint, including `NOT NULL`, so the table has no keys and every column is nullable.

For more information, see [Handle upstream constraint drop](/ingest-data/mysql/source-versioning/#handle-upstream-constraint-drop).

### Advisory {#v26.46-advisory}

- **Self-Managed: Potential performance regression for upsert sources**: This release may regress the performance of [upsert sources](/ingest-data/#upsert-sources), such as Kafka sources that use `ENVELOPE UPSERT`, in Materialize Self-Managed deployments.

  **Upgrade impact**: If you run Materialize Self-Managed with upsert sources, hold off on upgrading to v26.46.0. Self-Managed deployments without upsert sources require no action.

### Improvements {#v26.46-improvements}
- **Replication-factor changes during a cluster reconfiguration**: `ALTER CLUSTER ... SET (REPLICATION FACTOR ...)` is now accepted while a graceful reconfiguration is in flight, preserving the dimensions and the deadline you did not name, so you can scale a stuck reconfiguration down to zero or cancel it by restoring the original configuration instead of waiting it out.
- **Zero-downtime deployment readiness follows replica hydration**: Zero-downtime deployments no longer restart their stability period when the new deployment restarts to pick up DDL changes, and now wait for every replica of a cluster to hydrate before cutting over.
- **Read-then-write statements no longer take a table write lock**: `DELETE`, `UPDATE`, and `INSERT` statements that read before writing no longer hold a per-table write lock between the read and the write.
- **Lower memory when ingesting wide schemas**: Sources with wide schemas now need less memory to write their data.
- **Kafka broker addresses are checked against private IP ranges**: In Materialize Cloud, Kafka connections that reach brokers directly (not through PrivateLink or an SSH tunnel) now fail with `Broker address resolved to a private IP` if a broker resolves to a private address. Existing sources and sinks using such brokers stall the next time they reconnect.
- **Creating and altering network policies is disabled by default in Self-Managed**: The operator Helm chart now disables `CREATE NETWORK POLICY` and `ALTER NETWORK POLICY`, because self-managed access paths such as port-forwards don't preserve the client IP. Existing policies are still enforced. To manage network policies, set `operator.args.enableDatabaseNetworkPolicies: true`.
- **Lower `mz_catalog_server` load from open cluster pages**: Open cluster detail pages in the Console put much less load on the `mz_catalog_server` cluster.

### Bug Fixes {#v26.46-bug-fixes}
- Fixed casts from `"char"` to numbers and other non-string types, which panicked the optimizer during constant folding or crashed the replica running an operator over a `"char"` column; `"char"` to `int4` now yields the byte value, and every other target goes through the text representation.
- Fixed `EXPLAIN ANALYZE CPU` and `EXPLAIN ANALYZE CLUSTER CPU` counting operators nested inside regions more than once, which reported 1.5x to 3x the real CPU time for joins, reduces, and `TopK`.
- Fixed `offset_committed` in `mz_source_statistics` reporting the progress of a source's slowest export for every one of its exports, so a subsource or table that is still snapshotting no longer inflates the ingestion lag reported for the others.
- Fixed `COPY FROM` a URL decoding the response body into the target table when the server answered with a 4xx or 5xx status, which now fails with `server returned HTTP <code>`.
- Fixed the MCP server returning an HTTP 422 error for a `tools/call` request without the optional `arguments` field.
- Fixed the MCP server returning an HTTP 422 error, rather than a JSON-RPC "method not found" error, for unsupported methods that include `params`.

## v26.45.1
*Released to Materialize Cloud: 2026-10-08* <br>
*Released to Materialize Self-Managed: 2026-10-09* <br>

### Alerting for Self-Managed {#v26.45.1-alerting}

<red>*Materialize Self-Managed only*</red>

Starting with v16.0.0 of the [Materialize Terraform modules](/self-managed-deployments/installation/#install-using-terraform-modules), the monitoring stack ships with ready-made alerts, so you hear about a problem before your users do:

- **Ready-made alert rules**: 34 alerts are on by default, covering Materialize and the Kubernetes platform under it. They include `environmentd` going down, clusters stuck hydrating, replicas nearing their memory limit or being OOM-killed, and panics in Materialize's logs.
- **Route each alert to whoever acts on it**: Every alert carries a severity and an audience, `platform` for the team operating the deployment and `workload` for the teams that own the clusters, so you can send each to the right people.
- **Notify the tools your team already uses**: Configure PagerDuty, Slack, Microsoft Teams, email, or webhook receivers from Terraform.

A default install configures no receiver, so alerts notify nobody until you add one. For more information, see [Alerting](/observability/self-managed/alerting/) and [Customize alerting](/observability/self-managed/customize-alerting/).

### Improvements {#v26.45.1-improvements}
- **External dependency monitoring for Self-Managed**: Starting with v15.0.0 of the [Materialize Terraform modules](/self-managed-deployments/installation/#install-using-terraform-modules), new **Materialize Persist (Storage)** and **Materialize Consensus (Metadata)** dashboards show the object storage and metadata database that Materialize depends on, so you can tell quickly whether a problem is in Materialize or in one of its dependencies.
- **`sum` and `avg` over `interval`**: `sum(interval)` and `avg(interval)` now work and return `interval`, matching PostgreSQL.
- **Improved compatibility with PostgreSQL ODBC clients**: Queries that psqlODBC generates with `OPERATOR(pg_catalog.=)` syntax now parse instead of failing.
- **Lower memory for `MIN` and `MAX`**: A materialized view or index computing a single `MIN` or `MAX` over an input that receives updates or deletes no longer keeps an extra copy of its input in memory.
- **Lower `SUBSCRIBE` and query latency**: Introspection logging now processes its events in bounded chunks instead of all at once, so it no longer holds up `SUBSCRIBE` results and indexed queries on the same replica.
- **Kubernetes API server certificates need a subject alternative name (Self-Managed)**: The Materialize operator, `environmentd`, and `mz-debug` now reject a Kubernetes API server certificate that names its host only in its common name. EKS, GKE, AKS, and kind are unaffected; if you use hand-issued API server certificates, check them before upgrading.
- **Schema registry and `COPY FROM` server certificates need a subject alternative name**: Confluent Schema Registry connections, `COPY FROM` URLs, and the OIDC issuer fetch now reject a server certificate that names its host only in its common name, so reissue any such certificate with a matching subject alternative name before upgrading. A schema registry certificate that is byte-for-byte identical to the connection's `SSL CERTIFICATE AUTHORITY` is still trusted.
- **Kubernetes events from the Materialize operator**: The operator now publishes Kubernetes events when it fails to reconcile a `Materialize`, `Balancer`, or `Console` resource and at each `Materialize` rollout phase, so `kubectl describe` shows why a resource is not progressing.

### Agent Skills {#v26.45.1-agent-skills}
- **`mz-demo-data`**: A new skill that creates continuously updating synthetic data inside Materialize using views over `mz_now()`, with no Kafka or external load generator, in a `materialize_demo` schema that one `DROP SCHEMA` removes.

### Bug Fixes {#v26.45.1-bug-fixes}
- Fixed zero-downtime deployment cut-overs that could stall for hours on environments with a large catalog audit log.
- Fixed `DISCARD ALL` not reporting the parameters it resets, which caused connection poolers such as pgbouncer to lose track of values like `application_name`.
- Fixed the Console showing different cluster utilization on different pages, and reporting memory and CPU per process rather than combined for multi-process replicas.

## v26.44.1
*Released to Materialize Cloud: 2026-10-01* <br>
*Released to Materialize Self-Managed: 2026-10-02* <br>

### Advanced SSO (OIDC, SAML and SCIM) for Self-Managed {#v26.44.1-advanced-sso}

<red>*Materialize Self-Managed only*</red>

{{< public-preview />}}

Self-Managed deployments can now use advanced single sign-on (SSO). Users sign in to Materialize with your identity provider (IdP), such as Okta, instead of a separate Materialize password:

- **Sign in with [SAML](/self-managed-deployments/sso/advanced/identity-providers/#saml-via-polis) or [OIDC](/self-managed-deployments/sso/advanced/identity-providers/#direct-oidc)**, whichever protocol your IdP already uses.
- **Provision users and groups with [SCIM](/self-managed-deployments/sso/advanced/identity-providers/#scim-via-polis)**, so users are created and deactivated in Materialize as they change in your IdP.
- **[Map IdP groups to Materialize roles](/self-managed-deployments/sso/advanced/role-mapping/)**: roles follow a user's IdP groups every time they sign in, with no manual `GRANT` or `REVOKE` statements required.

Advanced SSO is deployed with the [Materialize Terraform modules](/self-managed-deployments/installation/#install-using-terraform-modules) and requires a license key with the advanced SSO entitlement (see [Prerequisites](/self-managed-deployments/sso/advanced/prerequisites/)). You can deploy it as part of a new installation on [AWS](/self-managed-deployments/sso/advanced/install-on-aws/), [GCP](/self-managed-deployments/sso/advanced/install-on-gcp/), or [Azure](/self-managed-deployments/sso/advanced/install-on-azure/), or [add it to an existing installation](/self-managed-deployments/sso/advanced/existing-installation/). For more information, see [Advanced SSO (OIDC, SAML and SCIM)](/self-managed-deployments/sso/advanced/).

### SCIM group-to-role mapping is generally available on Materialize Cloud {#v26.44.1-scim-group-to-role-mapping}

<red>*Materialize Cloud only*</red>

Syncing identity provider groups to Materialize via SCIM is now generally available, graduating from private preview. You can manage who has access to what in Materialize directly from your identity provider (IdP):

- **Map IdP groups to custom organization roles**, so members of a group automatically receive the right level of access to your Materialize organization.
- **Sync group membership to database roles**: when a user reconnects, they are granted membership in database roles with names matching their IdP groups, with no manual `GRANT` or `REVOKE` statements required.

As team members join, leave, or change teams, updating their group membership in your IdP keeps their access in Materialize aligned. Set it up in the [Materialize Console](/developer-tools/console/) or with Terraform. For more information, see [Sync IdP groups](/security/cloud/users-service-accounts/sync-idp-groups/).

### Improved query latency under load {#v26.44.1-improved-query-latency-under-load}

We've changed how Materialize serves indexed queries under heavy load. In our tests, the client-side p99 latency of single-key lookups running next to heavy scans dropped from 3.64s to 37ms. Excluding the network round trip, the server-side p99 latency dropped from 3.61s to 3ms.

![Client-side latency of single-key lookups running next to heavy scans, with offload disabled (2 to 4 seconds) and enabled (about 30 ms)](/images/releases/v2644_query_latency.png)

We've done this by offloading heavy `SELECT` queries onto separate threads. Previously, heavy `SELECT` queries (such as a filter on a key that matches millions of rows) caused head-of-line blocking. Now, these queries run on separate threads, allowing smaller lookups to keep running in parallel. Concurrent heavy scans also finish faster, because they run side by side instead of queuing on one worker. Queries that read little data are unaffected.

### Operational dashboards for Self-Managed {#v26.44.1-operational-dashboards}

<red>*Materialize Self-Managed only*</red>

Starting with v13.1.2 of the [Materialize Terraform modules](/self-managed-deployments/installation/#install-using-terraform-modules), the monitoring stack installs new Grafana dashboards for operating Materialize day to day:

- **Environment dashboards**: Follow an upgrade as it rolls out with **Materialize Upgrade**, which shows Kubernetes events, blue/green generation progress, and the operator's reconciliation loop. It requires Materialize v26.41.0 or later for full coverage. View logs and Kubernetes events from your Materialize workloads with **Materialize Logs and Events**.
- **Infrastructure dashboards**: View logs and events from the monitoring stack, Kubernetes system components, and the node journal with **Infrastructure Logs and Events**. Inspect a single node's CPU, memory, network, storage, pods, and conditions with **Infrastructure Node Detail**.

![Materialize Upgrade dashboard during a blue/green upgrade, showing the old and new generations' hydration progress, worst-case lag, pods, and versions](/images/releases/v2644_upgrade_dashboard.png)

For more information, see [Grafana](/observability/self-managed/grafana/) and the [list of available dashboards ⧉](https://materializeinc.github.io/materialize-monitoring/dashboards/all/).

### Improvements {#v26.44.1-improvements}
- **Improved freshness, by addressing slow object storage reads**: A single hung read from object storage, such as one on a connection that died without closing, could hold back every dataflow that depends on it. Materialize now retries a read that is still outstanding after 2 seconds on a second, independent connection and uses whichever response arrives first. In Materialize Cloud, this cut reads slower than 4 seconds by about 70%.
- **Dynamic balancerd configuration for Self-Managed**: Pointing `spec.balancerdConfigmapName` on a `Materialize` resource, or `spec.configmapName` on a standalone `Balancer`, at a ConfigMap you own containing `config.json` lets you change balancerd settings such as `balancerd_max_connections` without restarting balancer pods, with balancerd rereading the file about once a second after Kubernetes propagates an update.
- **Connection limits in balancerd count connections from accept**: `balancerd_max_connections` now counts every connection from the moment it is accepted rather than only those that completed the startup sequence, so a connection over the limit is closed rather than answered with an error, and the new `balancerd_pre_resolved_timeout` (default 60 seconds, `0` disables) closes a connection that has not finished TLS negotiation, startup, and authentication within it.
- **Lower balancerd memory use per connection**: `balancerd` now builds the TLS connector for its upstream `environmentd` connections once at startup instead of once per connection, which takes certificate parsing out of connection setup and cuts memory held per proxied TLS connection by roughly a factor of ten in local measurement, leaving more headroom under `balancerd_max_connections` for a given memory limit.
- **`uuid` columns in Iceberg sinks**: An Iceberg sink now creates `uuid` columns as Iceberg `string`, in the lowercase hyphenated form, rather than `fixed[16]`, so a sink can target a catalog with no fixed-width binary type such as Unity Catalog; a table already created with a `fixed[16]` column stays writable.
- **Longer retention for replica hydration history**: `mz_internal.mz_replica_hydration_history` now keeps completed hydration episodes for 120 days on its own retention setting, while `mz_internal.mz_object_hydration_history` stays at 30 days, so a longer window of replica history is available for capacity planning.
- **PostgreSQL sources are identifiable upstream**: Connections a PostgreSQL source opens to the upstream database, including its replication connection, now set `application_name` to `materialize`, so you can pick them out in `pg_stat_activity`.

### Agent Skills {#v26.44.1-agent-skills}
- **`mz-` skill names**: The Materialize agent skills are renamed to the `mz-` prefix — `materialize-dbt` is now `mz-dbt`, `materialize-docs` is now `mz-docs`, and `mcp-developer-analysis` is now `mz-health-check`, for example — so if you installed them with `npx skills`, remove the old copies so each skill appears only once.
- **`mz-health-check`**: The health check now reports materialized views on clusters with no replicas, which stop advancing and hold back compaction of every input they read, so their storage keeps growing.

### Guides {#v26.44.1-guides}
- [Protect sensitive columns](/security/patterns/protect-sensitive-columns/)
- [PostgreSQL: Troubleshoot a stuck snapshot](/ingest-data/postgres/stuck-snapshot/)
- [MySQL: Supported database operations](/ingest-data/mysql/#supported-database-operations)
- [Troubleshoot slow queries](/serve-results/troubleshooting/slow-queries/)
- [Troubleshoot unresponsive queries](/serve-results/troubleshooting/unresponsive-queries/)
- [Troubleshoot expensive queries](/serve-results/troubleshooting/expensive-queries/)
- [Troubleshoot hydration failures](/clusters/troubleshoot-clusters/hydration-failures/)

### Bug Fixes {#v26.44.1-bug-fixes}
- Fixed a panic in PostgreSQL sources when the replication stream carried messages committed before Materialize read a table's schema, which may have described an incompatible shape; each table now records the upstream LSN its schema was read at and ignores replication messages from before it.
- Fixed a security vulnerability in the `postgres-protocol` dependency (GHSA-5x78-73v4-xg6w), where a malicious PostgreSQL server could exhaust client CPU by supplying an unbounded SCRAM iteration count during authentication; iteration counts above 2,000,000 are now rejected.
- Fixed a security vulnerability in the `imbl` dependency (RUSTSEC-2026-0292), a double free or use-after-free in the chunk and inline-array removal paths when an element's `Drop` panics.
- Fixed `dbt-materialize` running unit tests on the session's default cluster instead of the cluster configured in the dbt profile.

## v26.43.0
*Released to Materialize Cloud: 2026-09-24* <br>
*Released to Materialize Self-Managed: 2026-09-25* <br>

### Iceberg support for Databricks on Azure {#v26.43-iceberg-support-for-databricks-on-azure}

{{< public-preview />}}

Iceberg sinks can now write to Apache Iceberg tables registered in [Databricks
Unity Catalog](/export-data/iceberg-databricks/) on Azure, where catalogs store
their data in Azure Data Lake Storage Gen2. Set `STORAGE PROVIDER = 'adls'` on
the Iceberg catalog connection alongside `ACCESS DELEGATION =
'vended-credentials'`, and Materialize writes to Azure Data Lake Storage with
temporary, table-scoped credentials that Unity Catalog vends. Materialize
refreshes both the OAuth2 token and the vended credentials while the sink runs,
so the sink needs no Azure credentials of its own.

```mzsql
CREATE SECRET databricks_oauth
  AS '<client_id>:<client_secret>';

CREATE CONNECTION iceberg_catalog_connection TO ICEBERG CATALOG (
    CATALOG TYPE = 'rest',
    URL = 'https://adb-<workspace_id>.<region_id>.azuredatabricks.net/api/2.1/unity-catalog/iceberg-rest',
    WAREHOUSE = '<catalog_name>',
    CREDENTIAL = SECRET databricks_oauth,
    OAUTH2 SERVER URL = 'https://adb-<workspace_id>.<region_id>.azuredatabricks.net/oidc/v1/token',
    SCOPE = 'all-apis',
    ACCESS DELEGATION = 'vended-credentials',
    STORAGE PROVIDER = 'adls'
);

CREATE SINK <sink_name>
  IN CLUSTER <sink_cluster>
  FROM <my_materialize_object>
  INTO ICEBERG CATALOG CONNECTION iceberg_catalog_connection (
    NAMESPACE = '<unity_catalog_schema>',
    TABLE = '<my_iceberg_table>'
  )
  MODE APPEND
  WITH (COMMIT INTERVAL = '<commit_interval>');
```

For more information, see:
- [Guide: Databricks Unity Catalog](/export-data/iceberg-databricks/)
- [`CREATE CONNECTION`: Iceberg catalog](/sql/create-connection/#iceberg-catalog), including [storage access delegation](/sql/create-connection/#iceberg-catalog-access-delegation)
- [`CREATE SINK`: Iceberg](/sql/create-sink/iceberg/), including [append mode](/sql/create-sink/iceberg/#append-mode)

### Claude Code and Codex plugins for Materialize {#v26.43-agent-skills-plugins}

The [Materialize agent skills](/developer-tools/mcp-server/coding-agent-skills/)
are now available as a plugin for Claude Code and Codex. The plugin installs all
the skills at once, and helps you keep them up to date automatically.

In Claude Code:

```
/plugin marketplace add MaterializeInc/agent-skills
/plugin install materialize@materialize
```

In Codex:

```bash
codex plugin marketplace add MaterializeInc/agent-skills
codex plugin add materialize@materialize
```

If you installed the skills with `npx skills`, remove them before you install
the plugin, so each skill appears only once. For more information, see [Agent
Skills](/developer-tools/mcp-server/coding-agent-skills/#install-as-a-plugin).

### Improvements {#v26.43-improvements}
- **Graceful cluster resizes wait for replacements to catch up**: A graceful resize now retires the outgoing replicas only once the new replicas have hydrated and caught up to the replicas they replace, so cut-overs no longer stall query progress. A resize that cannot catch up in time follows its `ON TIMEOUT` policy, which defaults to `ROLLBACK`.
- **Swap usage in replica metrics**: `mz_internal.mz_cluster_replica_metrics` and `mz_cluster_replica_metrics_history` now report `swap_bytes` for each replica process, and `mz_internal.mz_cluster_replica_utilization` and `mz_cluster_replica_utilization_history` expose `swap_percent` as a share of the replica's heap allocation, so you can see how much of a replica's memory has spilled to swap.
- **Per-process peaks in replica hydration history**: `mz_internal.mz_replica_hydration_history` now records one row per replica process, carrying that process's own memory and disk peaks, so resource skew across the processes of a multi-process replica is visible.

### Guides {#v26.43-guides}
- [Understand the lifecycle of a sink](/export-data/lifecycle-of-a-sink/)
- [PostgreSQL: Supported database operations](/ingest-data/postgres/#supported-database-operations)
- [SQL Server: Supported database operations](/ingest-data/sql-server/#supported-database-operations)

### Bug Fixes {#v26.43-bug-fixes}
- Fixed `DEALLOCATE`, `CLOSE`, `EXECUTE`, and `FETCH` failing with a "does not exist" error and aborting the surrounding transaction when the prepared statement or cursor name was given in double quotes; a name created over the extended wire protocol is stored exactly as it arrives, but these statements re-quoted it before looking it up, so drivers such as psqlODBC that prepare statements over the protocol and later deallocate them by quoted name could not release them.
- Fixed an abort that dropped every session in the environment when a cursor declared over a `CLOSE` statement naming that same cursor was fetched from.
- Fixed Iceberg sinks applying a commit's changes on top of newer table state when retrying, which could duplicate written data if an earlier attempt had in fact succeeded or another writer had taken over; the sink now inspects the catalog's table state before applying the commit.
- Fixed `object_count` in `mz_internal.mz_replica_hydration_history` counting a replica's built-in introspection dataflows, which made it disagree with the rows recorded in `mz_internal.mz_object_hydration_history` for the same episode; introspection-only episodes are still recorded, with `object_count = 0`.

## v26.42.0
*Released to Materialize Self-Managed: 2026-09-18* <br>

### Safely drop upstream constraints in your Postgres sources {#v26.42-constraint-exclusion-for-postgres-sources}
Materialize now allows you to `EXCLUDE CONSTRAINTS` when creating a table from a Postgres source. You can use this workflow to safely drop an upstream constraint, without causing your source to stall. Today, the Postgres source incorporates `PRIMARY KEY`, `UNIQUE` and `NOT NULL` constraints.

```mzsql
CREATE TABLE orders
  FROM SOURCE pg_source (REFERENCE public.orders)
  WITH (EXCLUDE CONSTRAINTS ('orders_customer_email_key'));
```

If you want to exclude all constraints, you can do that too:

```mzsql
CREATE TABLE orders
  FROM SOURCE pg_source (REFERENCE public.orders)
  WITH (EXCLUDE ALL CONSTRAINTS);
```

For more details, see [`CREATE TABLE ... FROM SOURCE`](/sql/create-table/postgres/) for PostgreSQL and the guide on [handling upstream schema changes](/ingest-data/postgres/source-versioning/).

### Size clusters using hydration history {#v26.42-hydration-history}
You can now track how long a cluster took to hydrate, and what resources it needed. Every completed hydration is now recorded in two new introspection tables:
- [`mz_internal.mz_replica_hydration_history`](/sql/system-catalog/mz_internal/#mz_replica_hydration_history) to track hydration metrics per replica
- [`mz_internal.mz_object_hydration_history`](/sql/system-catalog/mz_internal/#mz_object_hydration_history) to track hydration metrics per object

Use these tables to determine your hydration requirements, and right-size your clusters accordingly.

```mzsql
SELECT
    rh.replica_name AS replica,
    rh.size,
    h.started_at,
    h.finished_at - h.started_at AS hydration_time,
    h.object_count,
    pg_size_pretty(h.peak_memory_bytes + coalesce(h.peak_disk_bytes, 0)) AS peak_heap,
    pg_size_pretty(s.memory_bytes + coalesce(s.disk_bytes, 0)) AS heap_limit
FROM mz_internal.mz_replica_hydration_history AS h
JOIN mz_internal.mz_cluster_replica_history AS rh ON rh.replica_id = h.replica_id
JOIN mz_catalog.mz_clusters AS c ON c.id = rh.cluster_id
JOIN mz_catalog.mz_cluster_replica_sizes AS s ON s.size = rh.size
WHERE c.name = 'analytics'
ORDER BY h.started_at DESC;
```

```none
 replica | size  |          started_at           | hydration_time | object_count | peak_heap | heap_limit
---------+-------+-------------------------------+----------------+--------------+-----------+------------
 r1      | 400cc | 2026-09-08 09:12:04.117841+00 | 00:04:11.83    |           41 | 13 GB     | 152 GB
(1 row)
```

Compare `peak_heap` (the memory plus disk a replica process used) with `heap_limit` (the memory plus disk its size provides) to find the size that fits your workload. This lets you create a cluster at a generous size, hydrate once, and then size down with confidence. The new [cluster sizing guide](/clusters/sizing/) walks through that workflow, and [Optimize hydration requirements](/clusters/optimize-hydration-requirements/) covers what to do when a single object accounts for most of the peak.

### Improvements {#v26.42-improvements}
- **Vended credentials for Iceberg sink to GCP BigLake**: `CREATE CONNECTION ... TO ICEBERG CATALOG` now accepts a storage provider option, and `ACCESS DELEGATION` is allowed on GCP BigLake catalog connections, so an Iceberg catalog backed by Google Cloud Storage can authenticate with credentials the catalog vends. For more information, see [GCP BigLake](/export-data/iceberg-gcp/).
- **IANA time zone data updated to 2026c**: Time zone rules now follow IANA tzdata 2026c, covering Morocco's move to permanent +00 on 2026-09-20, Alberta's permanent -06, British Columbia's permanent -07, and Moldova's EU transition instants since 2022.
- **Pod priority classes in Self-Managed deployments**: Operators can set `environmentd.priorityClassName` and `clusterd.priorityClassName` in the Helm chart, so a higher-priority pod scheduled onto a full node no longer evicts Materialize ahead of other workloads.
- **Composite types in `mz-deploy` projects**: `mz-deploy` records the full catalog type for composite types such as records in `types.lock`, so views that read a dependency's record-typed column type check offline instead of resolving to a pseudo type.

### Guides {#v26.42-guides}
- [Size clusters for hydration](/clusters/sizing/)
- [Optimize hydration requirements](/clusters/optimize-hydration-requirements/)
- [Autoscaling for hydration](/clusters/autoscaling/)
- [Troubleshoot anomalies in memory usage](/clusters/troubleshoot-clusters/memory-spike/)
- [Troubleshoot anomalies in CPU usage](/clusters/troubleshoot-clusters/cpu-troubleshooting/)

### Bug Fixes {#v26.42-bug-fixes}
- Fixed `CREATE TABLE ... FROM SOURCE` and `ALTER SOURCE` connecting to a source's upstream system before checking the caller's privileges on that source, which let a role holding no privilege on the source read upstream schema, table, and column names out of the resulting purification errors; `CREATE TABLE ... FROM SOURCE` now requires `SELECT` on the source plus schema `USAGE`, and `ALTER SOURCE` requires ownership.
- Fixed `ALTER CLUSTER` resource-limit enforcement during graceful reconfiguration, which predicted a reshape's peak replica overlap instead of checking the replica set actually being created; a target that does not fit now leaves the existing replicas serving and reports `INSUFFICIENT_RESOURCES` with a hint.
- Fixed `ALTER CLUSTER ... WITH (WAIT UNTIL READY (..., ON TIMEOUT = 'COMMIT'))` needing room for the old and new replica sets at once when its deadline passed; the cut-over is now a single transaction that creates the target and retires the previous replicas together, so only the net change has to fit.
- Fixed cluster- and replica-scoped configuration not reaching the replacement replicas the cluster controller creates during a reconfiguration, so those replicas now apply the overrides before their first render.
- Fixed `mz_object_dependencies` omitting a sink's dependency on a user-defined type that the sink references through a `DOC ON TYPE` or `DOC ON COLUMN` option.
- Fixed `mz-deploy compile` rejecting valid SQL with `precision for type numeric must be between 1 and 39` when a view aggregated a `bigint` or `uint8` column with `sum()` and another view in the project read it, and fixed declared `numeric(p, s)` columns being stubbed with the scale in the precision position.

## v26.41.0
*Released to Materialize Cloud: 2026-09-10* <br>
*Released to Materialize Self-Managed: 2026-09-11* <br>

### Improvements {#v26.41-improvements}
- **Improved Clusters Page on console**: The Clusters Page now shows you per-replica usage, including CPU, memory, disk, and heap usage. Use the filters on the page to quickly identify unhealthy clusters. We've also sped up the page; page-loads which previously took ~600ms now take 25-50ms on environments with 2,000 objects.
- **MySQL snapshot parallelism enabled by default**: In v26.39, we launched [parallelized snapshots](/ingest-data/mysql/snapshot-parallelism/) for [MySQL sources](/ingest-data/mysql/) on tables which have a `CHAR` or `VARCHAR` primary key using the `utf8mb4` character set with the `utf8mb4_bin` collation. In our tests, we saw snapshot speedups of up to 80%. This behavior is now enabled by default.
- **Pre-flight reference checks in `mz-deploy`**: `mz-deploy apply`, `apply tables`, and their `--dry-run` forms now check every `CREATE TABLE ... FROM SOURCE` reference against what the source can actually expose before creating anything, and report the mismatches grouped by source with close-name suggestions instead of failing partway through the batch with a raw server error.

### Guides {#v26.41-guides}
- **Reorganized documentation**: The docs are now grouped by what you are trying to do, with [Fundamentals](/fundamentals/), [Clusters](/clusters/), [Developer tools](/developer-tools/), and [Export data](/export-data/). Every moved page redirects from its previous URL.
- [Export data to Snowflake on AWS, using the Iceberg Sink to AWS S3 Tables](/export-data/iceberg-aws-snowflake/)
- [Query History for Self-Managed](/self-managed-deployments/query-history/)
- [ADBC (Arrow Database Connectivity)](/serve-results/adbc/)
- [Understand the lifecycle of a source](/ingest-data/lifecycle-of-a-source/)
- [Upgrade the major version of your PostgreSQL source](/ingest-data/postgres/major-version-upgrade/)

### Bug Fixes {#v26.41-bug-fixes}
- Fixed `ALTER MATERIALIZED VIEW ... APPLY REPLACEMENT` run while a zero-downtime upgrade was in progress leaving the upgraded environment on the view's previous definition, which either put `environmentd` into a crash loop that restarting could not clear or left the view silently computing and serving the replaced definition.
- Fixed `EXPLAIN TIMESTAMP AS DOT` aborting `environmentd`, which let any role that can run SQL take an environment down with a single statement; the statement now returns an unsupported-format error.
- Fixed `environmentd` entering a crash loop that restarting could not clear, after an `ALTER MATERIALIZED VIEW ... APPLY REPLACEMENT` was followed by dropping the old definition's dependencies.
- Fixed a coordinator panic during `ALTER TABLE ... ADD COLUMN` when the schema change committed but its response was lost, so the retry now recognizes the evolution as already applied instead of reporting a mismatch.
- Fixed Iceberg sinks panicking during Parquet writes when the sink's schema no longer matched that of an existing table, which could recur on every sink restart or zero-downtime upgrade; the sink now reports the mismatch instead.
- Fixed MCP clients built on the official SDK failing the handshake, because Materialize answered `notifications/initialized` with `200` rather than the `202` the Streamable HTTP transport requires for a message that carries no reply.
- `ALTER CLUSTER ... WITH (WAIT FOR ...)` now rolls back when its timeout is processed while the target replicas are still unhydrated, matching `WAIT UNTIL READY`'s safe default instead of forcing a cut-over that can cause downtime; request the previous behavior explicitly with `WAIT UNTIL READY (..., ON TIMEOUT = 'COMMIT')`.
- Fixed the Console showing the previous region's clusters and Object Explorer contents after a region switch, until a full page refresh.

## v26.40.2
*Released to Materialize Cloud: 2026-09-07* <br>
*Released to Materialize Self-Managed: 2026-09-08* <br>

### Bug Fixes {#v26.40.2-bug-fixes}
- Fixed `ALTER MATERIALIZED VIEW ... APPLY REPLACEMENT` run while a zero-downtime upgrade was in progress leaving the upgraded environment on the view's previous definition, which either put `environmentd` into a crash loop that restarting could not clear or left the view silently computing and serving the replaced definition.

## v26.40.0
*Released to Materialize Cloud: 2026-09-03* <br>
*Released to Materialize Self-Managed: 2026-09-04* <br>

### Iceberg support for Databricks on AWS {#v26.40-iceberg-support-for-databricks-on-aws}

{{< public-preview />}}

Iceberg sinks can now write to Apache Iceberg tables registered in [Databricks
Unity Catalog](/export-data/iceberg-databricks/) on AWS, reached through
Unity Catalog's Iceberg REST catalog endpoint. Two new Iceberg catalog
connection options make this work: `OAUTH2 SERVER URL`, which names a token
endpoint that does not sit under the catalog URI, and `ACCESS DELEGATION =
'vended-credentials'`, which asks the catalog for temporary, table-scoped
storage credentials instead of static keys. Materialize refreshes both the
OAuth2 token and the vended credentials while the sink runs, so a sink that
outlives one credential lifetime keeps writing.

```mzsql
CREATE SECRET databricks_oauth
  AS '<client_id>:<client_secret>';

CREATE CONNECTION iceberg_catalog_connection TO ICEBERG CATALOG (
    CATALOG TYPE = 'rest',
    URL = 'https://<workspace>.cloud.databricks.com/api/2.1/unity-catalog/iceberg-rest',
    WAREHOUSE = '<catalog_name>',
    CREDENTIAL = SECRET databricks_oauth,
    OAUTH2 SERVER URL = 'https://<workspace>.cloud.databricks.com/oidc/v1/token',
    SCOPE = 'all-apis',
    ACCESS DELEGATION = 'vended-credentials'
);

CREATE SINK <sink_name>
  IN CLUSTER <sink_cluster>
  FROM <my_materialize_object>
  INTO ICEBERG CATALOG CONNECTION iceberg_catalog_connection (
    NAMESPACE = '<unity_catalog_schema>',
    TABLE = '<my_iceberg_table>'
  )
  MODE APPEND
  WITH (COMMIT INTERVAL = '<commit_interval>');
```

For more information, see:
- [Guide: Databricks on AWS](/export-data/iceberg-databricks/)
- [`CREATE CONNECTION`: Iceberg catalog](/sql/create-connection/#iceberg-catalog), including [storage access delegation](/sql/create-connection/#iceberg-catalog-access-delegation)
- [`CREATE SINK`: Iceberg](/sql/create-sink/iceberg/), including [append mode](/sql/create-sink/iceberg/#append-mode)

### Improvements {#v26.40-improvements}
- **Query History for Self-Managed**: Self-Managed deployments can now use the Console's Query History view to debug latency and performance.
- **Bounded staleness isolation is generally available**: The [`bounded staleness <duration>`](/serve-results/isolation-level/#bounded-staleness) transaction [isolation level](/serve-results/isolation-level/) is out of public preview and is now a supported part of the [`transaction_isolation`](/serve-results/isolation-level/#setting-isolation-level) surface. See [when to use bounded staleness](/serve-results/isolation-level/#when-to-use-bounded-staleness) and its [restrictions](/serve-results/isolation-level/#restrictions).
- **Replica resource usage introspection**: A new `mz_introspection.mz_cluster_replica_resource_usage` relation reports each replica process's own memory, swap, and disk observations at a higher cadence than the roughly once-a-minute orchestrator samples, so a spike between two samples is no longer invisible.
- **Self-Managed: Automatic rollouts on GKE node pool upgrades**: The Materialize operator can now detect GKE node pool upgrades and automatically trigger rollouts to move workloads onto the new nodes, preventing outages from automatic node evictions. Deployments that use the [Materialize Terraform modules](/self-managed-deployments/installation/#install-using-terraform-modules) (v9.0.0 and later) get this configured for them, with no action needed; for all other deployments, see [GKE node pool upgrades](/self-managed-deployments/deployment-guidelines/gke-node-pool-upgrades/) for the setup steps.

### Agent Skills {#v26.40-agent-skills}
- **mz-optimize-memory**: A new skill that works top-down from a cluster's largest arrangements to a table of memory-reducing fixes — index changes, outer-join and subquery rewrites, window-function patterns, and arrangement size hints — with rules for estimating each saving before making the change and verifying it afterwards.

### Bug Fixes {#v26.40-bug-fixes}
- Fixed the MCP servers rejecting `tools/list`, `ping`, and `notifications/initialized` requests that carry any `params` — including the `_meta` field MCP clients are allowed to attach — with a non-JSON-RPC HTTP 422 that clients read as the server being unavailable.
- Fixed `ALTER MATERIALIZED VIEW ... APPLY REPLACEMENT` leaving a stale cached query plan behind, which put `environmentd` into a crash loop on every subsequent restart once a dependency of the replaced definition was dropped, and could otherwise leave the view computing its old definition.
- `CREATE TABLE ... FROM SOURCE` now requires `SELECT` on the source and `USAGE` on its schema, closing a case where `CREATE` on any schema a role controlled was enough to read a source that role had been denied; deployments where a platform team owns sources and application teams attach tables into their own schemas will need those `SELECT` grants added.
- Fixed `ALTER CONNECTION` letting a connection owner keep secrets and connections they lack `USAGE` privileges on, and read those secrets during content checks or connection validation.
- Fixed `ANY`/`ALL` over a `NULL` array or list returning the empty-set answer instead of `NULL`, and `array_position` failing to find `NULL` elements, both now matching PostgreSQL.
- Fixed `round(numeric, scale)` erroring on a scale that reaches past the value's fractional digits, such as `round(123::numeric, 38)`, which could also let filter pushdown discard data a query matched.
- Fixed identity-provider group sync silently finding nothing when `oidc_group_claim` names a claim the token declares directly, such as `roles`, so group-to-role mapping now works without a custom claim or JWT prehook.
- Fixed Arrow ADBC clients failing to connect by adding the missing `pg_type.typsend` column, and fixed `typreceive` rendering as a numeric OID rather than the function name, so those clients resolve every column to its real type.
- Fixed Iceberg sinks ignoring a table's `write.data.path` property and always writing data files to the default location.
- Fixed sources on the Console's Objects page being described in replica-hydration terms, which could show a healthy source as `Not Hydrated`, leave a webhook source with no status, and hold a completed snapshot at 99%.
- Fixed several `dbt-materialize` error paths reporting confusing failures instead of the intended messages, covering the index config parser, renaming a view, dropping an unsupported relation type, connection option parsing, and the version check against a server that is not Materialize.
- Fixed the `mz` CLI failing on read-only commands such as `mz sql` when `mz.toml` sits on a read-only mount.

## v26.39.0
*Released to Materialize Cloud: 2026-08-27* <br>
*Released to Materialize Self-Managed: 2026-08-28* <br>

### Improvements {#v26.39-improvements}
- **Improved connect modal in the console**: We've updated the UI to make it easier to connect coding agents to our MCP servers, and connect applications to Materialize.
- **Faster MySQL table snapshots** (private preview): Initial snapshots for MySQL tables are now parallelized. We saw speedups of up to 80%. When we tested a snapshot of a 2bn row table (2.45TB), previously the snapshot completed in 220 minutes. With the new parallelization, the snapshot completed in 43 minutes. Tables are eligible for parallel snapshots when they have a single-column `CHAR` or `VARCHAR` primary key using the `utf8mb4` character set with the `utf8mb4_bin` collation. For more information, see [MySQL snapshot parallelism](/ingest-data/mysql/snapshot-parallelism/).
- **App password expiration** (<red>*Materialize Cloud only*</red>): When creating an app password in the [Materialize Console](/developer-tools/console/), you can now set an optional expiration, after which the app password is no longer valid.

### Agent Skills {#v26.39-agent-skills}
- **mz-ontology-design**: A new skill that structures a Materialize SQL code base as a canonical ontology — a shared `raw` database, a shared `core` database, and one database per use case — with rules for semantic object grain and identity, temporal semantics, and a machine-readable relationship registry.
- **materialize-debug-freshness**: A new skill that diagnoses why an object is behind wall-clock time, sweeping source and sink status, attributing lag hop by hop, and ranking the dataflows and operators responsible.

### Bug Fixes {#v26.39-bug-fixes}
- Fixed zero-downtime upgrades cutting over before built-in materialized views rebuilt by the upgrade had hydrated, which made them all hydrate at once at cut-over, spiking `mz_catalog_server` CPU and slowing catalog queries.
- Fixed crashes and coordinator stalls when planning queries with long `JOIN` chains or long chains of CTEs.
- Fixed a `column "table_func_0" does not exist` error when a table function in the `SELECT` list is combined with `GROUP BY`, aggregates, or `HAVING`.
- Fixed out-of-memory crashes caused by large `SELECT` results over the HTTP and WebSocket APIs and by slow-reading `SUBSCRIBE` clients, with results now streaming incrementally over the WebSocket API, the result size limit now enforced on the HTTP API, and an error returned when a `SUBSCRIBE` client falls too far behind.
- Fixed hangs where a `SUBSCRIBE` over a query the optimizer folds to a constant would never end, and stopped dataflows from retaining source collections none of their outputs read.
- Fixed filter pushdown skipping data that matched a query, which could return too few rows, and fixed replica crashes when reading data with legacy or malformed statistics.
- Fixed SQL Server sources reporting inflated ingestion lag during the initial snapshot.
- `CREATE CONNECTION`, `ALTER CONNECTION`, and `VALIDATE CONNECTION` for AWS PrivateLink now reject a `SERVICE NAME` that is not an AWS VPC endpoint service name, such as a DNS hostname, instead of failing later with a misleading missing-availability-zones error.

## v26.38.2
*Released to Materialize Cloud: 2026-08-20* <br>
*Released to Materialize Self-Managed: 2026-08-25* <br>

### Dictionary compression {#v26.38-dictionary-compression}

{{< public-preview />}}

Dictionary compression reduces the memory that
[arrangements](/fundamentals/concepts/arrangements/#arrangements) use when a column holds the same values repeatedly. Instead of storing a repeated column value each time it appears, Materialize stores that value once and has each row reference it. This can reduce steady state memory requirements after [hydration](/fundamentals/concepts/hydration/) has completed.

Dictionary compression is off by default. You opt in per cluster with the
`EXPERIMENTAL ARRANGEMENT COMPRESSION` option:

```mzsql
-- Turn compression on for a new cluster
CREATE CLUSTER my_cluster (
    SIZE = '100cc',
    EXPERIMENTAL ARRANGEMENT COMPRESSION = true
);

-- Or turn it on for an existing cluster
ALTER CLUSTER my_cluster SET (EXPERIMENTAL ARRANGEMENT COMPRESSION = true);
```

For more information, see:
- [Guide: Dictionary compression](/transform-data/dictionary-compression/), including [when it helps and when it does not](/transform-data/dictionary-compression/#the-tradeoff)
- [`CREATE CLUSTER`: Dictionary compression](/sql/create-cluster/#dictionary-compression)
- [`ALTER CLUSTER`: Dictionary compression](/sql/alter-cluster/#dictionary-compression)


### Integrate with your observability stack {#v26.38-self-managed-observability}

<red>*Materialize Self-Managed only*</red>

Materialize Self-Managed now integrates with the observability tools you already
run. You can export metrics, and optionally logs, from Materialize to Datadog,
Honeycomb, Google Cloud Monitoring, Prometheus remote write, or any monitoring
backend with an Open Telemetry (OTLP) endpoint. Template dashboards and alerts are provided to
help you get started.

Follow the instructions for your destination:
- [Datadog](/observability/self-managed/datadog/)
- [Honeycomb](/observability/self-managed/honeycomb/)
- [Google Cloud Monitoring](/observability/self-managed/google-cloud-monitoring/)
- [Prometheus remote write](/observability/self-managed/prometheus-remote-write/), for Mimir, Amazon Managed Prometheus, or Grafana Cloud
- [OpenTelemetry](/observability/self-managed/opentelemetry/), for any other OTLP endpoint, including your own collector

If you don't have an observability stack set up, the [Materialize Terraform
modules](/self-managed-deployments/installation/#install-using-terraform-modules)
can deploy one alongside Materialize. It collects metrics from Materialize and
from your Kubernetes cluster, collects Materialize's container logs and
Kubernetes events, stores both in your own object storage, and ships [Grafana](/observability/self-managed/grafana/)
dashboards and Alertmanager alert rules to query them. The stack is controlled by
the `enable_observability` variable, which defaults to `true` starting with
v11.0.0 of the modules.

For more information, see:
- [Monitoring Self-Managed Materialize](/observability/self-managed/)
- [How logs and metrics are stored and delivered](/observability/self-managed/storage/)
- [Alerting](/observability/self-managed/alerting/)

### Improvements {#v26.38-improvements}
- **Notice for single-replica sources on multi-replica clusters**: Materialize now warns when a command leaves a cluster holding more than one replica alongside PostgreSQL, MySQL, or SQL Server sources, which always run on a single replica, since the extra replicas make those sources neither more fault tolerant nor faster to ingest.
- **Self-Managed: Graceful resizing of system clusters**: `ALTER CLUSTER ... SET (SIZE ...)` on a system cluster such as `mz_catalog_server` or `mz_system` now runs as a background graceful reconfiguration, with a 24-hour default deadline and a rollback on timeout, instead of recreating the whole replica set at once, so `SHOW CLUSTERS` settles on the new configuration rather than flipping to it.

### Agent Skills {#v26.38-agent-skills}
- **materialize-debug-freshness**: New agent skill for diagnosing why an object is behind wall-clock time, whether that surfaces as a stale materialized view, index, or sink, or as a freshness alert. Running on the read-only tools of the Materialize developer MCP server, it ranks what is lagging, attributes the lag to a single hop, then rules out in-progress hydration, a replica dominated by one dataflow, and per-worker skew before naming the culprit operator and the SQL responsible for the expensive work.
- **mz-deploy**: New agent skill covering the `mz-deploy` CLI — project layout, the compile/test/apply/stage/promote workflow, deploy IDs and staging suffixes, schema-granularity conflict detection, stable API schemas, profile resolution, and the `EXECUTE UNIT TEST` grammar.
- **mz-sql-lsp**: New Claude Code plugin, installable from the `agent-skills` repository's new `materialize` plugin marketplace, that registers the `mz-deploy` language server for `.sql` files so agents can use go-to-definition, hover, and workspace symbols in an mz-deploy project instead of text search.

### Bug Fixes {#v26.38-bug-fixes}
- Fixed an `INSERT` that ran concurrently with an `ALTER TABLE ... ADD COLUMN` crashing the server; the insert now fails with a retryable serialization error instead.
- Fixed an environment restarting every few seconds and never becoming reachable when it held a sealed collection whose dependency had no readable history left; such a collection no longer blocks startup, so an operator can drop and recreate the affected object.
- Fixed filter pushdown discarding data that matched the query when a float column contained negative `NaN` values, so the query returned too few rows.
- Fixed a `TIMESTAMPTZ` literal near the end of the representable range, and rounding such a value to a lower precision, aborting the server.
- Fixed several date/time and range text-format bugs: a sub-second value that rounded up to a full second rendered about a second early, a `TIME` string naming no time field was accepted instead of erroring, a quoted range bound kept its quotes so a `tsrange` could not survive a `::text::tsrange` round trip, and a BC date was not quoted inside a composite value.
- Fixed a regular expression exhausting server memory before erroring — a pattern under the documented 1 MiB limit could allocate several gigabytes while being translated — by also rejecting patterns with more than 2000 character classes, counting each Unicode, Perl, or POSIX class such as `\p{L}`, `\d`, or `[[:alpha:]]`, and each range such as `a-z`.
- Fixed a webhook source's `CHECK` expression having no bound on the memory it may allocate, which let concurrent requests to a source with an amplifying check exhaust server memory; a check that exceeds the budget, 20 MiB per request by default, is now refused with a `400` response.
- Fixed the enforced connection limit picking up an `ALTER SYSTEM SET max_connections` from a transaction that was then rolled back, so the limit clients were held to could differ from the committed value.
- Fixed `dbt-materialize`'s `deploy_init` failing when `CI_TAG` is set, the setup the blue/green deployment documentation prescribes, and made it quote the deployment schema consistently so a schema name that is not a bare lowercase identifier is handled correctly throughout the operation.
- Fixed the comment `dbt-materialize`'s `deploy_promote` puts on each promoted schema ending without a timestamp.

## v26.37.0
*Released to Materialize Cloud: 2026-08-13* <br>
*Released to Materialize Self-Managed: 2026-08-14* <br>

### Improvements {#v26.37-improvements}
- **Self-Managed: Highly available operator**: The Materialize operator now runs two replicas by default, so rolling out an operator update no longer interrupts the CRD conversion webhook. Installations that manage their own RBAC must grant the operator `get`, `create`, and `update` on `leases` in `coordination.k8s.io`, because the two replicas coordinate through lease-based leader election.
- **`IF NOT EXISTS` for clusters and replicas**: `CREATE CLUSTER` and `CREATE CLUSTER REPLICA` now accept an `IF NOT EXISTS` clause, so an existing cluster returns an `already exists, skipping` notice instead of an error. Provisioning scripts can now run idempotently, without a pre-flight existence check.

### Bug Fixes {#v26.37-bug-fixes}
- Fixed a prepared statement with a parameterized `LIMIT` failing with `Top-level LIMIT must be a constant expression` whenever the bound parameter's type was not `bigint`.
- Fixed `ALTER CLUSTER ... SET (REPLICATION FACTOR ...)` on a built-in cluster such as `mz_system` or `mz_support` being undone on the next restart, which could also wedge later replication-factor changes.
- Fixed session parameter changes that an implicit transaction reverts not being announced to the client, so drivers that cache `ParameterStatus` such as pgjdbc and psycopg kept reporting a value the server had already discarded.
- Fixed extended-protocol `Parse` and `Bind` messages carrying more than 32767 parameters, parameter types, or format codes being misdecoded, which left the rest of the message misaligned.
- Fixed Avro object container file decoding reading a previous block's bytes into values, and bounded a block's declared object count so that a malformed file of a few dozen bytes can no longer cost minutes of decoding work.
- Fixed a bare `map` in an option value failing to parse, which broke statements such as a Kafka sink with `TOPIC = "map"` and a materialized view's `PARTITION BY`.
- Fixed the binary wire format accepting `Infinity` and `-Infinity` as a `numeric` parameter, a value no SQL literal can name.
- Fixed a stalled catalog snapshot in the MCP server hanging a request indefinitely instead of failing it at the configured request timeout.
- Fixed `balancerd` panicking at startup when the target `environmentd` service's DNS name was not yet resolvable, which could happen during an upgrade; startup now retries with backoff for a configurable 30 seconds.
- Fixed Iceberg sinks counting every row twice in `messages_staged`, which drew the Console's Staged line at double the committed rate, and fixed the Console's sink statistics charts rendering a failed subscribe as an empty chart pinned at 0.
- Fixed `ALTER NETWORK POLICY`, `GRANT`/`REVOKE USAGE ON NETWORK POLICY`, and `ALTER NETWORK POLICY ... OWNER TO` failing to resolve a quoted identifier such as `"hyphenated-name"`.
- Fixed a query with a very large `LIMIT` crashing a cluster replica in a loop, which any user able to query an indexed relation could trigger with a single statement.
- Fixed a persist command that retried for minutes committing a stale lease heartbeat, which could cost a read handle its lease.
- Fixed Self-Managed deployments defaulting to an alternative materialized view sink implementation that could block cluster worker threads and cost readers their leases; it is now off by default, matching Materialize Cloud.
## v26.36.0
*Released to Materialize Cloud: 2026-08-07 on as-needs basis* <br>
*Released to Materialize Self-Managed: 2026-08-07* <br>

### Improvements {#v26.36-improvements}
- **`dbt-materialize`: `AUTO SCALING STRATEGY` support**: The dbt adapter now supports the `AUTO SCALING STRATEGY` cluster option, so you can speed up cluster hydration from your dbt workflows. You can set, reset, and disable it on a cluster, and `deploy_init` will automatically copy strategy configuration during blue/green deploys.
- **Updated timezone data**: The IANA timezone database has been updated from 2022g to 2025b, correcting timezone rules for Egypt, Kazakhstan, Paraguay, and Greenland that changed since 2023. Numeric timezone abbreviations (e.g., `+05`) now render correctly in `pg_timezone_names`.

### Bug Fixes {#v26.36-bug-fixes}
- Fixed a coordinator panic when a client abandoned a connection attempt that had already failed, such as an HTTP request that disconnects or times out.
- Fixed `EXTRACT(YEAR ...)` and `make_timestamp` returning incorrect results for BC dates, where year numbering was off by one.
- Fixed interval range qualifiers incorrectly dropping fields above the range's high end, causing expressions like `INTERVAL '1 2:03' HOUR TO MINUTE` to lose the day component.
- Fixed date parsing to honor the `DateStyle` MDY convention, so `date '01/02/03'` now correctly parses as `2003-01-02` instead of `0001-02-03`.
- Fixed array and list text output not quoting elements matching `NULL` case-insensitively, causing values like `'null'` to round-trip incorrectly as `NULL`.
- Fixed interval text output spelling the months field as `month(s)` instead of `mon(s)`, which caused psycopg to silently drop all components after the months field.
- Fixed `CREATE VIEW` and `CREATE MATERIALIZED VIEW` silently accepting a column name list shorter than the number of output columns.
- Fixed binary-protocol time parameters outside the valid range being accepted instead of rejected with an error.
- Fixed `INTERSECT` queries with many branches exhausting environmentd memory during query planning.
- Fixed `DISCARD ALL` not resetting session variables to their defaults when using the extended query protocol.
- Fixed `SET extra_float_digits` being accepted but having no effect on query output. Zero and negative values now limit float precision as in PostgreSQL.
- Fixed out-of-range `REFRESH AT` or `ALIGNED TO` times causing a coordinator panic that dropped all client connections.
- Fixed queries larger than 2 MiB terminating the client's connection instead of returning a recoverable error.
- Fixed `SHOW CLUSTER REPLICAS` and `SHOW OBJECTS` returning incorrect results or missing rows when a cluster replica and a catalog item shared the same internal ID.
- Fixed `UNION ALL` of record types failing with an internal error when fields differed only in nullability.
- Fixed SQL Server sources with `CHAR(N)` columns using multi-byte character encodings failing to replicate correctly.
- Fixed MySQL sources where dropping a table during snapshotting could jam the entire source instead of erroring only the affected table.
- Fixed an `ALTER CLUSTER` without a `WITH (WAIT ...)` clause resetting the deadline of an in-flight graceful cluster reconfiguration.
- Fixed `mz-deploy apply-all` failing when a cluster file references a project-defined role, because the roles phase ran after the clusters phase.
- Fixed `mz-deploy compile` and `mz-deploy stage` failing with `type "text[]" does not exist` for projects whose dependencies have array-typed columns.

## v26.35.0
*Released to Materialize Cloud: 2026-07-30* <br>
*Released to Materialize Self-Managed: 2026-07-31* <br>

### Asynchronous Cluster Reconfiguration {#v26.35-background-cluster-reconfiguration}
`ALTER CLUSTER` now runs configuration changes (such as resizing) in the background, rather than blocking until the new replica set is ready. This means you can start a reconfiguration and move on to other tasks while the process completes.

Because the command is now asynchronous, you can monitor the
progress of an in-flight reconfiguration using `SHOW CLUSTERS`.

```mzsql
SHOW CLUSTERS;
```
```nofmt
    name    | replicas   |           activity           | comment
------------+------------+------------------------------+---------
 my_cluster | r1 (400cc) | reconfiguring size to 1600cc |
```

For detailed status, query
[`mz_internal.mz_cluster_reconfigurations`](/sql/system-catalog/mz_internal/#mz_cluster_reconfigurations),
which reports the target shape, the deadline, and the reconfiguration's
lifecycle `status` (`in-progress`, then a terminal `finalized`, `timed-out`,
`cancelled`, or `resource-exhausted`):

```mzsql
SELECT cluster_id, status, deadline, on_timeout, target, changes
FROM mz_internal.mz_cluster_reconfigurations;
```

For more information, see [`ALTER CLUSTER`: Resizing process](/sql/alter-cluster/#resizing-process).

### AWS Glue Schema Registry Support for Sinks {#v26.35-aws-glue-schema-registry-support-sinks}

{{< public-preview />}}

Kafka sinks can now use [AWS Glue Schema
Registry](/sql/create-connection/#aws-glue-schema-registry) for Avro schema
management, via the new `FORMAT AVRO USING AWS GLUE SCHEMA REGISTRY` syntax on
[`CREATE SINK`](/sql/create-sink/kafka/). With Glue now supported on both sources and sinks, you can manage your Kafka schemas end to end on AWS.

```mzsql
-- Authenticate to AWS Glue through an AWS connection.
CREATE CONNECTION aws_connection TO AWS (
    ASSUME ROLE ARN = 'arn:aws:iam::123456789000:role/MaterializeGlue'
);

CREATE CONNECTION glue_connection TO AWS GLUE SCHEMA REGISTRY (
    AWS CONNECTION = aws_connection,
    REGISTRY = 'default-registry'
);

-- Write Avro-encoded output, registering schemas with AWS Glue.
CREATE SINK avro_sink
  IN CLUSTER my_io_cluster
  FROM my_materialized_view
  INTO KAFKA CONNECTION kafka_connection (TOPIC 'test_topic')
  KEY (key)
  FORMAT AVRO USING AWS GLUE SCHEMA REGISTRY CONNECTION glue_connection (
    KEY SCHEMA NAME = 'test_topic-key',
    VALUE SCHEMA NAME = 'test_topic-value'
  )
  ENVELOPE UPSERT;
```

For more information, see [`CREATE SINK`: Using AWS Glue Schema Registry](/sql/create-sink/kafka/#using-aws-glue-schema-registry).

### Kafka: Source versioning {#v26.35-kafka-source-versioning}

Kafka sources now support source versioning, so you can adopt upstream Avro schema changes without downtime. This uses the same mechanism already available for PostgreSQL, MySQL, and SQL Server sources, by creating a new table with the evolved schema and swapping it into place with a blue/green cutover.

There is new syntax for [`CREATE SOURCE`](/sql/create-source/kafka-v2/) and [`CREATE TABLE ... FROM SOURCE`](/sql/create-table/kafka/) for creating and versioning tables independently. Materialize resolves the latest registered Avro schema when the `CREATE TABLE` statement runs, and pins it as the table's reader schema.

For more information, refer to:
- [Guide: Handling upstream schema changes with zero
  downtime](/ingest-data/kafka/source-versioning/)
- [Syntax: `CREATE SOURCE`](/sql/create-source/kafka-v2/)
- [Syntax: `CREATE TABLE`](/sql/create-table/kafka/)

### Improvements {#v26.35-improvements}
- **Faster read queries under write load**: Read-only queries (e.g., `SELECT 1`) are no longer blocked by concurrent write transactions; under high write load, victim query latency drops from multiple seconds to single-digit milliseconds.
- **Better query plans for correlated subqueries**: Queries using patterns like `1 IN (SELECT 1 WHERE p)` and `NOT EXISTS (SELECT 1 WHERE p)` are now optimized to a simple filter, eliminating unnecessary semi/anti-joins for faster queries.
- **Account hierarchy billing**: Organizations running multiple Materialize accounts under one parent (e.g., separate production and staging accounts) can now see consolidated billing and usage at the parent level, broken out per child account; each child account sees only its own usage. Available on request — talk to your account executive to see if you qualify.
- **`mz-debug` CPU profiling**: The `mz-debug` diagnostic tool now automatically collects CPU profiles alongside memory profiles for Self-Managed deployments.

### Bug Fixes {#v26.35-bug-fixes}
- Fixed queries with many chained `INTERSECT` operations (e.g., 35+ inputs) exhausting environmentd memory during planning, causing the environment to become unresponsive.
- Fixed a MySQL source stalling entirely when one of its tables was dropped while the initial snapshot was running; the dropped table now reports an error on its own and the rest of the snapshot proceeds.
- Fixed a critical bug where a pending replacement materialized view could destroy the data of its live target materialized view after an environmentd restart.
- Fixed `COPY FROM PARQUET` failing for columns of types `oid`, `time`, `timestamptz`, `char`, `varchar`, and `mz_timestamp`.
- Fixed incorrect results for `variance`, `stddev`, and related aggregate functions when used with `DISTINCT` on inputs containing values that differ only in sign (e.g., `-2` and `2`).
- Fixed `ALTER CLUSTER ... WITH (WAIT UNTIL READY ...)` hanging indefinitely and rolling back when the cluster hosts a single-replica source (PostgreSQL, MySQL, or SQL Server).
- Fixed `mz_object_arrangement_sizes` silently omitting arrangements smaller than 10 MiB and showing stale sizes after an environmentd restart.
- Fixed `EXPLAIN FILTER PUSHDOWN FOR MATERIALIZED VIEW` crashing environmentd when the materialized view's cached plan referenced a since-dropped index.
- Fixed array literals with empty dimensions (e.g., `'{{},{}}'::text[]`) and multi-dimensional `array_fill` calls silently producing incorrect results instead of returning errors matching PostgreSQL behavior.
- Fixed replica utilization charts in the Console failing to load on initial page render and flashing a loading spinner when switching time filters.
- Fixed replica crash and OOM markers not appearing in the "Last hour" and "Last 3 hours" Console utilization chart windows.

## v26.34.1
*Released to Materialize Self-Managed: 2026-07-24* <br>

### Asynchronous Cluster Reconfiguration {#v26.34.1-graceful-cluster-reconfiguration}

<red>*Materialize Self-Managed only*</red>

`ALTER CLUSTER` now runs configuration changes (such as resizing) in the background, rather than blocking until the new replica set is ready. This means you can start a reconfiguration and move on to other tasks while the process completes.

Because the command is now asynchronous, you can monitor the
progress of an in-flight reconfiguration using `SHOW CLUSTERS`.

```mzsql
SHOW CLUSTERS;
```
```nofmt
    name    | replicas   |           activity           | comment
------------+------------+------------------------------+---------
 my_cluster | r1 (400cc) | reconfiguring size to 1600cc |
```

For detailed status, query
[`mz_internal.mz_cluster_reconfigurations`](/sql/system-catalog/mz_internal/#mz_cluster_reconfigurations),
which reports the target shape, the deadline, and the reconfiguration's
lifecycle `status` (`in-progress`, then a terminal `finalized`, `timed-out`,
`cancelled`, or `resource-exhausted`):

```mzsql
SELECT cluster_id, status, deadline, on_timeout, target, changes
FROM mz_internal.mz_cluster_reconfigurations;
```

For more information, see [`ALTER CLUSTER`: Resizing process](/sql/alter-cluster/#resizing-process).

### Bug Fixes {#v26.34.1-bug-fixes}
- Fixed an issue where `ALTER CLUSTER ... WITH (WAIT UNTIL READY ...)` would deadlock on clusters hosting single-replica sources (Postgres, MySQL, SQL Server), causing graceful reconfiguration to time out and roll back without resizing.

## v26.34.0
*Released to Materialize Cloud: 2026-07-21* <br>
*Released to Materialize Self-Managed: 2026-07-21* <br>

### Autoscaling to speed up hydration {#v26.34-autoscaling-hydration}

{{< public-preview />}}

Managed clusters can now temporarily scale up to accelerate hydration.

Using the `AUTO SCALING STRATEGY (ON HYDRATION)` strategy, Materialize runs an extra burst replica at the
larger `HYDRATION SIZE` while the cluster's objects are un-hydrated. Once a steady-size replica hydrates, the burst replica is retired. An optional `LINGER DURATION` keeps the burst replica running for a grace period after the steady-size replicas hydrate.

```mzsql
-- Create a cluster that spins up a 1600cc burst replica while hydrating
CREATE CLUSTER my_cluster (
    SIZE = '400cc',
    AUTO SCALING STRATEGY = (
        ON HYDRATION (HYDRATION SIZE = '1600cc', LINGER DURATION = '600s')
    )
);
```

You can add, change, or remove the strategy on an existing cluster with
`ALTER CLUSTER`:

```mzsql
ALTER CLUSTER my_cluster SET (
    AUTO SCALING STRATEGY = (ON HYDRATION (HYDRATION SIZE = '1600cc'))
);
```

For more information, see the `AUTO SCALING STRATEGY` option on
[`CREATE CLUSTER`](/sql/create-cluster/#autoscaling) and
[`ALTER CLUSTER`](/sql/alter-cluster/#speed-up-hydration-by-autoscaling-to-a-larger-size).

### Role Mapping via SCIM {#v26.34-role-mapping-scim}

{{< private-preview />}}

<red>*Materialize Cloud only*</red>

You can provision identity provider groups via SCIM and map their members to Materialize database roles. The revised setup described in the guide uses an explicit intermediate mapping: assign each synced group a custom organization role, then create a database role matching that organization role’s JWT key. IdP group names can differ from database role names. For setup and migration steps, see [Sync IdP groups](/security/cloud/users-service-accounts/sync-idp-groups/).

### Improvements {#v26.34-improvements}
- **Azure SQL source support**: Materialize can now ingest data from Azure SQL databases using the [SQL Server source connector](/ingest-data/sql-server/).
- **Configurable Iceberg sink commit interval**: The [commit interval](/sql/create-sink/iceberg/#commit-interval-tradeoffs) of an existing Iceberg sink can now be altered using `ALTER ... SET COMMIT INTERVAL`, with a minimum of 1 second.
- **MCP query tool replica routing**: The MCP developer query tool now accepts a `cluster_replica` parameter, enabling `EXPLAIN ANALYZE` on clusters with more than one replica.
- **Smaller container images**: The `environmentd` and `clusterd` container images now use a distroless base, reducing image size and attack surface for Self-Managed deployments.

### Agent Skills {#v26.34-agent-skills}
To start using our skills, install them with `npx skills add MaterializeInc/agent-skills`. To update your installed skills, run `npx skills update`. For more information, see [Coding agent skills](/developer-tools/mcp-server/coding-agent-skills/).

- **Materialize Terraform Provider**: New agent skill covering Terraform provider configuration for Cloud and self-managed deployments, resource conventions, cross-resource patterns, import workflows, and known gotchas.
- **Materialize Terraform Self-Managed**: New agent skill covering the Terraform modules for deploying self-managed Materialize on AWS, Azure, and GCP, including IAM-based storage auth, upgrade procedures, and project integration patterns.

### Bug Fixes {#v26.34-bug-fixes}
- Fixed a critical bug where a pending replacement materialized view could destroy the data of its live target materialized view after an environmentd restart, by advancing the shared persist shard's since to the empty frontier.
- Fixed a correctness bug in join processing where incoming batches could be silently dropped after trace compaction, causing lost updates without error.
- Fixed multiple soundness bugs in persist filter pushdown that could silently drop matching rows or cause `persist filter pushdown correctness violation` panics.
- Fixed a bug in multi-statement read transactions where a timestamp-independent first statement (e.g., a query over a constant-folded view) could cause subsequent statements to read from incorrect time domains, resulting in errors or incorrect results.
- Fixed `ALTER MATERIALIZED VIEW ... APPLY REPLACEMENT` crashing the coordinator when a temporary view or index depended on the target materialized view.
- Fixed non-temporary objects (views, indexes, etc.) being allowed to depend on temporary objects, which could lead to dangling references when the session ended.
- Fixed stack overflow crashes in the adapter when processing environments with deeply nested object dependencies.
- Fixed a stack overflow when comparing deeply nested values (e.g., deeply nested JSONB) in query result ordering.
- Fixed a stack overflow when executing read-then-write statements (e.g., `INSERT INTO ... SELECT`) over deeply chained view hierarchies.
- Fixed stack overflow or memory exhaustion when resolving pathologically deep or wide custom types.
- Fixed a crash on diskless replicas where restarting upsert sources could encounter stale RocksDB state.
- Fixed environmentd crash-looping on startup when a tombstoned persist shard was still referenced in the catalog.
- Fixed `SET TRANSACTION ... READ WRITE` silently modifying session state before returning an error.
- `CREATE ROLE` now rejects the reserved role specification names `current_user`, `current_role`, `session_user`, `user`, and `none`.
- Fixed a user-created schema named `information_schema` bypassing the `mz_catalog_server` cluster restriction, allowing user queries to run on a reserved system cluster.
- Fixed `kubectl apply --server-side` failing for Materialize v1 CRDs when managed fields were originally recorded at v1alpha1, blocking GitOps tooling in Self-Managed deployments.
- Fixed the Self-Managed Console deriving the MCP server URL from the pgwire hostname instead of the HTTP endpoint, causing MCP connections to fail when pgwire and HTTP are served on separate hostnames.

## v26.33.0
*Released to Materialize Cloud: 2026-07-16* <br>
*Released to Materialize Self-Managed: 2026-07-17* <br>

### Improved hydration times on Materialize Cloud {#v26.33-upgraded-cloud-hardware}

<red>*Materialize Cloud only*</red>

We've upgraded cluster hardware for all Materialize Cloud environments. The new hardware speeds up compute-intensive
operations. We've observed a 10%–66% reduction in hydration times. You don't need to take any actions. The improvement is live across all Materialize Cloud
environments, on all new and existing clusters.

### READ COMMITTED isolation for PostgreSQL metadata databases {#v26.33-pg-consensus-read-committed}

<red>*Materialize Self-Managed only*</red>

Starting in v26.33, self-managed deployments that use a PostgreSQL metadata
database can configure Materialize to run its internal metadata queries under
`READ COMMITTED` transaction isolation instead of `SERIALIZABLE`. This improves metadata
write throughput. To enable this isolation mode, enable the `persist_pg_consensus_read_committed` system parameter after completing an upgrade to v26.33.

{{< note >}}
The parameter applies only to PostgreSQL metadata databases. Only enable it
after you have upgraded your self-managed deployment to v26.33 or later.
{{< /note >}}

For details, see the [Self-Managed upgrade
notes](/self-managed-deployments/upgrading/version-notes/).

### Improvements {#v26.33-improvements}
- **`EXPLAIN ANALYZE` on multi-replica clusters via MCP**: The Materialize MCP developer endpoint's `query` tool now accepts an optional cluster replica parameter, so `EXPLAIN ANALYZE` can target a specific replica.
- **Faster queries on busy environments**: We've improved query latency on query-heavy clusters. We've reduced by caching the catalog snapshot for the duration of a session. In our tests, we've seen QPS improvements of up to 13%.
- **Improved responsiveness under load**: A slow timestamp oracle no longer stalls unrelated sessions that are running `EXPLAIN TIMESTAMP` or `SUBSCRIBE`.
- **New materialize-dbt [agent skill](/developer-tools/mcp-server/coding-agent-skills/)**: The
  `materialize-dbt` skill helps coding agents build and manage dbt models for
  Materialize.

### Bug Fixes {#v26.33-bug-fixes}
- Fixed server crashes triggered by stack overflows while computing object dependencies and read privileges.
- Fixed catalog corruption and coordinator panics triggered by `ALTER SCHEMA RENAME` when the target schema contains user-defined types, functions, or temporary objects.
- Fixed a crash that could occur when a `SUBSCRIBE` ran while an index or other dependency it read was concurrently dropped; the query now returns a clean error.
- Fixed a crash triggered by binding a non-UTF-8 `char` parameter over the extended query protocol.
- Calling `mz_any` or `mz_all` with a non-boolean argument now returns a planning error instead of crashing a compute worker.
- Polymorphic array functions such as `array_remove` now return a planning error instead of dropping the connection when an argument would produce an array of `list` or `map`.
- Fixed a class of crashes where cancelling or tearing down a statement (for example, `DROP CLUSTER`) while it was being dispatched could abort the server.
- Fixed a crash where scraping the usage metrics endpoint could abort the server when an unmanaged cluster replica was present.
- Fixed queries with nested, shadowed common table expressions returning incorrect results.
- Fixed queries that reference a correlated CTE from a nested correlated scope returning incorrect results.
- Fixed `SHOW COLUMNS` returning duplicate rows for certain system catalog objects after upgrading across releases.
- Query results that fit within `max_result_size` are no longer incorrectly rejected by an over-counted memory estimate.
- `DROP SCHEMA` without `CASCADE` no longer silently drops a schema that contains only user-defined types or functions; it now correctly treats the schema as non-empty.
- Casting large OID values from text (`2147483648` through `4294967295`) and copying into `oid` columns no longer fail with an invalid-input error.
- `NUL` bytes supplied to text values through query parameters, the HTTP SQL API, `COPY FROM`, and `convert_from` are now rejected, matching PostgreSQL.
- A `COPY` that fails before entering copy mode no longer corrupts or hangs the connection for clients such as pgx and libpq.
- `RESET` and `DISCARD ALL` now restore client-supplied startup parameters, such as the connected database, rather than server defaults, fixing connection poolers that rebound pooled sessions to the wrong database.
- Fixed PostgreSQL sources so that upgrades correctly handle `oid` values above the signed 32-bit range instead of leaving replication stuck.
- Fixed PostgreSQL sources that exclude a column erroneously halting when the excluded column and its constraint were dropped upstream.
- Kafka source and sink metadata refresh intervals below one second are now rejected, and existing definitions with smaller values are migrated automatically on upgrade.
- `COPY FROM` can now read array columns from Arrow files that were written by `COPY TO`.
- `GRANT` and `REVOKE USAGE ON ALL POLICIES` now correctly grant and revoke network-policy privileges instead of silently succeeding as a no-op.
- Fixed the system administrator role being unable to invoke certain side-effecting functions, such as terminating backend sessions.
- Closed a resource-isolation gap that allowed `INSERT ... SELECT` and `COPY ... TO <url>` reads of user objects to run on the reserved `mz_catalog_server` cluster.
- Fixed inline credentials in `CREATE CONNECTION` options being written in clear text to redacted SQL and telemetry.
- Error messages that include connection URLs now redact embedded credentials instead of exposing the username and password.

## v26.32.0
*Released to Materialize Cloud: 2026-07-09* <br>
*Released to Materialize Self-Managed: 2026-07-10* <br>

### Improvements {#v26.32-improvements}
- **`COPY TO` replica routing**: `COPY TO` now honors the session's `cluster_replica` setting, matching the behavior of regular `SELECT` queries.

### Agent Skills {#v26.32-agent-skills}
- **MCP Developer Analysis**: Updated to document the developer `query` tool and `EXPLAIN ANALYZE` workflow for querying user objects on named clusters.

### Bug Fixes {#v26.32-bug-fixes}
- Fixed internal HTTP endpoints not enforcing role-based authorization in Self-Managed deployments with password or OIDC authentication, allowing any authenticated user to access internal administration routes.
- Fixed `CREATE REPLACEMENT MATERIALIZED VIEW ... FOR <target>` not requiring ownership of the target view, allowing another role to block the owner from using the replacement workflow on their own object.
- Fixed secret values potentially appearing in `mz_internal.mz_statement_execution_history` error messages when `CREATE SECRET` or `ALTER SECRET` commands failed.
- Fixed `COMMENT` bodies and `PARTITION BY` option values not being redacted in redacted SQL output, leaking user-provided text across the redaction boundary.
- Fixed float-to-integer casts silently accepting out-of-range boundary values instead of raising errors, affecting `float4`-to-`uint32`/`uint64` and `float8`-to-`uint8` conversions.
- Fixed narrowing integer casts (`uint4` to `uint2`, `smallint`, or `integer`) silently filtering out rows with out-of-range values instead of raising errors when used in indexed filter expressions.
- Fixed incorrect results when casting arrays between element types.
- Fixed `varchar` columns reporting incorrect column type metadata.
- Fixed read-only transactions incorrectly accepting write operations after a constant expression peek (e.g., `SELECT 1`), which could silently commit data or cause panics on subsequent writes.
- Fixed a priority inversion where sustained strict-serializable reads could stall the coordinator by starving group commit, causing the environment to appear stuck until clients disconnected.
- Fixed coordinator stalls when granting privileges to many roles in a single transaction.
- Fixed `generate_series` entering an infinite loop when called with a timestamp interval that mixes months and days in a way that prevents forward progress (e.g., `INTERVAL '1 month -29 days'`).
- Fixed `mz_sleep` panicking on invalid input values instead of returning an error.
- Fixed stale query cancellations from a previous statement incorrectly canceling the next statement within an explicit transaction.
- Fixed `ALTER CLUSTER ... WITH (WAIT FOR ...)` and `WITH (WAIT UNTIL READY ...)` being silently accepted and ignored on unmanaged clusters instead of returning an error.
- Fixed `SUBSCRIBE` returning an internal error code (`XX000`) instead of the standard "undefined object" code (`42704`) when referencing a non-existent object.
- Fixed `TopK` query optimization losing `expected_group_size` hints during operator fusion, causing unnecessary overhead in query execution.
- Fixed `app.kubernetes.io/name` label missing from environmentd Kubernetes resources when using the `v1alpha1` CRD.

## v26.31.2
*Released to Materialize Self-Managed: 2026-07-08* <br>

### Bug Fixes {#v26.31.2-bug-fixes}

- Fixed a priority inversion bug where sustained strict-serializable / real-time-recency reads
  could starve group commit, leading to livelock in the database coordinator. This would cause
  queries to hang until pending reads drained.

## v26.31.0
*Released to Materialize Cloud: 2026-07-02* <br>
*Released to Materialize Self-Managed: 2026-07-03* <br>

### AWS Glue Schema Registry Support {#v26.31-aws-glue-schema-registry-support}
Kafka sources can now use AWS Glue Schema Registry for Avro schema management via the new `FORMAT AVRO USING AWS GLUE SCHEMA REGISTRY` syntax. This is an alternative to the Confluent Schema Registry, enabling organizations that standardize on AWS Glue to connect their Kafka topics to Materialize without switching schema registries.

### Materialize CRD v1 for Self-Managed {#v26.31-materialize-crd-v1}
Self-managed Kubernetes deployments can now opt in to the v1 Materialize Custom Resource Definition (`materialize.cloud/v1`). The v1 CRD simplifies rollout behavior: rollouts trigger automatically when spec fields change, so you no longer need to set a new `requestRollout` UUID on every change. Adopting `v1` is opt-in, and existing `v1alpha1` deployments continue to work unchanged.

For more information, see the [Self-Managed upgrade notes](/self-managed-deployments/upgrading/).

### OAuth sign-in for MCP servers {#v26.31-mcp-oauth}
The `materialize-agent` and `materialize-developer` MCP servers now support OAuth (browser-based) sign-in, so MCP-compatible clients such as Claude Code, Claude Desktop, and Cursor can authenticate through your browser instead of a Base64-encoded token. With OAuth, the client connects as your own user role with your existing privileges.

For more information, see [MCP Server for Agents](/developer-tools/mcp-server/mcp-agent/) and [MCP Server for Developers](/developer-tools/mcp-server/mcp-developer/).

### Improvements {#v26.31-improvements}
- **Faster `count(*)` over `generate_series`**: Queries like `SELECT count(*) FROM generate_series(1, N)` now evaluate in constant time instead of materializing all rows.
- **System parameter override introspection**: Added `mz_internal.mz_overridden_system_parameters`, a catalog view that lists environment-wide system parameter overrides set via `ALTER SYSTEM`, readable by all users.
- **Kubernetes resource labels for Self-Managed**: Standard `app.kubernetes.io/*` labels are now applied to all Kubernetes resources (pods, services, statefulsets, deployments) managed by the operator.

### Bug Fixes {#v26.31-bug-fixes}
- Fixed `ALTER CONNECTION ... ROTATE KEYS` silently dropping concurrent `ALTER CONNECTION SET` changes when both commands ran at the same time.
- Fixed `COPY INTO` not respecting the target table's numeric precision, causing incorrect decimal values in downstream sinks.
- Fixed the optimizer panicking when a scalar subquery's body was provably empty, producing a count of zero.
- Fixed an overflow in array cardinality calculation when dimension lengths multiply to exceed the maximum integer value.
- Fixed multiple panics during proto/Row and persist state decoding when encountering malformed input, improving availability against corrupted data.
- Fixed Iceberg sinks accumulating the entire source snapshot in memory during hydration instead of flushing incrementally.
- Fixed the MCP `restrict_to_user_objects` guard being bypassed for deferred plans, allowing restricted MCP connections to access system catalog objects.
- Fixed Console password authentication breaking when the cached OIDC token expires, causing all subsequent requests to fail with "authentication credentials have expired."
- Fixed PostgreSQL source creation panicking when excluded columns include primary key columns.
- Fixed SQL parenthesization errors in `SHOW CREATE` output that could cause the generated SQL to fail to reparse.
- Fixed replicas doubling in memory during zero-downtime upgrades due to unbounded correction buffer growth in read-only materialized view sinks.

## v26.30.1
*Released to Materialize Cloud: 2026-06-25* <br>
*Released to Materialize Self-Managed: 2026-06-26* <br>

### PostgreSQL Physical Replica Support {#v26.30.1-postgresql-physical-replica-support}
Materialize now supports replicating from a physical PostgreSQL replica (hot standby), not just the primary server. This lets you offload replication load from the primary to a read replica. Connecting to a physical replica requires PostgreSQL 16 or later. If the replica is promoted to primary, the source fails and must be recreated, consistent with how Materialize handles a primary failover today.

For more information, see [CREATE SOURCE: PostgreSQL](/sql/create-source/postgres-v2/).

### MCP Developer Query Tool {#v26.30.1-mcp-developer-query-tool}
The MCP server for developers now includes a `query` tool for running `SELECT`, `SHOW`, and `EXPLAIN` queries against user objects and clusters, mirroring the agent endpoint's query capability.

### Advisory {#v26.30.1-advisory}

- **MySQL zero-value YEAR columns**: This release changes how the MySQL source decodes zero-value `YEAR` columns (`0000`). Previously, zero values were decoded inconsistently: as `0` during the initial snapshot and as `1900` (an invalid year) from the binlog. Both are now decoded as the 4-digit string `0000`, matching MySQL's own representation. Non-zero years (1901–2155) are unaffected.

  **Upgrade impact**: If you replicate a `YEAR` column that can hold zero values, rows ingested before the upgrade retain their old representation (`0` or `1900`) until the upstream row is modified and re-decoded. To make all rows consistent and avoid potential source errors, drop and recreate the affected source (or subsource/table) after upgrading. Sources without zero-value `YEAR` data require no action.

### Improvements {#v26.30.1-improvements}
- **mz-debug OIDC and SASL authentication**: The `mz-debug` diagnostic tool now supports OIDC and SASL authentication modes in addition to password authentication.
- **Faster LIKE pattern matching**: `LIKE` patterns with multiple `%` wildcards (e.g., `%a%a%a`) no longer exhibit super-linear matching time against long strings, while common patterns like `%substring%` remain on the fast string matcher.
- **Fivetran Destination restored**: The Fivetran Destination integration, which was removed in v26.29.0, has been restored.
- **Self-managed monitoring docs refreshed**: Self-managed deployments now have a published reference of the metrics Materialize exposes: [essential metrics](/observability/essential-metrics/) and an [appendix of all metrics](/observability/appendix-metrics/). The self-managed monitoring guides for [Prometheus and Grafana](/observability/self-managed/grafana/) and [Datadog](/observability/self-managed/datadog/) have been refreshed with updated scrape configurations and dashboards.

### Bug Fixes {#v26.30.1-bug-fixes}
- Fixed `IS [NOT] DISTINCT FROM` binding too loosely relative to `AND`/`OR`, causing `a IS DISTINCT FROM b AND c` to silently produce wrong results by parsing as `a IS DISTINCT FROM (b AND c)` instead of `(a IS DISTINCT FROM b) AND c`.
- Fixed the query optimizer incorrectly propagating errors through `AND`/`OR` expressions, causing queries like `false AND <error>` to produce an error instead of returning `false`.
- Fixed `GRANT ALL ON TABLE` and `REVOKE ALL ON TABLE` on views, materialized views, and sources only granting or revoking `SELECT` instead of the full table privilege set (`SELECT`, `INSERT`, `UPDATE`, `DELETE`).
- Fixed MySQL sources incorrectly decoding zero-value `YEAR` columns during both snapshot and replication.
- Fixed Avro-formatted sources failing to decode records after a nullable column's type was promoted to a wider numeric type (e.g., `int` to `double`).
- Fixed `array_fill` incorrectly rejecting arrays between 128 MB and 256 MB due to an operator precedence bug in the size limit calculation.
- Fixed `pg_catalog.pg_description` returning an error when any user object was named `pg_class`, `pg_type`, or `pg_namespace`.
- Fixed CSV source ingestion crashing or silently producing corrupted rows when encountering malformed input.
- Fixed `EXPLAIN ANALYZE` and `EXPLAIN ANALYZE CLUSTER` silently dropping every-other worker's results.
- Fixed a panic when a `GROUP BY` clause repeated a positional column reference, such as `GROUP BY 1, 1`.
- Fixed a panic when resizing a managed cluster that hosts a replica-targeted materialized view with a `COMMENT`.
- Fixed a panic when decoding binary-format `numeric` values with an out-of-range scale in the wire header.
- Fixed a panic when specifying out-of-range interval values in `WITH` options such as `INTROSPECTION INTERVAL` or `REFRESH EVERY`.
- Fixed a panic when casting `regtype`, `regclass`, or `mz_aclitem` to text in contexts that disallow subqueries, such as a `RETURNING` clause.
- Fixed a panic when setting a non-`MANUAL` schedule on a cluster with `REPLICATION FACTOR > 1`.
- Fixed a crash when using `COPY FROM` with a URL or S3 source without specifying a format, or with an unsupported format like `TEXT` or `BINARY`.
- Fixed table functions silently accepting unsupported `FILTER`, `OVER`, and `DISTINCT` clauses instead of returning an error.
- Fixed `COPY TO STDOUT` silently accepting unsupported `ESCAPE` and `HEADER` options instead of returning an error.
- Fixed `SHOW CREATE TABLE ... FROM SOURCE` emitting internal options that prevented the output from being replayed.
- Fixed `SHOW CREATE TABLE` failing to round-trip for SQL Server and load generator sources due to incorrect database references.
- Fixed multiple SQL parser and pretty-printer bugs that caused `SHOW CREATE` output to fail to reparse, including incorrect keyword quoting and operator precedence in displayed expressions.
- Fixed Avro source ingestion crashing when encountering malformed input such as invalid block lengths, unbounded recursion, or unmatched schema references.
- Fixed `COPY FROM STDIN` being able to exhaust the shared connection pool by holding blocking threads idle, which could stall all other queries in the environment.
- Fixed a panic when creating a Kafka sink with a non-positive `TOPIC METADATA REFRESH INTERVAL`.
- Fixed a panic when a Kafka topic refresh interval was set to less than 1 second.
- Fixed the MCP `read_data_product` tool failing when the `restrict_to_user_objects` option was enabled.

## v26.29.0
*Released to Materialize Cloud: 2026-06-18* <br>
*Released to Materialize Self-Managed: 2026-06-19* <br>

### Bounded Staleness Isolation Level {#v26.29-bounded-staleness-isolation-level}

{{< public-preview />}}

Bounded staleness is a new SQL isolation level that lets you set a freshness target for your queries. For example, you can configure a session to only serve data that is at most 10 seconds stale. If sufficiently fresh data is unavailable, the query immediately returns an error (`SQLSTATE 40001`) rather than blocking. This positions bounded staleness between [Serializable](/serve-results/isolation-level/#serializable) and [Strict Serializable](/serve-results/isolation-level/#strict-serializable): it never blocks on input frontiers, but errors immediately when the staleness bound cannot be met. Bounded staleness is read-only and can be set at the session or connection level.

```mzsql
-- Serve data no more than 10 seconds stale; error immediately if unavailable.
SET TRANSACTION_ISOLATION TO 'bounded staleness 10s';
```

For more information, see [Bounded Staleness](/serve-results/isolation-level/#bounded-staleness).

### mz-deploy (v0.1) {#v26.29-mz-deploy}

[mz-deploy](/developer-tools/mz-deploy/) is a new CLI for declarative Materialize deployments. You can use mz-deploy to define sources, views, indexes, clusters, and other Materialize objects as code—and so can your coding agents. Projects compile locally with no running Materialize instance required: run unit tests, inspect query plans, and validate changes entirely inside a sandbox before touching a shared environment. Built in Rust, mz-deploy cold-compiles a project with 40,000+ models in under 500ms, with most incremental changes compiling in under 10ms. Deployments only redeploy changed objects, support blue-green deployments, and allow concurrent deployments with conflict detection at promote time.

For instance, to create a new Materialize project called `order-monitoring`:

```bash
mz-deploy new order-monitoring
```

This scaffolds the following directory structure:

```nofmt
order-monitoring/
├── models/
│   └── materialize/
│       └── public/        # SQL files → materialize.public.<filename>
├── clusters/              # Cluster definitions
├── roles/                 # Role definitions
├── network-policies/      # Network policy definitions
├── project.toml           # Project configuration
├── README.md
└── .gitignore
```

For more information, see [mz-deploy](/developer-tools/mz-deploy/).

### Iceberg Sinks for Google Cloud Platform {#v26.29-google-cloud-support-for-iceberg-sinks}

{{< private-preview />}}

Iceberg sinks can now deliver data into [GCP Lakehouse](https://docs.cloud.google.com/lakehouse/docs/introduction) managed Iceberg tables. A new `GCP` connection type handles Google service account credentials, enabling Materialize to authenticate with BigLake's Iceberg REST catalog.

```mzsql
-- Create a GCP service account connection
CREATE CONNECTION gcp_connection TO GCP (
  SERVICE ACCOUNT KEY = SECRET gcp_sa_key
);

-- Create an Iceberg catalog connection using BigLake
CREATE CONNECTION biglake_catalog TO ICEBERG CATALOG (
  CATALOG TYPE = 'rest',
  URL = 'https://biglake.googleapis.com/iceberg/v1/restcatalog',
  GCP CONNECTION = gcp_connection,
  WAREHOUSE = 'gs://my-gcs-bucket'
);

-- Create an Iceberg sink writing into a GCP Lakehouse managed Iceberg table
CREATE SINK my_gcp_iceberg_sink
  IN CLUSTER sink_cluster
  FROM my_materialized_view
  INTO ICEBERG CATALOG CONNECTION biglake_catalog (
    NAMESPACE = 'my_namespace',
    TABLE = 'my_table'
  )
  KEY (id)
  MODE UPSERT
  WITH (COMMIT INTERVAL = '60s');
```

For more information, see [Syntax: CREATE SINK... INTO ICEBERG](/sql/create-sink/iceberg).

### Improvements {#v26.29-improvements}
- **Correct SQLSTATEs for evaluation errors**: Evaluation errors such as division by zero, out-of-range casts, and invalid input now return their correct PostgreSQL-standard SQLSTATE codes instead of the generic `XX000` (internal error).
- **PostgreSQL-compatible binary encoding diagnostics**: When a type has no binary output function (e.g., `list`, `map`, `aclitem`), Materialize now returns PostgreSQL's `SQLSTATE 42883` with the message `no binary output function available for type <t>`.

### Bug Fixes {#v26.29-bug-fixes}

- Fixed a panic when a cluster is dropped concurrently with statement execution on that cluster.
- Fixed stack overflows on deeply nested query expressions by converting expression visitors to iterative traversals.
- Fixed a panic when using `COPY ... TO STDOUT WITH (FORMAT binary)` on types without binary encoding support, including `list`, `map`, `aclitem`, and records or arrays containing these types.
- Fixed a panic when specifying `TEXT COLUMNS` with an empty list.
- Fixed a panic when specifying `EXCLUDE COLUMNS` with an empty list.
- Fixed `oidc_group_claim` and `oidc_group_role_sync_strict` being incorrectly modifiable by environment superusers via `ALTER SYSTEM SET`; these parameters now correctly require `mz_system` access.
- Fixed a stack overflow when using Avro schemas with recursive references in maps.
- Fixed data corruption in MySQL sources when a table is dropped and immediately recreated with the same name and a compatible schema.
- Fixed HTTP health probes (`/api/livez`, `/api/readyz`) and the metrics endpoint failing when the coordinator is unhealthy in deployments with OIDC authentication.
- Fixed a crash caused by duplicate statement execution logging that could bring down the entire environment.
- Fixed array values failing to write to Iceberg sinks due to the array dimension being stored as a narrower integer type than Iceberg requires.

## v26.28.0
*Released to Materialize Cloud: 2026-06-11* <br>
*Released to Materialize Self-Managed: 2026-06-12* <br>

### Improvements {#v26.28-improvements}

- **Improved performance using temporal filters**: We've made a second round of improvements to temporal filter performance. Steady state CPU usage while using temporal filters is significantly reduced; we saw a drop from 75% CPU to 4% CPU in internal tests.
- **Multi-item `DROP` with dependencies**: `DROP` statements now succeed
  when multiple co-dependent items are named in the same command,
  matching PostgreSQL behavior.
- **Self-Managed OIDC configuration**: Environment superusers can now
  configure `oidc_group_claim` and `oidc_group_role_sync_strict` via
  `ALTER SYSTEM SET` without requiring `mz_system` access.
- **OIDC group claim nested paths**: OIDC group claims now support
  dot-separated paths (e.g., `groups.materialize`) for navigating
  nested JWT structures.
- **Self-Managed Console connection info**: The Console in self-managed
  deployments now displays the actual balancerd hostname in the OIDC
  and MCP connection dialogs.
- **Password redaction in system catalog**: `pg_catalog.pg_user.passwd`
  now returns `'********'` instead of the actual password hash,
  matching PostgreSQL behavior.


### Bug Fixes {#v26.28-bug-fixes}

- Fixed Kafka sources appearing healthy after a low-watermark data-loss
  error by preventing automatic restarts that masked the stalled state.
- Fixed Kafka sources becoming unhealthy and producing stale data due to
  transient connection failures when fetching low watermarks.
- Fixed Kafka sinks using upsert envelope becoming permanently stale
  when a concurrent writer advanced the output shard.
- Fixed `generate_subscripts` returning incorrect results for arrays
  with custom lower bounds.
- Fixed `array_lower` and `array_upper` returning incorrect results for
  arrays with custom lower bounds.
- Fixed `SUM(float8)` returning incorrect results when summing large
  finite values.
- Fixed `date_bin` returning incorrect results for timestamps exactly on
  a bin boundary before the origin.
- Fixed `INSERT INTO ... SELECT` queries being incorrectly classified as
  constant, potentially producing wrong results.
- Fixed `SHOW CREATE SINK` including an internal version number that
  prevented the output from being used to recreate the sink.
- Fixed MCP `read_data_product` failing when the role lacks `USAGE`
  privilege on the data product's cluster; the tool now falls back to
  the default cluster instead.
- Fixed a panic when setting `statement_timeout` or similar duration
  parameters with Unicode numeric characters.
- Fixed a panic when calling `pg_cancel_backend(NULL)`; now returns
  `NULL` to match PostgreSQL behavior.
- Fixed a crash when using `SUBSCRIBE` with duplicate columns in the
  key; now returns a clear error.
- Fixed a crash when using `CREATE TABLE ... FROM SOURCE` with only
  constraints and no explicit columns.
- Fixed a panic when setting `default_timestamp_interval` to `0`; now
  returns an error.
- Fixed cluster size options appearing in incorrect order in the Console.

## v26.27.0
*Released to Materialize Cloud: 2026-06-04* <br>
*Released to Materialize Self-Managed: 2026-06-05* <br>

This release includes improvements to the MCP Server for Agents, general
improvements, and bug fixes.

### MCP Server for Agents
We've made several improvements to our MCP Server for Agents, which can be used to give agents in production fresh context from Materialize.

- **`query` tool enabled by default**: The MCP Server for Agents now
  enables the [`query` tool](/developer-tools/mcp-server/mcp-agent-tools/#query)
  by default, allowing agents to join across data products.
- **Data product routing**: The `read_data_product` tool now
  automatically routes queries to the data product's catalog cluster,
  eliminating the need to specify the cluster manually.
- **Data product hydration status**: The MCP Server for Agents now
  surfaces hydration readiness state for data products, enabling agents
  to check whether a data product is fully hydrated before querying.

For more information, refer to:
- [MCP Server for Agents](/developer-tools/mcp-server/mcp-agent/)

### Improvements {#v26.27-improvements}

- **Improved `EXPLAIN` output**: Default `EXPLAIN` output now uses
  cleaner formatting for joins and explicitly identifies cross joins.

### Bug Fixes {#v26.27-bug-fixes}

- Fixed the Console in self-managed deployments not displaying the
  balancerd hostname in the connection dialog.
- Fixed incorrect query results from filter pushdown when using
  timestamp or date arithmetic with interval values.
- Fixed incorrect query results from filter pushdown when using `CASE`
  expressions over JSON columns with keys present in only one branch.
- Fixed `LATERAL` subqueries with table functions returning wrong
  results when the input table has an index on a non-leading column.
- Fixed `COPY FROM` CSV decoding silently treating quoted `NULL` markers
  as SQL `NULL` and dropping rows after a quoted end-of-copy marker.
- Fixed a panic when applying a timezone offset to a near-maximum
  timestamp value.
- Fixed a panic when applying a timezone offset to a leap-second
  timestamp value.
- Fixed a panic when a replica targeted by `CREATE MATERIALIZED VIEW ...
  IN CLUSTER ... REPLICA <name>` was concurrently dropped.
- Fixed a panic when specifying a `REFRESH` interval shorter than
  1 millisecond; now returns a clear error instead.
- Fixed SSH tunnel connections to HTTPS schema registries failing with
  TLS handshake errors when the URL omitted the default port.
- Fixed Iceberg sink errors when writing tables with `smallint` columns,
  map-typed columns, or `range`-typed equality delete keys.
- Fixed `SHOW CREATE` incorrectly displaying passwords and `AS OF`
  clauses.

## v26.26.0
*Released to Materialize Cloud: 2026-05-28* <br>
*Released to Materialize Self-Managed: 2026-05-29* <br>

This release includes Single Sign-On (SSO) for Self-Managed, a new Objects page
in the Console, performance improvements, and bug fixes.

### Single Sign-On (SSO) for Self-Managed

{{< public-preview />}}

Self-managed deployments can now configure single sign-on via any OIDC-compliant identity provider (Okta, Microsoft Entra ID, Auth0, Keycloak). Users authenticate via their IdP and receive a JWT token that Materialize validates; new users are auto-provisioned as database roles on first login, and existing users with matching emails map automatically to their current accounts. Enabling SSO is backward compatible: password-based auth continues to work for applications and service accounts.

For more information, refer to:
- [Single sign-on (SSO)](https://materialize.com/docs/security/self-managed/sso/)

### Objects page

The Console includes a new Objects page, which provides a unified view of all
sources, materialized views, indexes and sinks. You can track real-time freshness
metrics, hydration status, and cluster assignments. If an object is stale, you can diagnose why.
If lag is inherited from upstream, you can visualize the critical path. And if an object itself
is the cause of lag, you can diagnose the root cause.

### Improvements {#v26.26-improvements}

- **More performant temporal filters**: We've significantly improved the performance of
  temporal filters. While specific results will vary by workload, in our tests we saw CPU utilization drop from 75% to
  4% on workloads dominated by temporal filter evaluation.
- **Faster DDL at scale**: DDL operations (`CREATE TABLE`, `DROP TABLE`,
  etc.) are now up to 65% faster in environments with many objects by
  eliminating a per-table loop that previously ran on every group commit.
- **Faster storage usage collection**: Periodic storage usage collection is
  now up to 17x faster at 10,000 shards, reducing coordinator stalls from
  ~500ms to ~30ms per cycle.
- **`dbt-materialize`: `PARTITION BY` support**: Added a `partition_by`
  config option for materialized views, generating the `PARTITION BY (...)`
  clause in `CREATE MATERIALIZED VIEW`.
- **`dbt-materialize`: Unmanaged cluster support for blue/green
  deployments**: The `deploy_init` macro now supports unmanaged clusters by
  cloning each replica's size and availability zone, enabling blue/green
  deployments for environments not using managed clusters.

### Bug Fixes {#v26.26-bug-fixes}

- Fixed wrong results for `JOIN ... USING (col) AS t` with `RIGHT` or
  `FULL` joins.
- Fixed `round()` producing `-0` for negative fractional values that round
  to zero, causing mismatches in `DISTINCT`, `UNION`, and `GROUP BY`.
- Fixed `list_length_max` returning incorrect results for list-of-lists with
  `NULL` siblings before non-`NULL` sublists.
- Fixed incorrect query results when casting `text` to `"char"` or `bytea`
  in index lookups and equality filters.
- Fixed incorrect query results when casting `text` to `name` or
  `varchar(n)` in contexts that rely on uniqueness, such as `DISTINCT` or
  joins.
- Fixed MySQL sources failing to decode `TIMESTAMP` and `DATETIME` columns
  when using `TEXT COLUMNS`.
- Fixed `COPY FROM ... (FORMAT PARQUET)` producing range values that did not
  compare equal to logically-identical values constructed in SQL.
- Fixed missing audit log entries for `ALTER TABLE ADD COLUMN` and
  `ALTER SOURCE ... SET (TIMESTAMP INTERVAL)`.
- Fixed the Console Data Explorer page intermittently failing to load due to
  a WebSocket connection race condition.

## v26.25.0
*Released to Materialize Cloud: 2026-05-21* <br>
*Released to Materialize Self-Managed: 2026-05-22* <br>

This release includes source versioning for MySQL sources, improvements, and
bug fixes.

### MySQL: Source versioning

{{< public-preview />}}

For MySQL sources, we've introduced new syntax for [`CREATE
SOURCE`](/sql/create-source/mysql-v2/) and [`CREATE
TABLE`](/sql/create-table/). This allows you to better handle schema changes
in your source MySQL tables.

{{< note >}}
- Changing column types is currently unsupported.
{{< /note >}}

For more information, refer to:
- [Guide: Handling upstream MySQL schema changes with zero
  downtime](/ingest-data/mysql/source-versioning/)
- [Syntax: `CREATE SOURCE`](/sql/create-source/mysql-v2/)
- [Syntax: `CREATE TABLE`](/sql/create-table/)

### Improvements {#v26.25-improvements}

- **Source versioning in public preview**: Source versioning helps you handle
  upstream schema changes without downtime in Materialize. With v26.25, source
  versioning has graduated from private preview to public preview, and is now
  available by default across all environments. For more information, refer to
  the source versioning guides:
    - [PostgreSQL](/ingest-data/postgres/source-versioning/)
    - [MySQL](/ingest-data/mysql/source-versioning/)
    - [SQL Server](/ingest-data/sql-server/source-versioning/)

### Bug Fixes {#v26.25-bug-fixes}

- Fixed dependents of replica-targeted materialized views being left in an
  inconsistent state when the target replica is dropped, causing subsequent
  queries against those dependents to fail.
- Fixed `ALTER CLUSTER ... SET (SIZE, WORKLOAD CLASS) WITH (WAIT FOR ...)`
  silently dropping the workload class change during zero-downtime
  reconfiguration.
- Fixed `CREATE TABLE FROM SOURCE` retaining the old source name in the stored
  definition after the source is renamed.
- Fixed `ALTER CONNECTION IF EXISTS` notice reporting the wrong object type.
- Fixed ambiguous column names being silently accepted in sink `KEY` clauses
  instead of returning an error.
- Fixed a panic during query optimization when `EXPECTED GROUP SIZE` is set
  to `0`.
- Fixed real-time recency timeout and dropped-object errors returning generic
  error messages instead of the correct SQL error codes and descriptions.
- Fixed Kafka sources hanging indefinitely when the start offset no longer
  exists due to topic retention or compaction.
- Fixed `EXPLAIN` plans omitting join projections, making some join closures
  appear as identity when they were not.
- Fixed Self-Managed replica scheduling when `availability_zones` is set,
  where `minDomains` could leave additional replicas stuck in a pending state.

## v26.24.3
*Released to Materialize Self-Managed: 2026-05-20* <br>

This patch release fixes a MySQL source ingestion bug.

### Bug Fixes {#v26.24.3-bug-fixes}

- Fixed MySQL sources failing to decode `TIMESTAMP` and `DATETIME` columns
  ingested via `TEXT COLUMNS`. Zero-value timestamps (`0000-00-00 00:00:00`)
  continue to require `TEXT COLUMNS` plus a `CAST` in user queries.

## v26.24.2
*Released to Materialize Self-Managed: 2026-05-18* <br>

This patch release extends the v26.24.0 catalog migration repair to cover
additional edge cases.

### Bug Fixes {#v26.24.2-bug-fixes}

- Extended the v26.24.0 catalog migration repair to also clear residual
  negative multiplicities and normalize Role rows still stored in the
  pre-v81 byte form.

## v26.24.1
*Released to Materialize Cloud: 2026-05-14 on as-needs basis* <br>

This patch release adds configurable Kafka sink message and batch size limits.

### Improvements {#v26.24.1-improvements}
Configurable Kafka sink size limits: The maximum size of individual Kafka sink messages and message batches can now be configured beyond their previous defaults.

## v26.24.0
*Released to Materialize Cloud: 2026-05-14* <br>

This release introduces the built-in MCP server for agents, improvements, and
bug fixes.

### MCP Server for Agents

{{< public-preview />}}

Give your agents fresh context using Materialize. Materialize environments now
include a built-in Model Context Protocol (MCP) [server for agents
(`/api/mcp/agent`)](/developer-tools/mcp-server/mcp-agent/). Once connected, an
agent can discover your data products, understand the underlying data ontology,
and run queries to fetch fresh data.

Agents can discover [materialized views](/sql/create-materialized-view/) or [indexed](/sql/create-index/) views. You can use [comments](/sql/comment-on/) to document the data products, and describe them to agents. Agents authenticate as [roles](/sql/create-role/) in Materialize, so [RBAC privileges](/manage/access-control/) govern which data products are visible. Finally, you can set up a dedicated [cluster](/fundamentals/concepts/clusters/) for your agents, so they're isolated from the rest of your environment.

The MCP server for agents complements the [MCP server for
developers](/developer-tools/mcp-server/mcp-developer/) released in v26.20.2. The
developer server gives coding agents (like Claude Code) access to Materialize's
observability so you can build on Materialize faster; the agent server gives
production agents fresh, governed context from your data products.

For more information, refer to:
- [Integrations: MCP Server for Agents](/developer-tools/mcp-server/mcp-agent/)

### Improvements {#v26.24-improvements}

- **`dbt-materialize` connection overrides**: The dbt adapter now supports
  passing custom connection options via the `options` field in `profiles.yml`,
  enabling OIDC authentication and other advanced connection configurations.
- **`COPY FROM` rejects HTTP redirects**: `COPY FROM` now returns a clear error
  if the target URL responds with an HTTP redirect, preventing unexpected data
  sources and potential security issues.
- **[Agent skills](/developer-tools/mcp-server/coding-agent-skills/) — improved `mcp-developer-analysis` client setup**: The skill now includes a comprehensive playbook for connecting MCP-capable clients (Claude Code, Cursor, VS Code, Zed, Continue, Windsurf, Claude Desktop) to the [MCP server for developers](/developer-tools/mcp-server/mcp-developer/).

### Bug Fixes {#v26.24-bug-fixes}

- Fixed MySQL sources with RDS IAM authentication failing when the database
  username contains special characters like `&` or `#`.
- Fixed joins incorrectly failing with a type mismatch error when join columns
  differed only in nullability.
- Fixed fast-path `SELECT` queries returning incorrect results when `OFFSET`
  was specified.
- Fixed `string_to_array` returning incorrect results when `null_string` is
  specified and the delimiter is empty.
- Fixed `INSERT INTO ... SELECT` silently ignoring the `OFFSET` clause in the
  source query.
- Fixed `seahash` function catalog metadata reporting the wrong return type
  (`uint4` instead of `uint8`).
- Fixed `mz_egress_ips` storing non-canonical CIDR notation (e.g.,
  `10.0.5.7/24` instead of `10.0.5.0/24`).
- Fixed Console crashing on OIDC-protected routes when the identity provider
  initialization fails, instead of falling through to password-based sign-in.
- Fixed catalog migration bug from v26.18.0 by which a
  `Non-positive multiplicity in DistinctBy` error could occur on queries
  containing `SELECT DISTINCT` over role-derived catalog views (e.g.,
  anything reading from `mz_roles`, `mz_role_members`, or views that
  internally project role columns). The error is resolved automatically by
  upgrading to v26.24.2 or newer.

## v26.23.2
*Released to Materialize Cloud: 2026-05-11* <br>

This patch release includes bug fixes.

### Bug Fixes {#v26.23.2-bug-fixes}

- Fixed a regression in v26.23.0 that caused storage replicas to spend a large
  share of their CPU time walking small data fragments during Parquet decode,
  slowing queries that read from object storage.
- Fixed a regression in v26.23.0 that caused storage replicas to retain extra
  memory when reading from object storage.

## v26.23.0
*Released to Materialize Cloud: 2026-05-07* <br>

This release introduces enhanced Kafka PrivateLink routing options, security
improvements, and bug fixes.

### Features {#v26.23-features}

- **Dynamic Kafka brokers with AWS PrivateLink**: Kafka connections can now
  route dynamically discovered brokers through a PrivateLink tunnel, rather than
  requiring every advertised broker to be enumerated in the `BROKERS (...)`
  clause. Two new options are available:
  - `MATCHING 'pattern' USING AWS PRIVATELINK conn (...)` inside `BROKERS (...)`
    associates a PrivateLink connection with any broker whose advertised
    hostname matches `pattern`, including brokers that only appear in Kafka
    metadata after the connection is established.
  - `BOOTSTRAP BROKER 'addr' USING AWS PRIVATELINK conn (...)` pins the initial
    bootstrap address to an explicit PrivateLink tunnel.

  Together, these resolve availability-zone mismatches that previously affected
  MSK and other Kafka clusters that rely on broker discovery, by ensuring every
  broker, including those learned from metadata, is reached through a
  PrivateLink endpoint in the broker's own AZ. Refer to our documentation on
  [AWS PrivateLink connections](/ingest-data/network-security/privatelink/) and
  the [Kafka `CREATE CONNECTION` PrivateLink syntax](/sql/create-connection/#kafka-privatelink-syntax)
  for more information.

### Improvements {#v26.23-improvements}

- **New `repeat_row_non_negative` SQL function**: The new
  `repeat_row_non_negative` table function generates a specified number of rows
  but errors on negative input rather than silently producing incorrect results,
  making it safer to use in general-purpose queries than the existing
  `repeat_row`.
- **Queries fail gracefully on internal errors**: Certain internal errors that
  previously caused `environmentd` to crash now return a query error instead,
  improving cluster stability.
- **dbt deploy retries on concurrent DDL conflicts**: `dbt deploy` now
  automatically retries the `ALTER SWAP` atomic deployment when it encounters a
  DDL interrupt from concurrent catalog operations, preventing spurious
  deployment failures in busy environments.
- **Clearer temporal filter error messages**: Error messages for unsupported
  temporal predicates now include the actual filter expression, making it easier
  to identify and fix the offending query.
- **`COPY TO S3` Parquet type validation at planning time**: `COPY TO S3` with
  `FORMAT PARQUET` now rejects Parquet-incompatible column types (such as
  `interval`) at query planning time with a clear error, rather than failing at
  execution time with an opaque message.
- **`mcp-developer-analysis`**: A new
  [coding agent skill](/developer-tools/mcp-server/coding-agent-skills/) that pairs with the
  `/api/mcp/developer` endpoint to provide diagnostic workflows, system catalog
  references, and remediation runbooks for AI-powered troubleshooting.
- **System catalog ontology for the MCP developer server**: The system
  catalog now exposes an ontology that describes how `mz_*` tables relate to
  one another and which tables to consult for common diagnostic questions. The
  [MCP server for developers](/developer-tools/mcp-server/mcp-developer/) uses
  this ontology to plan catalog queries directly instead of probing the schema,
  reducing the number of round trips needed to answer questions about
  hydration, freshness, and resource usage.
- **~10% faster materialized view hydration**: We've reduced the work performed
  during initial materialized view hydration, observing approximately 10%
  faster hydration times across our benchmarks. This shortens the window
  between creating (or restarting) a materialized view and the point at which
  it begins serving up-to-date results.

### Bug Fixes {#v26.23-bug-fixes}

- Fixed `statement_timeout = 0` (which means "disabled" in PostgreSQL semantics)
  causing every `SELECT` and `EXPLAIN FILTER PUSHDOWN` to fail immediately with a
  spurious `StatementTimeout` error.
- Tightened default validation on headers in Self-Managed deployments.
- Enhanced session-based HTTP authentication.
- Fixed `SHOW CREATE TYPE` emitting the bare type name instead of the
  fully-qualified `database.schema.type` name, unlike every other `SHOW CREATE`
  variant.
- Fixed Self-Managed `orchestratord` `--enable-rbac False` silently inverting
  the value and enabling RBAC instead of disabling it.
- Fixed SQL Server source composite primary key columns being recorded in
  non-deterministic order, causing incorrect constraint definitions and
  non-deterministic behavior across `ALTER SOURCE` and re-purification.
- Fixed PostgreSQL source RLS policy validation producing false positives that
  blocked replication for users whose roles inherit BYPASSRLS through role
  membership.
- Fixed SQL Server source growing memory without bound during table snapshots due
  to a `RowArena` that was never cleared between rows.
- Fixed `SELECT` queries with both `LIMIT` and `OFFSET` processing all remaining
  rows instead of stopping after the limit was reached.
- Fixed SQL Server source opening one upstream connection per Timely worker
  instead of one total, multiplying SQL Server connections and
  `sp_cdc_cleanup_change_table` calls by the worker count.
- Fixed SQL Server source with PrivateLink connections only attempting the first
  resolved IP address instead of trying all available addresses.
- Fixed `regexp_replace` returning an invalid regular expression error instead of
  `NULL` when called with a `NULL` replacement column and a literal pattern that
  fails to compile.
- Fixed `pg_index.indnatts` counting columns of the indexed table instead of the
  index itself, and `pg_class.relnatts` always reporting `0` for index rows,
  improving compatibility with tools that introspect the PostgreSQL catalog.
- Fixed toggling `memory_limiter_interval` from `0s` to a non-zero value at
  runtime potentially triggering an immediate replica kill even when memory usage
  was well below the limit.
- Fixed Self-Managed Kubernetes deployments where setting both
  `cluster_topology_spread_soft = on` and `cluster_topology_spread_min_domains`
  caused all replica pod creation to fail with an admission error.

## v26.22.0
*Released to Materialize Cloud: 2026-04-30* <br>
*Released to Materialize Self-Managed: 2026-05-01* <br>

This release includes various improvements, including faster sink performance
with up to 50% lower memory usage, and bug fixes.

### Improvements {#v26.22-improvements}

#### Sink improvements {#v26.22-improvements-sink}

- **Faster sink performance with up to 50% lower memory usage**: Sink operations
  now process data more efficiently by walking arrangements directly via
  cursors, reducing memory overhead and improving throughput. For large sinks,
  we have seen memory usage reduced by up to 50%.
- **Iceberg sink support for interval and range types**: Iceberg sinks now
  support `interval` and `range` data types, expanding compatibility with
  complex data schemas.

#### MCP security improvements {#v26.22-improvements-mcp-security}

- **Enhanced MCP server security**: MCP server origin validation now uses CORS
  allowlists instead of self-comparison checks, preventing DNS rebinding
  attacks.
- **Stricter MCP search path security**: MCP developer endpoint now sets a tight
  `search_path` to prevent bypass attacks.

#### General improvements {#v26.22-improvements-general}

- Catalog synchronization now uses more efficient consolidation algorithms,
  reducing overhead for environments with many objects.

- Improved query optimization by pushing `COALESCE` operations into `CASE WHEN`
  expressions where beneficial.

### Bug Fixes {#v26.22-bug-fixes}

- Fixed Iceberg upsert sinks dropping delete operations when handling more than
  100,000 distinct keys.
- Fixed `EXPLAIN OPTIMIZED PLAN` failure after renaming materialized views,
  indexes, or continual tasks.
- Fixed Parquet map key handling to properly deduplicate keys and use the final
  value when duplicates exist.
- Fixed subquery handling to properly account for negative diffs in accumulation
  logic.
- Fixed PostgreSQL source compatibility by using only `pg_catalog.server_version_num` for version detection.
- Fixed PostgreSQL `format_type` output to properly quote the `"char"` type (OID
  18).
- Fixed an issue in the Console where the cursor would not appear in the SQL
  editor.
- Fixed incorrect results from `mz_dataflow_global_ids` view when multiple
  objects shared the same dataflow.
- Fixed interval conversion overflow in Arrow utilities when converting
  microseconds to nanoseconds.
- Fixed OpenTelemetry rate limiting filter that was incorrectly suppressing all
  events instead of just rate-limited ones.
- Fixed catalog leak when dropping replacement collections without applying
  them.
- Enhanced security by ensuring sensitive authentication data is properly
  cleared from memory after use.
- Enhanced security by ensuring TLS certificate data is properly zeroized when
  dropped.
- Improved SQL name escaping in catalog operations for better reliability.
- Removed unused `memory_request` field from replica allocation configuration.
- Added regression test for Kafka sink handling of negative accumulations.

## v26.20.2
*Released to Materialize Cloud: 2026-04-16* <br>
*Released to Materialize Self-Managed: 2026-04-17* <br>

This release introduces the built-in Developer MCP server, Console
improvements, and bug fixes.

### MCP Server for Developers

{{< public-preview />}}

Materialize environments now include a built-in Model Context Protocol (MCP)
[Developer endpoint
(`/api/mcp/developer`)](/developer-tools/mcp-server/mcp-developer/). Connecting an
MCP-compatible coding agent (such as Claude Code, Claude Desktop, or Cursor) to
this endpoint lets you ask natural language questions about your environment.

For example, you could ask *why is my materialized view stale?* or *how much memory is my cluster using?*. You'll receive a diagnosis and recommendations on how to fix isssues.

For more information, refer to:
- [Integrations: MCP Server for
  Developers](/developer-tools/mcp-server/mcp-developer/)

### Improvements {#v26-20-improvements}
- **Better Console schema navigation**: The schema dropdown in the SQL Shell now
  prioritizes schemas from the current database, making it easier to find
  relevant schemas.

### Bug Fixes {#v26-20-bug-fixes}
- Fixed Console RBAC users tab that was displaying incorrectly for cloud users
  due to null `rolcanlogin` values.
- Fixed builtin dependency ordering issue that could cause system catalog
  inconsistencies.

## v26.19.0
*Released to Materialize Cloud: 2026-04-09* <br>
*Released to Materialize Self-Managed: 2026-04-10* <br>

This release introduces append mode for [Iceberg sinks](/sql/create-sink/iceberg/),
and bug fixes.

### Iceberg sink append mode

When an [Iceberg sink](/sql/create-sink/iceberg/) is created in append
mode, all changes are written as data rows — no Iceberg delete files are
produced. This is especially useful if you're sinking data from a materialized
view with temporal filters, and you don't want data to be deleted from your Iceberg table as it ages out.

```mzsql
CREATE SINK events_log_iceberg
  IN CLUSTER analytics_cluster
  FROM user_events
  INTO ICEBERG CATALOG CONNECTION iceberg_catalog_connection (
    NAMESPACE = 'events',
    TABLE = 'user_events_log'
  )
  USING AWS CONNECTION aws_connection
  MODE APPEND
  WITH (COMMIT INTERVAL = '5m');
```

For more information, refer to:
- [Guide: Apache Iceberg sink](/export-data/iceberg/)
- [Reference: `CREATE SINK ICEBERG`](/sql/create-sink/iceberg/)

### Bug Fixes {#v26.19-bug-fixes}

- Fixed identifier display in system catalog tables `mz_kafka_source_tables`,
  `mz_mysql_source_tables`, and `mz_postgres_source_tables` to show raw values
  without SQL quoting (e.g., `my-kafka-topic` instead of `"my-kafka-topic"`).

## v26.18.0
*Released to Materialize Cloud: 2026-04-02* <br>
*Released to Materialize Self-Managed: 2026-04-03* <br>

This release includes various improvements and bug fixes.

### Improvements {#v26.18-improvements}

- **Improved Console reconnect behavior**. The Console shell now reconnects
  more reliably, with toast notifications that no longer stack.

- **Expanded `COPY FROM` data type support**. [`COPY FROM` parquet
  files](/sql/copy-from/#parquet-formatting) now supports `map` and `interval`
  data types.

- **Improved query performance on wide tables**. Queries on tables with many
  columns now execute faster.

### Bug Fixes {#v26.18-bug-fixes}

- Fixed SSL certificate loading to properly handle all certificates in PEM
  bundles instead of only the first one.
- Fixed materialized view sinks getting stuck when instantiated with output
  shards whose initial frontier is less than the dataflow as-of.
- Fixed panic when dropping computed tables with active `SUBSCRIBE` operations.
- Fixed `EXPLAIN ANALYZE` not working correctly due to quoting issues in
  `mz_mappable_objects`.

## v26.17.1
*Released to Materialize Self-Managed: 2026-03-27* <br>

This release includes a bug fix.

### Bug Fixes {#v26.17.1-bug-fixes}

- Fixed Iceberg sinks failing to write unsigned integer types (UInt8,
  UInt16, UInt32, UInt64) by mapping them to Iceberg-compatible signed
  types.

## v26.17.0
*Released to Materialize Cloud: 2026-03-26* <br>
*Released to Materialize Self-Managed: 2026-03-27* <br>

This release includes performance improvements and bug fixes.

### Improvements {#v26.17-improvements}

- **10% improved transactional DDL performance**: We've eliminated an O(n^2) operation. DDL transactions (such as creating multiple tables from a source in a single transaction) now execute faster.
- **Reduced catalog server load during blue/green deploys**: The dbt-materialize adapter now uses a single batched query instead of
  per-cluster sequential polling. This is especially useful when creating a large number of objects.

### Bug Fixes {#v26.17-bug-fixes}

- Fixed a correctness bug where LEFT JOIN, RIGHT JOIN, and FULL JOIN with an
  empty relation produced incorrect results (empty instead of NULLs) due to
  join identity elision.
- Fixed Kafka sinks incorrectly writing negative Avro timestamps (pre-epoch
  dates) by treating the timestamp microseconds as unsigned instead of signed.
- Fixed Avro fixed-decimal encoding not left-padding unscaled bytes to the
  schema's fixed size, which could cause `UnexpectedEof` errors or data
  corruption in downstream consumers.
- Fixed a race condition in persist where a batch could be selected before
  obtaining a lease, potentially causing unexpected read-time halts.
- Fixed PROXY protocol v2 header parsing failing when headers arrived across
  multiple TCP segments, which could corrupt subsequent HTTP parsing between
  balancerd and environmentd.
- Fixed the Fivetran destination connector logging `app_password` in plaintext
  in connection logs.
- Fixed queries with expensive functions in subqueries (e.g., `UNION ALL`,
  `EXISTS`, scalar subqueries) being incorrectly routed to `mz_catalog_server`
  instead of the user's cluster.
- Fixed webhook secret cache not invalidating when secrets are changed,
  requiring a restart to pick up new secret values.
- Fixed orchestratord image reference parsing treating registry ports (e.g.,
  `gcr.io:443/...`) and digest separators (`@sha256:...`) as image tags,
  producing invalid references for Self-Managed deployments.
- Fixed optimizer feature flags being auto-enabled during item parsing, which
  rendered plan caching ineffective.
- Fixed `mz_catalog_raw` not being consistently readable under strict
  serializable isolation by keeping the catalog shard's frontier up-to-date
  with the oracle read timestamp.
- Fixed a security vulnerability in the `lz4_flex` dependency
  (RUSTSEC-2026-0041).
- Fixed a bad assertion in oneshot source storage worker reconciliation that
  could cause panics.
- Fixed hydration check errors during 0dt upgrades for replica-targeted
  collections, where non-target replicas would report `CollectionMissing`
  errors.
- Fixed SQL Server source `Transaction::drop` not sending ROLLBACK, leaving
  the SQL Server session in an open transaction after drop.
- Fixed a panic in authentication when receiving a proof of unexpected length.
- Fixed an issue causing console session variables to be lost after a reconnect.

## v26.16.0
*Released to Materialize Cloud: 2026-03-19* <br>
*Released to Materialize Self-Managed: 2026-03-20* <br>

This release adds support for copying Parquet files from object storage, performance improvements, and bug fixes.

### `COPY FROM` Parquet files in object storage

`COPY FROM` now supports bulk importing data from Parquet files stored in Amazon
S3 and any S3-compatible object storage service, such as Google Cloud Storage,
Cloudflare R2, or MinIO. You can import Parquet files using an AWS connection or
a presigned URL.

```mzsql
COPY INTO my_table
FROM 's3://my_bucket/my_data.parquet'
(FORMAT PARQUET, AWS CONNECTION = my_aws_conn);
```

For more information, refer to:
- [Syntax: COPY FROM](/sql/copy-from/)
- [Syntax: CREATE CONNECTION (S3-compatible)](/sql/create-connection/#s3-compatible-object-storage)

### Improvements {#v26.16-improvements}

- **Improved [`AS OF`](/sql/subscribe/#as-of) error messages**: Error messages
  for `AS OF` queries now use user-facing terminology (e.g., "Indexed
  input", "Storage inputs") instead of internal names.
- **Streamed [WebSocket](/serve-results/websocket-api/) query results**:
  WebSocket query results are now streamed directly instead of buffered,
  reducing memory usage for large result sets.

### Bug Fixes {#v26.16-bug-fixes}

- Fixed an RBAC security bypass that allowed a non-superuser with
  `CREATEROLE` privilege to strip superuser status from any role via
  `ALTER ROLE ... NOSUPERUSER`.
- Fixed indexes on older versions of altered tables or replaced
  materialized views being lost during environment bootstrap, which
  could cause panics.
- Fixed pgwire encoding errors leaving partial messages in the connection
  buffer, which caused clients to see "lost synchronization" errors
  instead of proper error messages.
- Fixed unbounded queue growth in storage since-downgrade processing that
  could lead to out-of-memory conditions in environments with many
  storage collections.
- Fixed a correctness bug when parsing large Avro fixed-size decimals
  from Kafka sources, where values were returned as raw bytes instead of
  decoded decimal numbers.
- Fixed subqueries being incorrectly allowed in the `SET` clause of
  `UPDATE` statements.
- Fixed `COPY FROM S3` requiring manual column specification for tables
  with `NOT NULL` columns by removing a redundant non-null check during
  planning.
- Fixed a correctness issue with `COPY FROM STDIN` when using headers.
- Fixed column name deduplication bug in `COPY TO` / Parquet writer that
  could produce duplicate column names.
- Fixed `RETAIN HISTORY` value being ignored for webhook tables.
- Fixed `DROP OWNED BY` and `REASSIGN OWNED BY` not including network
  policies, which could block `DROP ROLE` for roles that own network
  policies.
- Fixed false positive wallclock lag reporting (showing ~56 years of lag)
  during replica startup for compute introspection indexes.

## v26.15.0
*Released to Materialize Cloud: 2026-03-12* <br>
*Released to Materialize Self-Managed: 2026-03-13* <br>

This release includes various improvements and bug fixes.

### Improvements {#v26.15-improvements}

- **Improved memory efficiency for joins on `varchar` and `text` columns**:
  Previously, joining on these columns required creating a new arrangement,
  effectively doubling memory usage. Materialize can now reuse existing
  arrangements on these columns. We've seen memory improvements by as much as 25%
  in some cases involving `varchar` indexes.
- Added support for setting `cpu_request` independently of `cpu_limit`
  in cluster replica sizes for Self-Managed deployments.
- Renamed the **Org ID** label to **Environment ID** in the Console Shell
  to disambiguate organization IDs from environment IDs, which was
  causing confusion for Self-Managed deployments.

### Bug Fixes {#v26.15-bug-fixes}

- Fixed unmaterializable functions (e.g., `now()`) being allowed in
  `AS OF` queries, which could return incorrect results.
- Fixed Kafka sink creation failing with an authorization error when the
  progress topic already exists, which affected workflows where topics
  are pre-created by a superuser.
- Fixed a panic when running `COPY FROM STDIN` concurrently with table
  drops.
- Fixed unbounded command queue buildup in internal storage writer tasks
  that could lead to out-of-memory conditions when environments have a
  large number of indexes.
- Fixed the Role Filters display in dark mode in the Console.
- Fixed an incorrect join condition in the Console cluster list that
  could cause incorrect cluster information to be displayed.

## v26.14.1
*Released to Materialize Cloud: 2026-03-05* <br>
*Released to Materialize Self-Managed: 2026-03-06* <br>

This release introduces `COPY FROM` support for CSVs in object storage, source versioning for SQL Server sources, and performance improvements to DDL.

### `COPY FROM` CSVs in object storage

`COPY FROM` now supports bulk importing data directly from Amazon S3 and any
S3-compatible object storage service, such as Google Cloud Storage, Cloudflare
R2, or MinIO. You can import CSV files using an AWS connection or a presigned
URL.

```mzsql
COPY INTO my_table
FROM 's3://my_bucket/my_data.csv'
(FORMAT CSV, AWS CONNECTION = my_aws_conn);
```

For more information, refer to:
- [Syntax: COPY FROM](/sql/copy-from/)
- [Syntax: CREATE CONNECTION (S3-compatible)](/sql/create-connection/#s3-compatible-object-storage)

### SQL Server: Source versioning

{{< private-preview />}}

For SQL Server sources, we've introduced new syntax
for [`CREATE SOURCE`](/sql/create-source/sql-server-v2/) and [`CREATE
TABLE`](/sql/create-table/). This allows you to better handle schema changes
in your source SQL Server tables.

{{< note >}}
- Changing column types is currently unsupported.
{{< /note >}}

For more information, refer to:
- [Guide: Handling upstream schema changes with zero
  downtime](/ingest-data/sql-server/source-versioning/)
- [Syntax: `CREATE SOURCE`](/sql/create-source/sql-server-v2/)
- [Syntax: `CREATE TABLE`](/sql/create-table/)

### Improvements {#v26.14-improvements}

- **Faster DDL at scale**: We've improved DDL (e.g., `CREATE VIEW`, `CREATE INDEX`, `DROP`) latency by 37-55% for environments with many objects by making the internal catalog state a persistent data structure with structural sharing.
- **Faster Iceberg sink commits**: We've improved Iceberg sink commit performance by disabling the duplicate check for RowDelta actions, which was causing significant commit time overhead.
- **Up to 28x faster `COPY FROM STDIN`**: We've improved `COPY FROM STDIN` performance by parallelizing ingestion and using constant memory.

### Bug Fixes {#v26.14-bug-fixes}

- Fixed the jsonb contains operator (`?`) to correctly return NULL when
  the left operand is NULL, matching PostgreSQL behavior.
- Internal optimization that reduces resource usage of the catalog server; this can
  reduce resource consumption on restart when indexes are added.
- Fixed a panic when using `COPY FROM` with invalid range values (e.g.,
  `[7,3)` where lower bound exceeds upper bound), now returning a
  proper error message.
- Fixed incorrect replication lag display in the Console during
  PostgreSQL source snapshots, where `offset_committed` was incorrectly
  reported as zero until the snapshot completed.
- Fixed a panic when dropping materialized views that had active
  subscribes depending on older GlobalIds.
- Fixed dataflows being incorrectly re-planned after an environmentd
  restart due to missing per-cluster optimizer feature overrides.
- Fixed query formatting for SQL Server and MySQL sources.

## v26.13.0
*Released to Materialize Cloud: 2026-02-26* <br>
*Released to Materialize Self-Managed: 2026-02-27* <br>

This release includes the release of our Iceberg Sink, performance improvements to `SUBSCRIBE`, and bugfixes.

### Iceberg Sink
{{< public-preview />}}
Iceberg sinks provide exactly once delivery of updates from Materialize into [Apache
Iceberg](https://iceberg.apache.org/) tables hosted on [Amazon S3
Tables](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables.html).
As data changes in Materialize, the corresponding Iceberg tables are
automatically kept up to date. You can sink data from a materialized view, a
source, or a table.

```mzsql
CREATE SINK my_iceberg_sink
  IN CLUSTER sink_cluster
  FROM materialized_view_mv1
  INTO ICEBERG CATALOG CONNECTION iceberg_catalog_connection (
    NAMESPACE = 'my_iceberg_namespace',
    TABLE = 'mv1'
  )
  USING AWS CONNECTION aws_connection
  KEY (row_id)
  MODE UPSERT
  WITH (COMMIT INTERVAL = '60s');
```

For more information, refer to:
- [Guide: How to export results from Materialize to Apache Iceberg Tables](/export-data/iceberg)
- [Blog: Making Iceberg work for Operational Data](https://materialize.com/blog/making-iceberg-work-for-operational-data/)
- [Syntax: CREATE SINK... INTO ICEBERG ](/sql/create-sink/iceberg)

### Improvements {#v26.13-improvements}
- **Improved `SUBSCRIBE` Performance**: We've optimized `SUBSCRIBE` to skip initial snapshots in more cases. This can speed up `SUBSCRIBE` start times.
- **Improved compatibility with external tools**: We've added `strpos` as a
  synonym for the `position` function, improving compatibility with tools such
  as PowerBI.
- **Improved database concurrency**: We've reduced contention when a single
  collection experiences a high volume of updates.

### Bug Fixes {#v26.13-bug-fixes}
- Fixed a panic when constructing multi-dimensional arrays with null values,
  now treating null elements as zero-dimensional arrays consistent with
  PostgreSQL behavior.
- Fixed a bug where dropping a replacement materialized view (instead of
  applying the replacement) could seal the target materialized view for all
  times after an environmentd restart.
- Fixed a bug where `Int2Vector` to `Array` casting did not correctly handle
  element type conversions, potentially causing incorrect results or errors.
- Fixed the Self-Managed bug in the memory-based calculation of replica size
  credits, which was incorrectly multiplying by the number of workers instead of
  using the correct per-process memory limit.
- Fixed an overflow display issue on the roles page in the console.
- Fixed SSO connection configuration pages in the console, which did not load properly due to missing content security policy entries.

## v26.12.0
*Released to Materialize Cloud: 2026-02-19* <br>
*Released to Materialize Self-Managed: 2026-02-20* <br>

This release introduces our Roles and Users page, performance improvements, and bugfixes.

### Role Management
The new Roles and Users page on the Materialize Console allows organization administrators to create roles, grant privileges, and assign roles to users. You can also track the hierarchy of roles using the graph view.

![Create Role experience](/images/releases/v2612_create_role.png)

![Graph View experience](/images/releases/v2612_graph_view.png)

You can navigate to the Roles and Users page directly from the Materialize console. If you're on Materialize Self-Managed, upgrade to v26.12 first. If you're on Materialize Cloud, you can go directly to https://console.materialize.com/roles to reach the page.

### Improvements {#v26.12-improvements}
- **Updated default resource requirements** (<red>*Materialize Self-Managed only*</red>): We've updated the Materialize Self-Managed Helm charts to ensure correct operation on Kind clusters
- **Improved console query history performance**: We've optimized RBAC queries to use OIDs instead of names, resulting in 2-3x faster page execution.

### Bug Fixes {#v26.12-bug-fixes}
- Fixed a panic when using unsupported types (e.g., float) with range
  expressions, now returning a proper error message instead of an internal error.
- Fixed a panic when using empty `int2vector` values, which could cause internal
  errors during query optimization or execution.
- Fixed internal errors that could occur during query optimization due to type
  checking mismatches in `ColumnKnowledge` and related transforms, adding
  fallback handling to prevent crashes.
- Fixed compatibility with older Amazon Aurora PostgreSQL versions when using
  parallel snapshots, by using `SELECT current_setting()` instead of `SHOW` for
  version retrieval.
- Fixed version comparison in the Materialize Kubernetes operator to correctly
  follow semver precedence rules, no longer rejecting upgrades that differ only in build metadata.

## v26.11.0
*Released to Materialize Cloud: 2026-02-19* <br>
*Released to Materialize Self-Managed: 2026-02-13* <br>

This release includes improvements to Avro Schema references, `EXPLAIN` commands, and bug fixes.

### Improvements {#v26.11-improvements}
- **Avro Schema References**: Sources can now use avro schemas which reference
  other schemas when using Confluent Schema Registry.
- **`EXPLAIN` improvements**: `EXPLAIN` now allows you to inspect the query plan
  for `SUBSCRIBE` statements. It also fully qualifies index names if there are
  identically-named indexes across different schemas.
- **More efficient dbt-adapter**: We've added indexes on `mz_hydration_statuses` and `mz_materialization_lag`.
  This should speed up "deployment ready" queries made by our dbt-adapter.

### Bug Fixes {#v26.11-bug-fixes}
- Fixed a bug where `IS DISTINCT FROM` could fail typechecking in certain cases
  involving different data types, causing query errors.
- Improved the error message when `INSERT INTO ... SELECT` transitively
  references a source.

## v26.10.1
*Released to Materialize Cloud: 2026-02-05* <br>
*Released to Materialize Self-Managed: 2026-02-06* <br>

This release introduces Replacement Materialized Views, performance improvements,
and bugfixes.

### Replacement Materialized Views
{{< public-preview />}}
Replacement materialized views allow you to modify the definition of an existing materialized view, while preserving all downstream dependencies. Materialize is able to replace a materialized view in place, by calculating the *diff* between the original and the replacement. Once applied, the *diff* flows downstream to all dependent objects.

For more information, refer to:
- [Guide: Replace Materialized Views](/transform-data/updating-materialized-views/replace-materialized-view)
- [Syntax: CREATE REPLACEMENT MATERIALIZED VIEW](/sql/create-materialized-view)
- [Syntax: ALTER MATERIALIZED VIEW](/sql/alter-materialized-view)

### Improvements {#v26.10-improvements}
- **Improved hydration times for PostgreSQL sources**: PostgreSQL sources now perform parallel snapshots. This should improve initial hydration times, especially for large tables.

### Bug Fixes {#v26.10-bug-fixes}
- Fixed an issue where floating-point values like `-0.0` and `+0.0` could be
  treated as different values in equality comparisons but the same in ordering,
  causing incorrect results in operations like `DISTINCT`.
- Fixed an issue where certain SQL keywords required incorrect quoting in
  expressions.
- Fixed the `ORDER BY` clause in `EXPLAIN ANALYZE MEMORY` to correctly sort by
  memory usage instead of by the text representation.
- Fixed a bug where the optimizer could mishandle nullability inside record
  types.
- Fixed an issue where the `mz_roles` system table could produce invalid
  retractions when certain system variables were changed.
- *Console*: Fixed SQL injection vulnerability in identifier quoting where only
  the first quote character was being escaped.

## v26.9.0
*Released to Materialize Cloud: 2026-01-29* <br>
*Released to Materialize Self-Managed: 2026-01-30* <br>

v26.9 includes significant performance improvements to QPS & query latency.

### Improvements {#v26.9-improvements}
- **Up to 2.5x increased QPS**: <a name="v26.9-qps"></a>We've significantly optimized how `SELECT` statements are processed; they are now processed outside the main thread. In our tests, this change increased QPS by as much as 2.5x.
![Chart of QPS before/after](/images/releases/v2609_qps.png)
- **Significant reduction in query latency**: <a
  name="v26.9-latency-reduction"></a>Moving `SELECT` statements off the main
  thread has significantly reduced latency. p99 has reduced by up to 50% for
some workloads. ![Chart of latency
before/after](/images/releases/v2609_latency.png)
- **Dynamically configure system parameters using a ConfigMap** (<red>*Materialize Self-Managed only*</red>): <a name="v26.9-sm-configmap"></a>You can now use a ConfigMap to dynamically update system parameters at runtime. In many cases, this means you don't need to restart Materialize for new system parameters to take effect. You can also specify system parameters which survive restarts and upgrades. Refer to our [documentation on configuring system parameters](/self-managed-deployments/configuration-system-parameters/#configure-system-parameters-via-configmap).
- Added `ABORT` as a PostgreSQL-compatible alias for the `ROLLBACK` transaction command, to improve compatibility with GraphQL engines like Hasura

### Bug Fixes {#v26.9-bug-fixes}
- Fixed an issue causing new generations to be promoted prematurely when using the `WaitUntilReady` upgrade strategy (<red>*Materialize Self-Managed only*</red>)
- Fixed a race condition in source reclock that could cause panics when the `as_of` timestamp was newer than the cached upper bound.
- Improved error messages when the load balancer cannot connect to the upstream environment server

## v26.8.0
*Released to Materialize Cloud: 2026-01-22* <br>
*Released to Materialize Self-Managed: 2026-01-23* <br>

v26.8 includes a new notice in the Console to help catch common SQL mistakes,
Protobuf compatibility improvements, and performance optimizations for view
creation.

### Improvements {#v26.8-improvements}
- Added a Console notice when users write `= NULL`, `!= NULL`, or `<>
  NULL` in SQL expressions instead of `IS NULL` or `IS NOT NULL`. Comparisons
  using `=`, `!=`, or `<>` with `NULL` always evaluate to `NULL`.
- Protobuf schemas that import well-known types (such as `google.protobuf.Timestamp` or `google.protobuf.Duration`) now work automatically when using a Confluent Schema Registry connection.
- Improved performance of view creation by caching optimized expressions, resulting in approximately 2x faster view creation in some scenarios.

## v26.7.0
*Released to Materialize Self-Managed: 2026-01-16* <br>
*Released to Materialize Cloud: 2026-01-17* <br>

v26.7 improves compatibility with go-jet and includes bug fixes.

### Improvements {#v26.7-improvements}

- **Improved compatibility with go-jet**: We've added the `attndims` column to `pg_attribute`. We've also fixed `pg_type.typelem` to correctly report element types for named list types.
- **Pretty print SQL in the console**: We've made it easier to read the definitions for views and materialized views in the console.

### Bug Fixes {#v26.7-bug-fixes}
- Fixed an issue where type error messages could inadvertently expose constant values from queries.
- The console reconnects more gracefully if the connection to the backend is interrupted

## v26.6.0
*Released to Materialize Cloud: 2026-01-08*<br>
*Released to Materialize Self-Managed: 2026-01-09*<br>

v26.6.0 includes bug fixes for Kafka sinks and Self-Managed deployments.

### Bug Fixes {#v26.6-bug-fixes}
- Fixed an issue where console and balancer deployments could fail to upgrade to the correct version during Self-Managed environment upgrades.
- Fixed an issue where `ALTER SINK ... SET FROM` on Kafka sinks could incorrectly restart in snapshot mode even when the sink had already made progress, causing unnecessary resource consumption and potential out-of-memory errors.

## v26.5.1
*Released to Materialize Self-Managed: 2025-12-23* <br>
*Released to Materialize Cloud: 2026-01-08* <br>

v26.5.1 enhances our SQL Server source, improves performance, and strengthens Materialize Self-Managed reliability.

### Improvements {#v26.5-improvements}
- **VARCHAR(MAX) and NVARCHAR(MAX) support for SQL Server**: The Materialize SQL Server source now supports `varchar(max)` and `nvarchar(max)` data types.
- **Faster authentication for connection poolers**: We've added an index to the `pg_authid` system catalog. This should significantly improve the performance of default authentication queries made by connection poolers like pgbouncer.
- **Faster Kafka sink startup**: We've updated the default Kafka progress topic configuration to reduce the amount of progress data processed when creating new [Kafka sinks](/export-data/kafka/).
- **dbt strict mode**: We've introduced `strict_mode` to dbt-materialize, our dbt adapter. `strict_mode` enforces production-ready isolation rules and improves cluster health monitoring. It does so by validating source idempotency, schema isolation, cluster isolation and index restrictions.
- **SQL Server Always On HA failover support** (<red>*Materialize Self-Managed only*</red>): Materialize Self-Managed now offers better support for handling failovers, without downtime, in SQL Server Always On sources. [Contact our support team](https://materialize.com/support/) to enable this in your environment.
- **Auto-repair accidental changes** (<red>*Materialize Self-Managed only*</red>): Improvements to the controller logic allow Materialize to auto-repair changes such as deleting a StatefulSet. This means that your production setups should be more robust in the face of accidental changes.
- **Track deployment status after upgrades** (<red>*Materialize Self-Managed only*</red>): The Materialize custom resource now displays both active and desired `environmentd` versions. This makes it easier to track deployment status after upgrades.

### Bug fixes {#v26.5-bug-fixes}
- Added additional checks to string functions (`replace`, `translate`, etc.) to help prevent out-of-memory errors from inflationary string operations.
- Fixed an issue which could cause panics during connection drops; this means improved stability when clients disconnect.
- Fixed an issue where disabling console or balancers would fail if they were already running.
- Fixed an issue where balancerd failed to upgrade and remained stuck on its pre-upgrade version.

## v26.4.0

*Released to Materialize Self-Managed: 2025-12-17* <br>
*Released to Materialize Cloud: 2025-12-18*

v26.4.0 introduces several performance improvements and bugfixes.

### Improvements {#v26.4-improvements}
- **Over 2x higher connections per second (CPS)**: We've optimized how Materialize handles inbound connection requests. In our tests, we've observed 2x - 4x improvements to the rate at which new client connections can be established. This is especially beneficial when spinning up new environments, warming up connection pools, or scaling client instances.
- **Up to 3x faster hydration times for large PostgreSQL tables**: We've reduced the overhead incurred by communication between multiple *workers* on a large cluster. We've observed up to 3x throughput improvement when ingesting 1 TB PostgreSQL tables on large clusters.
- **More efficient source ingestion batching**: Sources now batch writes more effectively. This can result in improved freshness and lower resource utilization, especially when a source is doing a large number of writes.
- **CloudSQL HA failover support** (<red>*Materialize Self-Managed only*</red>): Materialize Self-Managed now offers better support for handling failovers in CloudSQL HA sources, without downtime. [Contact our support team](https://materialize.com/support/) to enable this in your environment.
- **Manual Promotion** (<red>*Materialize Self-Managed only*</red>): [Rollout strategies](/self-managed-deployments/upgrading/#rollout-strategies) allow you control how Materialize transitions from the current generation to a new generation during an upgrade. We've added a new rollout strategy called `ManuallyPromote` which allows you to choose when to promote the new generation. This means that you can minimize the impact of potential downtime.

### Bug Fixes {#v26.4-bug-fixes}
- Fixed timestamp determination logic to handle empty read holds correctly.
- Fixed lazy creation of temporary schemas to prevent schema-related errors.
- Reduced SCRAM iterations in scalability framework and fixed fallback image configuration.

## v26.3.0

*Released to Materialize Cloud & Materialize Self-Managed: 2025-12-12*<br>

### Improvements {#v26.3-improvements}
- For Self-Managed: added version upgrade window validation, to prevent skipping required intermediate versions during upgrades.
- Improved activity log throttling to apply across all statement executions, not just initial prepared statement execution, providing more consistent logging behavior.

### Bug Fixes {#v26.3-bug-fixes}
- Fixed validation for replica sizes to prevent configurations with zero scale or workers, which previously caused division-by-zero errors and panics.
- Fixed frontend `SELECT` sequencing to gracefully handle collections that are dropped during real-time recent timestamp determination.

## v26.2.0

*Released Cloud: 2025-12-05*<br>
*Released Self-Managed: 2025-12-09*

This release focuses primarily on bug fixes.

### Bug fixes {#v26.2-bug-fixes}
- **Catalog updates**: Fixed a bug where catalog item version updates were incorrectly ignored when the `create_sql` didn't change, which could cause version updates to not be applied properly.

- **Console division by zero**: Fixed a division by zero error in the console, specifically when viewing `mz_console_cluster_utilization_overview`.

- **ALTER SINK improvements**: Fixed `ALTER SINK ... SET FROM` to prevent panics in certain situations.

- **Improved rollout handling**: Fixed an issue where rollouts could leave a pod at their previous configuration.

- **Dependency drop handling**: Fixed panics that could occur when dependencies are dropped during a SELECT or COPY TO. These operations now gracefully return a `ConcurrentDependencyDrop` error.


## v26.1.0
*Released Self-Managed: 2025-11-26*

v26.1.0 introduces `EXPLAIN ANALYZE CLUSTER`, console bugfixes, and improvements for SQL Server support, including the ability to create a SQL Server Source via the Console.

### `EXPLAIN ANALYZE CLUSTER`
The [`EXPLAIN ANALYZE`](/sql/explain-analyze/) statement helps analyze how objects, namely indexes or materialized views, are running. We've introduced a variation of this statement, `EXPLAIN ANALYZE CLUSTER`, which presents a summary of every object running on your current cluster.

You can use this statement to understand the CPU time spent and memory consumed per object on a given cluster. You can also reveal whether an object has skewed operators, where work isn't evenly distributed among workers.

For example, to get a report on memory, you can run `EXPLAIN ANALYZE CLUSTER MEMORY`, and you'll receive an output similar to the table below:
| object                                  | global_id | total_memory | total_records |
| --------------------------------------- | --------- | ------------ | ------------- |
| materialize.public.idx_top_buyers       | u85496    | 2086 bytes   | 25            |
| materialize.public.idx_sales_by_product | u85492    | 1909 kB      | 148607        |
| materialize.public.idx_top_buyers       | u85495    | 1332 kB      | 77133         |

To understand worker skew, you can run `EXPLAIN ANALYZE CLUSTER CPU WITH SKEW`, and you'll receive an output similar the table below:
| object                                  | global_id | worker_id | max_operator_cpu_ratio | worker_elapsed  | avg_elapsed     | total_elapsed   |
| --------------------------------------- | --------- | --------- | ---------------------- | --------------- | --------------- | --------------- |
| materialize.public.idx_sales_by_product | u85492    | 0         | 1.18                   | 00:00:00.094447 | 00:00:00.079829 | 00:00:00.159659 |
| materialize.public.idx_top_buyers       | u85495    | 0         | 1.15                   | 00:00:01.371221 | 00:00:01.363659 | 00:00:02.727319 |
| materialize.public.idx_top_buyers       | u85495    | 1         | 1.03                   | 00:00:01.356098 | 00:00:01.363659 | 00:00:02.727319 |
| materialize.public.idx_top_buyers       | u85496    | 1         | 1.01                   | 00:00:00.021163 | 00:00:00.021048 | 00:00:00.042096 |
| materialize.public.idx_top_buyers       | u85496    | 0         | 0.99                   | 00:00:00.020932 | 00:00:00.021048 | 00:00:00.042096 |
| materialize.public.idx_sales_by_product | u85492    | 1         | 0.82                   | 00:00:00.065211 | 00:00:00.079829 | 00:00:00.159659 |

### Improved SQL Server support

Materialize v26.1.0 includes improved support for SQLServer, including the ability to create a SQLServer Source via the console.

### Upgrade notes for v26.1.0

{{% include-headless "/headless/self-managed-deployments/upgrade-notes/v26.1"
%}}

## Self-Managed v26.0.0

*Released: 2025-11-18*

### Swap support

Starting in v26.0.0, Self-Managed Materialize enables swap by default. Swap
allows for infrequently accessed data to be moved from memory to disk. Enabling
swap reduces the memory required to operate Materialize and improves cost
efficiency.

To facilitate upgrades from v25.2, Self-Managed Materialize added new labels to
the node selectors for `clusterd` pods. To upgrade, you must prepare your nodes
by adding the required labels. For detailed instructions, see [Prepare for swap
and upgrade to v26.0](/self-managed-deployments/appendix/upgrade-to-swap/).

### SASL/SCRAM-SHA-256 support

Starting in v26.0.0, Self-Managed Materialize supports SASL/SCRAM-SHA-256
authentication for PostgreSQL wire protocol connections. For more information,
see [Authentication](/security/self-managed/authentication/).

When SASL authentication is enabled:

- **PostgreSQL connections** (e.g., `psql`, client libraries, [connection
  poolers](/serve-results/connection-pooling/)) use SCRAM-SHA-256 authentication
- **HTTP/Web Console connections** use standard password authentication

This hybrid approach provides maximum security for SQL connections while maintaining
compatibility with web-based tools.

### License Key

Starting in v26.0.0, Self-Managed Materialize requires a license key.

{{< yaml-table data="self_managed/license_key" >}}

For new deployments, you configure your license key in the Kubernetes Secret
resource during the installation process. For details, see the [installation
guides](/self-managed-deployments/installation/). For existing deployments, you can configure your
license key via:

```bash
kubectl -n materialize-environment patch secret materialize-backend -p '{"stringData":{"license_key":"<your license key goes here>"}}' --type=merge
```

### PostgreSQL: Source versioning

{{< private-preview />}}

For PostgreSQL sources, starting in v26.0.0, Materialize introduces new syntax
for [`CREATE SOURCE`](/sql/create-source/postgres-v2/) and [`CREATE
TABLE`](/sql/create-table/) to allow better handle DDL changes to the upstream
PostgreSQL tables.

{{< note >}}
- This feature is currently supported for PostgreSQL sources, with
additional source types coming soon.

- Changing column types is currently unsupported.
{{< /note >}}

{{% include-example file="examples/create_source/example_postgres_source"
 example="syntax" %}}

{{% include-example file="examples/create_table/example_postgres_table"
 example="syntax" %}}

For more information, see:
- [Guide: Handling upstream schema changes with zero
  downtime](/ingest-data/postgres/source-versioning/)
- [`CREATE SOURCE`](/sql/create-source/postgres-v2/)
- [`CREATE TABLE`](/sql/create-table/)

### Deprecation

The `inPlaceRollout` setting has been deprecated and will be ignored. Instead,
use the new setting `rolloutStrategy` to specify either:

- `WaitUntilReady` (*Default*)
- `ImmediatelyPromoteCausingDowntime`

For more information, see [`rolloutStrategy`](/self-managed-deployments/upgrading/#rollout-strategies).

### Terraform helpers

The following sample Terraform modules are available for deploying Materialize:

{{< yaml-table data="self_managed/terraform_list" >}}

#### Upgrade notes for v26.0.0

{{% include-headless "/headless/self-managed-deployments/upgrade-notes/v26.0" %}}

See also [Version-specific upgrade
notes](/self-managed-deployments/upgrading/version-notes/).


## See also

- [Release Schedule](/releases/schedule/)
