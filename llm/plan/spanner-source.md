# Spanner source: implementation plan

Status: in progress. See Implementation status.

Temporary plan. Add it in the first PR of the stack and remove it in the last.

## Goal

A native source that ingests Google Cloud Spanner tables through a change stream.

```sql
CREATE CONNECTION gcp TO GCP (WORKLOAD IDENTITY PROVIDER = 'projects/.../providers/mz');
CREATE CONNECTION spanner TO SPANNER (
    GCP CONNECTION gcp, PROJECT 'p', INSTANCE 'i', DATABASE 'd'
);
CREATE SOURCE s FROM SPANNER CONNECTION spanner (CHANGE STREAM 'mz_stream');
CREATE TABLE orders FROM SOURCE s (REFERENCE orders);
```

Done means:

- Exact results. Each table equals the upstream table at every readable timestamp.
- Cross-table transactions. All changes of one Spanner transaction, across tables and
  change stream partitions, become visible at the same Materialize timestamp.
- Snapshot plus streaming with no user-run backfill.
- Restart from the committed frontier with no state outside the remap shard.
- Both Spanner dialects. GoogleSQL first, PostgreSQL second.

## Decisions

1. **Native source or a source SDK.** Decided 2026-12-11: native. All Spanner logic goes
   in one util crate.
2. **Feature flag default.** Decided 2026-12-11: `enable_spanner_source` defaults to off
   during development. It gates the connection and the source. Turning it on in production
   is a separate product decision.
3. **Source tables only.** Decided 2026-12-11: no legacy subsource syntax (`FOR ALL TABLES`,
   `CREATE SUBSOURCE`).
4. **Require `value_capture_type = 'NEW_ROW_AND_OLD_VALUES'`.** Decided 2026-12-11: required.
   Gate 0 confirms the default capture type returns only modified columns.
5. **Dialect order.** Decided 2026-12-11: GoogleSQL first, on the assumption that the
   first databases use it. It is the default for new databases. PostgreSQL follows.
6. **Auth for the first release.** Decided 2026-12-11: workload identity federation
   first, for deployments outside GCP. See Connection, auth and network. The trust model
   needs a security review before it ships.
7. **Progress relation schema.** Decided 2026-12-11: reuse `MzOffset` holding the commit
   timestamp in microseconds since the Unix epoch, one `uint8` column.
8. **Fidelity test target.** Decided 2026-12-11: plan on Spanner Omni, the self-hosted
   build of the same engine. Whether it can run in CI is open. See Testing.
9. **Design doc.** Decided 2026-12-11: none. This plan is the reference.

## Implementation status

As of 2026-12-12. Item numbers refer to the Work breakdown.

| Items | State |
|-------|-------|
| 1 to 6, client crate | Done. 22 tests pass against Omni. |
| 7 to 9, SQL surface | Done. |
| 10 to 13, rendering | Done. `test/spanner-cdc` passes: eight testdrive files, the `restart` workflow and the `disruptions` workflow. |
| 14, snapshot across workers | Done. A leader plans the partitions and every worker reads a share, beside the stream. `80-snapshot-across-workers.td` runs it on two processes of two workers. |
| 15, GCP connection auth | Done. |
| 16, subject token sources | Done: the AWS connection role, the Kubernetes token file, and the `gcpWorkloadIdentityAudience` field of the Materialize resource. |
| 17, `mz_gcp_connections` and the trust check | Done. The trust check has not run against Google. |
| 18, federation tests | A fake token endpoint in unit tests. No test against a real project. |
| 19, restart and disruption | Done, except a resume point that falls out of retention. The `disruptions` workflow has nine scenarios: a lost and a silent connection and a killed clusterd, each during replication and during a snapshot, a restarted Spanner during replication, replication during a snapshot, and a snapshot without concurrent replication. A silent connection during a snapshot is noticed first by the probe of the current timestamp, so no scenario reaches the stall timeout of the snapshot read itself. |
| 20, other frameworks | The platform checks `SpannerCdc` and `SpannerCdcNoWait` pass under `NoRestartNoUpgrade`, `RestartEntireMz` and `KillClusterdStorage`. The limits generator `SpannerSourceTables` passes with 200 tables. The 0dt workflow `spanner-source-rehydration` passes. The feature benchmark scenarios `SpannerInitialLoad` and `SpannerStreaming` run. The zippy scenario `SpannerCdc` ran for 20 actions without a failure and without reaching a view validation, so it needs a long run. Parallel workload is not started. |
| 21, `mz_spanner_source_tables` | Done. `catalog_server_explain.slt` is regenerated for it and for `mz_gcp_connections`. |
| 22 to 25 | Not started. |
| 26, user docs | Written: the source page and both connection sections. |

Checked on 2026-12-12 with the refactor, the comment pass and the file split applied:
`cargo check --workspace --all-targets`, clippy on the changed crates, the 22 tests of
the client crate, `bin/lint` (only `check-helm-docs.sh` fails, on the local tool
version), `spanner-cdc` (`cdc`, `restart`, all nine `disruptions` scenarios), the three
platform check scenarios and the limits generator. For the refactor: `pg-cdc` and
`mysql-cdc` (`cdc`), and the four snapshot freshness workflows of `test/cluster`.
One doc comment changed after these runs.

Deviations from the design below:

- The client library's retry of a broken stream is switched off for partition queries. See
  Reading the stream.
- A connection needs no unsafe mode to use `ENDPOINT`. See Connection, auth and network.
- Workload identity federation has its own flag, `enable_gcp_workload_identity`.
- Credentials are built in `storage-types`, so that `mz-spanner-util` does not depend on
  AWS.
- Iceberg catalog connections reject a GCP connection without a key.

Found while building:

- A source with no tables is never scheduled, for every source type. The progress
  relation of a Spanner source is empty until its first table exists.
- Spanner rejects a change stream in a named schema ("not yet supported", Omni
  2026.r5.2), so a change stream name is a plain identifier.
- `INTERVAL` columns cannot be created on Omni 2026.r5.2. The type is rejected by
  purification and has no end-to-end test.
- `at` is a reserved word in GoogleSQL.

Known limitations:

- A snapshot that runs longer than the database's `version_retention_period` fails and
  starts over, forever. Item 14 does not fix this. Item 24 can, by snapshotting in
  key ranges.
- The client library has no keepalive setting. The stream reader has its own stall
  timeout. `spanner_source_read_stall_timeout`, five minutes by default, bounds the read
  of the current timestamp, the planning of a snapshot and each wait for snapshot rows.
  The row count of a snapshot is not bounded, it only feeds statistics.
- `mz_gcp_connections.subject` describes federation through the AWS connection role. An
  environment that sets both that role and a token file uses the token file, and the
  column is wrong there.
- A resume point older than the stream's `retention_period` is a definite error on the
  whole source. The source must be created again. The same holds for a dropped change
  stream, which `70-dropped-change-stream.td` covers. Observed there: the tables take the
  error and close, the ingestion is not started again, and the status stays `stalled`.

Before this merges:

- A human creates the LaunchDarkly flags `enable_spanner_source` and
  `enable_gcp_workload_identity`, off everywhere.
- Running Omni in CI is cleared, see Testing. The nightly `spanner-cdc` step, the
  cargo-test wiring, the platform check and every CI step with the `spanner` topic (0dt,
  zippy, feature benchmark) start Omni in CI.
- `SpannerCdc.can_run` in the feature benchmark names the first version that has the
  source. Set it to the version this merges into.
- A security review of the federation trust model.
- Gate 0 items 1 to 3 and 5 to 7 on a real Cloud Spanner instance, plus TTL deletes and
  partitioned DML.

## Facts the design rests on

Documented by Google, read 2026-12-11:

- A change stream query takes `start_timestamp` (inclusive), a partition token and
  `heartbeat_milliseconds` (100 to 300000). It must run as `ExecuteStreamingSql` in a
  single-use strong read-only transaction.
- Within a partition, records arrive in commit timestamp order, each exactly once. Across
  partitions there is no order.
- A heartbeat at `h` means every change with commit timestamp `<= h` in that partition was
  returned.
- A partition ends with child partitions records. Children deliver records with commit
  timestamp `>= start_timestamp`. A merged child is reported by every parent.
- A query with a NULL token returns the partitions to start from.
- A read at timestamp `T` sees exactly the transactions with commit timestamp `<= T`.
- Commit timestamps have microsecond granularity. Two transactions can share one if they
  touch disjoint data.
- Change stream retention defaults to 7 days, range 1 to 30 days.
- `version_retention_period` defaults to 1 hour, range 1 hour to 7 days. A read that falls
  behind it fails with `FAILED_PRECONDITION`, also mid-flight. Partitioned reads are the
  documented exception and hold back garbage collection while their session is active.
- Change streams do not watch generated columns unless they are part of the primary key.
- There are no DDL records. Every data change record carries `column_types`.
- Limits: 10 streams per database, 3 streams per non-key column, 20 readers per partition,
  100 concurrent requests per gRPC channel.

Sources: `docs.cloud.google.com/spanner/docs/change-streams`, `.../change-streams/details`,
`.../timestamp-bounds`, `.../commit-timestamp`, `/spanner/quotas`, and
`google/spanner/v1/change_stream.proto` in `googleapis/googleapis`.

Not documented, or only observed on the emulator. Gate 0 settles these:

- What `old_values` holds for a DELETE.
- Whether `old_values` overlaid on `new_values` is always the exact pre-image of an UPDATE.
- How a `replace` mutation on an existing row is recorded. The emulator records an INSERT
  with no old values, which would break exact retractions.
- Several writes to one row in one transaction.
- The value of a commit-timestamp column in `new_values`. The emulator shows a
  `9999-12-31T23:59:59.999999Z` placeholder.
- The encoding of values inside `mods`, and whether FLOAT64 round-trips bit-exactly.
- Whether a NULL-token query at any timestamp inside retention returns partitions covering
  the whole key space, and whether it can return data records itself.
- Whether partitioned reads hold back garbage collection on a multiplexed session.
- `partition_mode = 'MUTABLE_KEY_RANGE'`. It exists in the proto with different record
  types and no user documentation.

A local playground with the emulator, a writer and a reader exists outside the repo. Its
README lists the emulator observations above.

## Code layout and PR stack

The Spanner-specific code is in files of its own. `mz-spanner-util` holds everything
that talks to Spanner:

| File | Holds |
| --- | --- |
| `timestamp.rs` | `CommitTimestamp`, the time of the source. |
| `tracker.rs` | `PartitionTracker`: the state of the stream's partitions, and the frontier that follows from it. |
| `record.rs` | The records of a change stream and their parsing. |
| `cdc.rs` | `ChangeStreamReader`: runs the partition queries and merges them. |
| `types.rs`, `desc.rs` | Column types, table descriptions and their mapping to Materialize types. |
| `decode.rs` | `SpannerRowDecoder`: one decoder for stream values and snapshot values. |
| `snapshot.rs`, `inspect.rs` | Reads at one timestamp, and the queries of the information schema. |
| `config.rs`, `admin.rs` | The client and its bounds, and the admin calls that tests need. |

In `mz-storage`, `source/spanner.rs` wires three operators: `snapshot.rs`,
`replication.rs` and `progress.rs`. Workload identity federation is in
`storage-types/src/connections/gcp/federation.rs`.

The work sits on one refactor, the first PR of the stack, which shares four pieces of
the PostgreSQL, MySQL and SQL Server sources that the Spanner source would otherwise
copy: purification's statement values, the planner's export
details, the snapshot pause failpoint and the switch for reading changes during a
snapshot. It removes 167 lines net and changes no behavior. A stack that lands in this
order keeps every PR reviewable on its own:

1. The refactor, and this plan.
2. The GCP connection with workload identity federation, behind
   `enable_gcp_workload_identity`.
3. `mz-spanner-util`.
4. The SQL surface: parser, connection, purification, planning, catalog. Rendering is
   a placeholder that panics, behind `enable_spanner_source`.
5. Rendering in `mz-storage` and the metrics.
6. User docs.
7. Tests and frameworks, and the CI steps. Every step here starts Spanner Omni in CI,
   so this PR waits until that is cleared, see Testing. It removes this plan.

## How Spanner differs from PostgreSQL and MySQL

Each row names a requirement the three sources share, how the existing
sources meet it, what Spanner offers, and what the design does about it.

| Requirement | PostgreSQL, MySQL | Spanner | Consequence for the design |
| --- | --- | --- | --- |
| A position in the change log | One log with one order: an LSN, a GTID set. | No single log. A change stream is a set of partitions that split and merge. The commit timestamp is the only order across them. | The source time is the commit timestamp in microseconds, as an `MzOffset`. The frontier is the least position of the open partitions, which `PartitionTracker` computes from heartbeats and child partition records. |
| Atomic transactions | Framed in the log: `BEGIN` and `COMMIT`, a GTID per transaction. | The records of a transaction arrive on several partitions in no order. They share the commit timestamp. | Nothing is buffered per transaction. A timestamp is complete once every partition has passed it, and that is the only time the frontier moves. |
| The upstream keeps what was not read yet | A replication slot holds the WAL. The binlog is kept for a time and positions get purged. | The server keeps nothing per reader. The stream has a retention period. | The source only reads. It creates no slot, leaks none, and tells the upstream nothing about its progress. Any number of replicas read the same stream. A resume point older than the retention period is a definite error. |
| A consistent snapshot | A transaction held open for the whole copy: an exported snapshot in PostgreSQL, table locks and a consistent-snapshot transaction in MySQL. | A read at any past timestamp within `version_retention_period`, with no lock and no open transaction. `PartitionQuery` cuts the read into parts that any session can read. | One worker picks the timestamp and plans the parts. Every worker reads a share. No connection has to stay alive for the others. A snapshot that outlasts the version retention fails and starts over. |
| The handoff from snapshot to stream | The stream is replayed from a point at or before the snapshot. What the snapshot already holds is retracted. | The same, with timestamps. | `initial_ts` is fixed when the table is added. The snapshot is read at a later `snapshot_ts`, and changes between the two are emitted and retracted at the minimum time. Reading the snapshot at `initial_ts` itself would need no retraction, but it fails for good once `initial_ts` is older than the version retention, for example on a restart. |
| The old row for a retraction | `REPLICA IDENTITY FULL`, `binlog_row_image = FULL`. | The value capture type of the stream. `NEW_ROW_AND_OLD_VALUES` sends the new row and the old values of the changed columns. | That capture type is required, and checked on every record since it can be altered. The old row is the new row with the old values laid over it. |
| Schema changes | They are in the log: relation messages, DDL events. | The stream has no DDL records. Every data record lists the columns of its table with their types. | Each record's columns are compared with the table description. A mismatch is a definite error for that table. |
| One row, one encoding | Each source decodes the copy and the log separately and the two agree by construction of the upstream. | The stream sends JSON, a read sends protobuf values. | One decoder takes both through `WireValue`. A test reads the same rows both ways and compares, because a retraction must equal the insert bit for bit. |
| Authentication | A user and a password or a certificate, over TLS, an SSH tunnel or PrivateLink. | Google access tokens over gRPC. No passwords. | A `GCP` connection with workload identity federation: an AWS role or a Kubernetes token is exchanged for a short-lived token of a service account. |
| Noticing a dead connection | TCP keepalives and the keepalives of the replication protocol. | The client library sends no keepalive. The stream sends heartbeat records. | The reader and the other reads carry their own stall timeouts. |
| The upstream frontier for lag metrics | `pg_current_wal_lsn()`, `@@gtid_executed`. | A strong read of the current timestamp. | The progress operator does that read. There is no committed offset to report upstream. |

## Design

### Timestamp

The source timestamp is the commit timestamp, a total order. Cross-table transactions
follow from it, because reclocking maps one source timestamp to one Materialize timestamp.
A per-partition timestamp such as `Partitioned<token, ts>` would let a binding split a
transaction that spans partitions, so it is ruled out.

The snapshot is emitted at the minimum timestamp, as in the other CDC sources.

### Reading the stream

One worker reads all partitions, as the other CDC sources do. Each partition is one
long-lived query in its own task. The NULL-token query is treated as a partition too.

For each open or pending partition `p`, track `w(p)`, the lowest commit timestamp `p` can
still deliver:

- at start, its `start_timestamp`
- after a data record at `c`, `w = c`, because more records at `c` may follow
- after a heartbeat at `h`, `w = h + 1`
- after its child partitions record at `s`, `p` finishes and each child starts with `w = s`

The source frontier is the minimum `w` over open and pending partitions. Capabilities never
pass it.

A child token is started on its first report and never again. It is remembered until every
parent it lists has finished. Children do not wait for parents, because updates carry
exact diffs at the commit timestamp and need no arrival order.

On restart the reader issues a NULL-token query at the resume frontier and rebuilds the
partition set from the answer. Nothing else is persisted.

The client can retry a broken stream with resume tokens, ten attempts over the life of
the query with up to a minute between them. That is switched off for partition queries: it
hid a refused connection for 107 seconds and runs out on a partition that lives for days.
The reader reissues a broken partition query itself from `w(p)` and drops data records at
exactly `w(p)` that it already emitted, matched by `server_transaction_id` and
`record_sequence`. A partition that delivers nothing for five heartbeat intervals, and at
least 30 seconds, fails the reader with the last error. That is a transient error that
restarts the dataflow from the resume upper and shows the source as `stalled`.

The source reports `running` once it is connected, not when the dataflow starts. While
Spanner is unreachable the status alternates between `starting` and `stalled`.

The heartbeat interval bounds freshness for idle partitions. Drive it from the source's
timestamp interval.

### Emitting updates

For each mod of a data change record on an exported table, at the commit timestamp:

- INSERT: `+new`
- DELETE: `-old`
- UPDATE: `-old`, `+new`, where `old` is `new_values` with `old_values` laid over it

Records for tables that are not exported are skipped.

### Snapshot and handoff

Purification records `initial_ts` per table, a strong read timestamp, in the export
details. The definite content of an export at the minimum timestamp is the table as of
`initial_ts`. This mirrors `initial_lsn` in the SQL Server source.

Snapshot, following the leader pattern in `src/storage/src/source/postgres/snapshot.rs`:

1. A leader worker picks a strong read timestamp `T_s` for every new table.
2. The leader calls `PartitionQuery` on `SELECT <columns> FROM <table>` at `T_s` for each
   hydrating table and sends the encoded partitions over a feedback edge, spread over the
   workers.
3. Each worker reads its share in a task that decodes the rows, and emits them at the
   minimum timestamp on that export's port. It closes the port when its share is done.
4. The leader also counts each table at `T_s` for `snapshot_records_known`.

A partition does not need its transaction kept open. It names the session and the
timestamp, and any connection to the database can read it.

`T_s` goes to the stream reader when the snapshot starts, so hydrated exports keep
advancing while another table snapshots. Each export has its own output port and
capability, as PostgreSQL and MySQL do since #39418 and #40205. As there,
`storage_persist_sink_description_lookahead` is the switch. At zero the stream reader
waits until every worker has finished its share, and the persist sink does not group the
writes of a snapshotting export.

The failpoint `spanner_snapshot_pause=return(<table>[:<millis>])` holds each worker's
share of a table after its first rows, for tests. The testdrive action `spanner-split`
sets split points, which is what makes Spanner return several partitions for a small
table.

Rewind for a hydrating export:

- commit timestamp `<= initial_ts`: dropped
- `initial_ts <` commit timestamp `<= T_s`: emitted at the commit timestamp and negated at
  the minimum timestamp
- commit timestamp `> T_s`: emitted at the commit timestamp

The stream reader's capability for the export stays at the minimum until the frontier
passes `T_s`, and each worker's until its share is read.

`initial_ts` must stay inside the stream's retention until the snapshot commits. If it
does not, the export fails with a definite error and has to be recreated.

If partitioned reads do not hold back garbage collection (gate 0), a table must be read
within `version_retention_period`. The follow-up is a chunked snapshot by key range with
one read timestamp per chunk.


### Decoding

One decoder turns a Spanner value plus its type into a datum, and both the snapshot path
and the stream path use it. Retractions only cancel if the two paths produce identical
rows, so this is where most correctness risk sits.

Proposed mapping, GoogleSQL then PostgreSQL dialect:

| Spanner | Materialize | Note |
|---|---|---|
| `BOOL`, `bool` | `bool` | |
| `INT64`, `int8` | `int8` | string on the wire |
| `FLOAT32`, `float4` | `float4` | number or `"NaN"`, `"Infinity"`, `"-Infinity"` |
| `FLOAT64`, `float8` | `float8` | parse with a correctly rounded parser |
| `NUMERIC` | `numeric(38,9)` | |
| `numeric` (PG) | `numeric` | values beyond 39 digits become a decode error unless the column is text |
| `STRING`, `text`, `varchar` | `text` | |
| `BYTES`, `bytea` | `bytea` | base64 on the wire |
| `DATE`, `date` | `date` | |
| `TIMESTAMP`, `timestamptz` | `timestamptz` | nanoseconds truncate to microseconds |
| `JSON`, `jsonb` | `jsonb` | a JSON string inside the JSON `mods` |
| `UUID`, `uuid` | `uuid` | |
| `ARRAY<T>` | array of `T` | one dimension, NULL elements allowed |
| `PROTO` | `bytea` | |
| `ENUM` | `int8` | |
| `TOKENLIST`, generated non-key columns | excluded | never in the stream |

`TEXT COLUMNS` and `EXCLUDE COLUMNS` work as in the other sources. A non-key column the
stream does not watch is excluded without being named.

A row that fails to decode becomes a decode error that carries only the message. The
snapshot and the stream must produce the same error for the same row, or the retraction
does not cancel it.

A table outside any named schema is referenced as `database."default".table`. A real
schema named `default` is rejected.

A `TIMESTAMP` column in a primary key can hold values that differ only below a
microsecond. After truncation two rows could collide, so such a table must not declare the
key unless the column is ingested as text.

### Validation and errors

At purification and again at startup:

- the stream exists and its `partition_mode` is not `MUTABLE_KEY_RANGE`
- `value_capture_type` is `NEW_ROW_AND_OLD_VALUES`
- `exclude_insert`, `exclude_update`, `exclude_delete`, `exclude_ttl_deletes` and
  `allow_txn_exclusion` are off
- every exported table and column is watched, resolved from `CHANGE_STREAMS`,
  `CHANGE_STREAM_TABLES` and `CHANGE_STREAM_COLUMNS`
- every exported column type is supported

At runtime, check `value_capture_type` and `column_types` on every record, and re-check the
stream options periodically in the progress operator. A dropped table produces no record,
so only the periodic check finds it.

Definite errors, per export unless noted:

- an incompatible schema change on an exported column or the primary key
- the capture type or an exclusion option changed
- the table or a column is no longer watched
- the resume point fell out of retention, or the stream was dropped (whole source)

### Connection, auth and network

- `CREATE CONNECTION ... TO SPANNER` references the existing GCP connection and adds
  `PROJECT`, `INSTANCE`, `DATABASE`, optional `DATABASE ROLE` for fine-grained access
  control, and optional `ENDPOINT` for regional endpoints.
- `VALIDATE CONNECTION` opens a session and reads `INFORMATION_SCHEMA`.
- Permissions: `roles/spanner.databaseReader`. With a database role, `SELECT` on the
  tables and the stream and `EXECUTE` on the read function.
- No SSH tunnel or PrivateLink. The API is a public TLS endpoint.
- The emulator and a single-server Omni take a plaintext endpoint with no credentials.
  `GCP CONNECTION` is required unless `ENDPOINT` is set, and a connection without one
  sends no credentials. There is no unsafe-mode gate, because a self-managed Omni is a
  real target. Omni requires project and instance `default`.

#### Workload identity federation

The GCP connection gains a second auth method next to the service account key. The user
creates a workload identity pool and provider in their GCP project, grants the federated
principal the Spanner role, and names the provider:

```sql
CREATE CONNECTION gcp TO GCP (
    WORKLOAD IDENTITY PROVIDER =
        'projects/123/locations/global/workloadIdentityPools/mz/providers/mz',
    SERVICE ACCOUNT = 'reader@p.iam.gserviceaccount.com'  -- optional impersonation
);
```

The provider takes the project number, with or without the `//iam.googleapis.com/` prefix.
Both options are checked against their formats at planning, because they end up in the
audience and in the impersonation URL. The feature flag is `enable_gcp_workload_identity`,
off by default.

Materialize presents a subject token, Google's STS exchanges it for a short-lived token,
and an optional second hop impersonates the service account. The SQL names only the
provider. Where the subject token comes from is deployment configuration in
`ConnectionContext`, next to `aws_connection_role_arn`, so a SQL user cannot point it at a
file or URL.

Subject token sources:

- **AWS.** A signed `GetCallerIdentity` request, made with the jump role that AWS
  connections already assume. Its session name is `<environment_id>-<connection_id>`
  (`src/storage-types/src/connections/aws.rs`), so Google sees the subject
  `arn:aws:sts::<account>:assumed-role/<jump role>/<environment_id>-<connection_id>`.
- **Kubernetes.** The pod's projected service account token, for self-managed clusters
  with an OIDC issuer. environmentd and clusterd both need one. Both take
  `--gcp-workload-identity-token-file`, and environmentd passes it on to every replica. A
  token file takes precedence over the AWS connection role.

`google-cloud-auth` does the exchange. Its built-in AWS source reads only environment
variables and the instance metadata service, so the AWS subject token is built here from
the existing AWS credential chain and passed through its programmatic source.

Trust model, the part that needs review:

- In a multi-tenant deployment every tenant shares the jump role. A provider that trusts
  the role without the session name lets any tenant use it. The session name is the
  analogue of the AWS external ID, and the user must bind access to the full subject.
- A new `mz_internal.mz_gcp_connections` shows the subject and the principal to bind, as
  `mz_aws_connections` shows the principal, external ID and trust policy.
- `VALIDATE CONNECTION` fails if an identity with a different session name also gets
  access, as the AWS check fails when a role does not require the external ID. The probe
  identity is the connection role under the session name `materialize-trust-check`, which
  contains no environment ID.
- The check runs at two levels. With `SERVICE ACCOUNT`, the GCP connection fails if the
  probe can impersonate the account. Without it, Google issues a federated token to any
  identity the provider admits and only the bindings on each resource decide what it can
  do, so the Spanner connection fails if the probe can read the database.
- `google.subject` is limited to 127 characters. The subject is
  `arn:aws:sts::<account>:assumed-role/<role>/<environment_id>-<connection_id>`, which
  leaves about 29 characters for the role name with today's environment IDs. A longer
  role name needs a custom attribute mapping on the user's side.

Not covered by this: Materialize running on GKE, where the cluster's built-in workload
identity serves tokens from the metadata server. It is a third subject source on the same
structure and a follow-up. The Iceberg catalog path keeps using the key until it moves to
the shared credentials.

### Client library

Use the official `google-cloud-spanner` crate (0.35.0, Apache-2.0), default features off to
skip its built-in Cloud Monitoring export.

- It needs the `google-cloud-gax`, `google-cloud-auth`, tonic and prost versions the
  workspace already locks for persist's GCS blob, with aws-lc-rs.
- It has multiplexed sessions, exact-timestamp reads, `PartitionQuery`, Data Boost,
  request priority, directed reads, database roles and emulator support.
- It has no change stream helper. Partition tracking, record parsing and reissue are ours.
- It is pre-1.0. Keep every use of it inside `mz-spanner-util`.

Raw tonic stubs are the fallback. They add session handling, chunk merging and retry.

### Source properties

- `prefers_single_replica()` is true, like the other CDC sources.
- `supports_read_only()` can be true. The source writes nothing upstream, which the
  PostgreSQL, MySQL and SQL Server sources cannot say.
- Real-time recency: `fetch_write_frontier` is a strong read that returns its read
  timestamp. The progress operator probes the same way.
- `offset_known` and `offset_committed` are commit timestamps in microseconds, so their
  difference is lag in time.

### Later options

- Data Boost and request priority for snapshots. Data Boost only applies to partitioned
  reads, costs extra and needs `spanner.databases.useDataBoost`.
- Directed reads, to send stream queries and snapshots to read-only replicas.
- More than one worker reading the stream. It needs child tokens to travel between
  workers and is not needed for correctness.

## Gate 0: verify against real Spanner

Before the main build, run a scripted check against Spanner Omni, then confirm items 1 to
3 and 5 to 7 once on a real instance, because Omni is not what users run. Extend the
existing playground. Record results in this file.

1. For each capture type and for INSERT, UPDATE, DELETE, `replace`, `insert_or_update`,
   interleaved cascade delete, TTL delete and partitioned DML: the exact `keys`,
   `new_values` and `old_values`.
2. Two and three writes to one row in one transaction, including delete then insert.
3. `PENDING_COMMIT_TIMESTAMP()` columns in `new_values` and `old_values`.
4. Per type: write, snapshot, update, delete, then compare the decoded snapshot row with
   the decoded stream rows. Include `-0.0`, NaN, subnormals, large NUMERIC, JSON number
   forms, nanosecond timestamps, empty and NULL arrays.
5. A NULL-token query at timestamps across the retention window, during and after splits.
6. A transaction that spans partitions. The emulator never produces one.
7. A partitioned snapshot that runs longer than `version_retention_period` on a
   multiplexed session.
8. Whether `table_name` in a record is schema-qualified.
9. The client's retry limit on a stream that runs for hours.
10. Omni as a test target: the Rust client connects to it, a single server accepts
    plaintext with no credentials, and forced split points produce partition handoffs and
    transactions that span partitions.

### Results on Spanner Omni 2026.r5.2, 2026-12-11

Run with a probe program against a single server. The probe is not kept. The tests that
run against Omni are in `src/spanner-util/src/tests.rs`. Items 1 to 3, 5, 6,
8 and 10 pass. Item 4 passes for every type tried. Items 7 and 9, TTL deletes and
partitioned DML are not run yet. Nothing has been confirmed on a real Cloud Spanner
instance.

With `NEW_ROW_AND_OLD_VALUES`:

- INSERT: `new_values` holds every watched non-key column, `old_values` is empty.
- UPDATE: `new_values` holds the full new row, `old_values` only the columns the statement
  set. An update that sets a column to its current value still produces a record.
- DELETE: `old_values` holds the full old row. A cascade delete produces DELETE records for
  the child rows in the same transaction.
- `replace` on an existing row is a DELETE record and an INSERT record at one commit
  timestamp. The emulator's INSERT-only behavior does not occur.
- Several DML statements on one row in one transaction produce one mod each, in order.
  Their sum is the net change. Buffered mutations on one row are merged into one mod.
- A commit-timestamp column holds the real commit timestamp, not a placeholder.
- `column_types` lists key columns first, omits generated non-key columns, and includes
  `HIDDEN` and `DEFAULT` columns. `new_values` is keyed by column name in sorted order.
- `table_name` is `schema.table` for a named schema and the bare name otherwise. Case is
  preserved.

With `OLD_AND_NEW_VALUES`, the default, an UPDATE holds only the changed columns on both
sides, so the full old row cannot be rebuilt.

Encoding:

- The values inside `mods` and the protobuf values of a query result have the same shape.
  INT64, NUMERIC, DATE, TIMESTAMP, UUID and BYTES (base64) are strings. FLOAT32 and FLOAT64
  are numbers in shortest round-trip form, or the strings `NaN`, `Infinity`, `-Infinity`.
  A JSON column is a string that holds normalized JSON text.
- NUMERIC drops trailing zeros. TIMESTAMP has zero to nine fractional digits.
- A FLOAT64 key column written as `-0.0` reads back as `-0.0` in the INSERT record and
  `0.0` in later records. The decoder must normalize negative zero in key columns.

Partitions:

- `start_timestamp` is inclusive. A record at exactly the start is returned.
- A NULL-token query returns only child partitions records, one per partition live at the
  requested start, with that start and no parents. It then ends.
- A split point on a table splits the stream partition within a second. The parent returns
  one child partitions record naming all children and ends.
- A finished partition's token can be queried again from an earlier start. It replays its
  records and its child partitions record.
- A transaction across three partitions delivers one record per partition.
  `record_sequence` is unique across the whole transaction, and
  `number_of_partitions_in_transaction` is 3.
- A start in the future blocks. A start before the earliest readable timestamp fails with
  `OUT_OF_RANGE`. A dropped or unknown stream fails a new query with `INVALID_ARGUMENT`
  ("Table-valued function not found") and a query in progress with `NOT_FOUND`
  ("Change Stream not found").

Client and Omni:

- The Rust client reads Omni over plaintext with no credentials. Omni must be started with
  `--listen-addresses 0.0.0.0`, because it binds to loopback by default.
- Heartbeats arrive at the requested interval. The client does not hold records back.
- The client hangs without a timeout when the endpoint is unreachable. Connection attempts
  need their own timeout.
- The admin client in the Rust SDK speaks only REST and Omni speaks only gRPC. Tests need a
  small gRPC client for `UpdateDatabaseDdl`.

If item 1, 2 or 3 shows a case with no recoverable pre-image, exact diffs are not safe and
the design changes. The contingency is to key each table by its primary key and derive
retractions from state with the existing upsert operators. That costs disk state per table
and needs its own definiteness argument for the snapshot.

## Work breakdown

Each item is one PR that lands green behind the flag. Sizes are rough. Group D has no
dependency on A to C and can run in parallel.

**A. Client crate, about 3 weeks**

1. This plan, the `mz-spanner-util` crate, the dependency, a Spanner Omni mzcompose
   service, and cargo-test wiring so unit tests reach it.
2. Type model and the shared decoder, with a proto for the table description.
3. Schema inspection: tables, columns, keys, dialect, stream options and watch set.
4. Change record parsing into one model, from the GoogleSQL struct form.
5. Partition tracker and stream reader, tested against forced splits and with a property
   test on the frontier rule.
6. Snapshot reader on a batch read-only transaction.

**B. SQL surface, about 2 weeks**

7. Keywords, AST and parser for the connection and the source, the flag, parser tests.
8. `storage-types`: connection, source connection, export details, protos, every enum arm,
   `VALIDATE CONNECTION`, connection limits, the `source_type` mapping.
9. Purification, the references client, `CREATE TABLE ... FROM SOURCE`, text and excluded
   columns, `SHOW CREATE`.

**C. Rendering, about 3 weeks**

10. Stream reader and single-worker snapshot with rewinds and per-export ports, plus the
    testdrive actions and the first `test/spanner-cdc` files.
11. Progress operator: probes, statistics, real-time recency.
12. Health, definite errors, schema change detection, periodic option checks.
13. Metrics.
14. Snapshot across workers.

**D. Workload identity federation, about 3 weeks**

15. GCP connection: an auth enum with the key and the provider, the two new options in the
    parser and planner, shared credentials built on `google-cloud-auth`.
16. Subject token sources in `ConnectionContext`: AWS through the jump role, and the
    Kubernetes token file. Flags on environmentd and clusterd, orchestrator and Helm wiring.
17. `mz_internal.mz_gcp_connections` and the `VALIDATE CONNECTION` check against a wrong
    session name.
18. Tests: a fake STS endpoint for unit tests, and a real project in nightly through the
    existing `gcp-real` step.

**E. Coverage, about 2 weeks**

19. Restart and disruption tests.
20. Platform checks, 0dt, zippy, parallel workload, limits, feature benchmark.
21. `mz_internal.mz_spanner_source_tables` and the catalog docs.

**F. Reach**

22. PostgreSQL dialect: JSON records, `spanner.read_json_<stream>`, PG types.
23. GKE workload identity as a third subject source.
24. Snapshot options.
25. Console.
26. User docs.
27. Remove this plan.

## Testing

- **Unit.** Decoder per type. Frontier rule under random splits, merges, interleavings and
  restarts: the frontier never regresses and never passes an unemitted record. Record
  fixtures captured from a real instance.
- **Spanner Omni, the main target.** It runs the production engine in a container.
  `us-docker.pkg.dev/spanner-omni/images/spanner-omni` pulls without authentication and is
  published for amd64 and arm64 (checked 2026-12-11).
- **Real instance.** Federation and IAM cannot be tested on Omni, which has its own users.
  Group D and a final confirmation of gate 0 use a real project.
- **Emulator.** Keep it only if gate 0 shows Omni cannot exercise partition handoff often
  enough or starts too slowly for per-PR runs. It splits, merges or moves partitions every
  20 seconds, but it never spans a transaction across partitions, returns all columns in
  `old_values`, records `replace` as INSERT, allows one read-write transaction at a time,
  and is amd64 only.
- **testdrive.** `spanner-connect`, `spanner-execute` for DML and `spanner-ddl` for schema.
- **Disruption.** `test/spanner-cdc`, workflow `disruptions`. Kill clusterd during a
  snapshot and in steady state. Cut and silence the network with toxiproxy. Restart
  Spanner. Snapshot with the lookahead at zero. A snapshot is held open with the
  `spanner_snapshot_pause` failpoint. Not built: a resume point that falls out of
  retention.

### Omni in CI

Whether the terms of Omni's free edition cover a CI pipeline is not settled. Until it
is, no CI step starts Omni and the tests PR of the stack is not pushed.

The tests keep to these constraints either way:

- Reference Google's image directly, pinned by digest. Do not publish a derived or
  mirrored image.
- Cap the container at four CPUs and run a single server.
- Never point anything that serves users at it.

## Integration checklist

The SQL Server source is the template. Every item has a SQL Server arm next to it.

- Parser: `src/sql-lexer/src/keywords.txt`, `src/sql-parser/src/parser.rs`,
  `src/sql-parser/src/ast/defs/ddl.rs` (`CreateConnectionType`, `ConnectionOptionName`,
  `CreateSourceConnection`, a config option pair), the parser test data, the roundtrip fuzz
  target.
- Planning: `src/sql/src/plan/statement/ddl.rs`, `ddl/connection.rs`, `plan.rs`
  (`ConnectionDetails`), `plan/error.rs`, `plan/statement/show.rs`.
- Purification: `src/sql/src/pure.rs`, a new `pure/spanner.rs`, `pure/references.rs`,
  `pure/error.rs`.
- Types: `src/storage-types/src/connections.rs`, `connections/inline.rs`, `sources.rs`
  (`GenericSourceConnection`, `SourceExportDetails`, `SourceExportStatementDetails`),
  `sources.proto`, a new `sources/spanner.rs` and proto, `build.rs`, the proto fuzz target.
- Runtime: `src/storage/src/render.rs`, `source.rs`, a new `source/spanner/`,
  `healthcheck.rs` (`StatusNamespace`), `metrics/source.rs`,
  `storage_state/async_storage_worker.rs`. Decide whether the snapshot ceiling in
  `render.rs` applies.
- Controller: `src/storage-controller/src/lib.rs` and `rtr.rs`,
  `src/storage-client/src/storage_collections.rs`.
- Catalog: `src/catalog-decode/src/create_sql.rs` (the `source_type` string), the builtin
  view, its OID, `ontology.rs`, `src/adapter/src/catalog/limits.rs`,
  `max_spanner_connections`, `src/sql/system-parameters.json`.
- Tooling: `src/testdrive/src/action.rs`, `src/mz-deploy`.
- Lints: pipeline topics (`lint_pipeline_topics.py`), `bin/lint-test-flags` for each new
  dyncfg, `lint-docs-catalog`, `check-mzcompose-files.sh`, `bin/gen-metrics-catalog`,
  `cargo deny`.
- Tests: `oid.slt`, `catalog.td`, `information_schema_tables.slt`,
  `catalog_server_explain.slt`, `mz_catalog_server_index_accounting.slt`.

## Risks

- **Pre-image fidelity.** The whole design depends on it. Gate 0.
- **Encoding drift between snapshot and stream.** One decoder and the per-type test.
- **Client maturity.** Pre-1.0 and a retry limit. Confined to one crate.
- **Partition count.** Large databases have thousands of partitions, each a stream on one
  worker. Google's own managed reader documents trouble above 10,000. Measure early.
- **Unwatched changes.** Transaction exclusion, a narrowed watch set, or a dropped table
  remove changes silently. Startup and periodic checks, documented as a limitation.
- **Cross-cloud cost.** Reading from outside GCP pays internet egress on the Spanner side.
- **Federation trust.** A provider bound to the shared role without the session name is
  open to other tenants. Security review, and the validation check in item 17.
- **Omni is not Cloud Spanner.** Same engine, but a software clock, its own auth and a
  smaller feature set. Confirm gate 0 on a real instance. Google lists Java, Go and Python
  as supported Omni clients, not Rust.
