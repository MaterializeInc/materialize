# Source SDK

- Associated:
  - Spanner source request: [CS-399](https://linear.app/materializeinc/issue/CS-399).
  - Negative-accumulation bugs on native sources (Linear project "Negative accumulations",
    for example [SS-386](https://linear.app/materializeinc/issue/SS-386),
    [SS-391](https://linear.app/materializeinc/issue/SS-391),
    [SS-401](https://linear.app/materializeinc/issue/SS-401)).
  - Related design: [Per-export frontiers for source snapshots](20260729_per_export_snapshot_frontiers.md),
    [Reclocking](20210714_reclocking.md),
    [UPSERT ordered by timestamp](20230411_envelope_upsert_order_by_timestamp.md).
  - Contract crate: `src/source-sdk` (`mz-source-sdk`).

## The Problem

The FY27 strategy is to keep the current connectors and make them robust, and to build every new
source through an SDK: a short list of native-grade sources built by us on public APIs, and the
long tail through the same APIs by others. The next new source, Google Cloud Spanner, must go
through the SDK. Today there is no SDK. A source is a set of edits across the whole system.

**What a native source costs today.** The SQL Server source (the most recent, 65 commits from
2025-02 to 2025-09) touched:

| Where | Files | Lines |
|---|---|---|
| Shared files edited outside its own code (enum arms, match sites, registries) | 95 | ~4,400 |
| Of those, in lexer, parser, `mz-sql`, `mz-catalog`, `mz-adapter` | 22 | 2,310 |
| Of those, test, CI and Python framework files | 51 | 2,142 |
| New SQL Server-only files inside shared crates (`mz-sql`, `mz-storage-types`, testdrive) | 7 | ~1,200 |
| All Rust outside its own crate (shared edits plus those new files), across 14 crates | 50 | ~3,430 |
| New test files | 82 | 7,270 |

MySQL shows the same shape (208 shared files in its bring-up window, an upper bound). The cost is
mostly mechanical: every source adds an arm to about a dozen closed enums (`CreateConnectionType`,
`ConnectionOptionName`, `CreateSourceConnection`, `ConnectionDetails`, `Connection`,
`GenericSourceConnection`, `SourceExportDetails`, `SourceExportStatementDetails`,
`SourceReferenceClient`, `ReferenceMetadata`, `PurifiedExportDetails`, `PreparedSourceConnection`,
`StatusNamespace`) and to their match sites, plus a keyword, a builtin catalog view, an OID, a
feature flag, a stored-AST migration, and hooks in nine test frameworks.

**The runtime is duplicated too.** The three OLTP sources each re-implement the same plumbing
around `SourceRender` (`src/storage/src/source/types.rs:98-141`): per-export setup, the
"needs snapshot" test on `resume_upper == [minimum]`, rewinds and capability holds, health
initialization and halting, statistics zeroing on every worker, the probe ticker,
`offset_committed`, definite-error placement, and leader election. There are 16 such duplicated
patterns, and each copy is a place to get correctness wrong. At least 14 open or recent
negative-accumulation bugs on native sources come from upstream edge cases (DDL, backup
restore, partition switches, minimal row images, type decoding).

**Why now.** Spanner is a partitioned change stream with watermarks, a shape no native source
covers. Building it natively would repeat the census above and add a fourth copy of the runtime.
Building it on an SDK pays the generic cost once and makes the next connector cheap.

## Success Criteria

1. **Zero-touch connectors.** After the one-time plumbing lands, adding a connector changes no file
   in `src/sql-lexer`, `src/sql-parser`, `src/sql`, `src/catalog`, `src/catalog-decode`,
   `src/adapter`, `src/storage-types`, `src/storage`, `src/storage-client` or
   `src/storage-controller`. Its footprint outside its own crate is one registry line, workspace
   `Cargo.toml`/`Cargo.lock`, an mzcompose service and test directory, a CI step, and user docs.
   Baseline: 22 files in the first five of those crates and 95 shared files for SQL Server.
   Measured with `git diff --stat` over the Spanner PR series.
2. **Enforced boundary.** `mz-source-sdk` depends on no workspace crate, and every connector crate
   depends on no workspace crate except `mz-source-sdk`. A CI lint fails otherwise.
3. **Conformance.** Spanner passes the conformance kit, and the kit fails each deliberately broken
   connector in its mutation suite (at least one per contract rule).
4. **Exactly-once on the emulator.** Under emulator partition churn and repeated clusterd restarts,
   every Spanner table in Materialize equals a snapshot read at the source frontier, with no
   duplicates, gaps or negative multiplicities.
5. **No regression against native guarantees.** Upstream transactions land atomically. A table
   whose snapshot is durable is never re-snapshotted. Adding a table does not stall the others.
6. **Overhead.** Per-row adapter and conversion cost is measured against the native load generator
   with a synthetic connector. The target number is an open question.
7. **The contract is not Spanner-shaped.** A written mapping shows MySQL fits the contract through
   `AtCurrent` snapshots, without contract changes.

## Out of Scope

- Porting existing native sources to the SDK.
- The out-of-process transport. A prototype proved the design and is kept out of tree.
- The push ingest API (mentioned, not designed).
- Parallel readers and partitioned offsets (v2, sketched).
- SSH tunnels and PrivateLink for SDK connectors.
- Third-party connector code in Materialize Cloud.
- Automatic schema evolution (picking up new upstream columns).
- Console forms generated from option specs.

## Solution Proposal

### Summary

A new crate, `mz-source-sdk`, defines the contract: an object-safe control-plane trait
(`SourceConnector`, runs in environmentd), a data-plane trait (`SourceReader`, runs in clusterd),
push-style writers through which a reader reports snapshots, changes and progress, and a small
type system of its own. Connector crates depend on it and on external crates only.

Materialize implements the other side once: an adapter in `mz-storage` that implements
`SourceRender` for one new `GenericSourceConnection::Sdk` variant, and one-time generic plumbing in
the parser, planner, purification, catalog and storage types. A tiny `mz-source-connectors` crate
lists the connectors. Materialize owns all durable state: connectors receive a resume frontier,
emit changes tagged with upstream offsets plus progress, and Materialize commits offsets
atomically with the data through the existing remap and reclock machinery.

```
  environmentd                                     clusterd (one worker per source, v1)
 +-------------------------------------+          +------------------------------------------+
 | parser: TO <name>, FROM <name> (...) |          | SdkSourceConnection: SourceRender (once) |
 | planner, purification (once)         |          |   adapter: capabilities, probes, health, |
 |   validate options against specs     |          |   stats, snapshot protocol, contract     |
 |   SourceConnector::discover          |          |   checks, schema projection, retries     |
 |   SourceConnector::upstream_frontier |          |     | SourceReader (connector code)      |
 | catalog: DETAILS = generic + opaque  |          |     v                                    |
 +------------------^------------------+          +------------------^-----------------------+
                    |                                                |
                    +------------ mz-source-connectors --------------+
                                 [spanner, ...]
```

One contract, two transports. v1 runs first-party connectors in process. v2 maps the same contract
onto a versioned gRPC protocol for out-of-process connectors.

### Source classification

What an SDK must express follows from how upstreams differ. Nine axes matter:

| Axis | Values |
|---|---|
| Capture mechanism | log CDC, change-stream API, query/poll, push/webhook, message bus, ack queue, object store, versioned table, SaaS REST |
| Ordering and offsets | global total order, static partitions, partitions with split/merge lineage, opaque cursor, ack-only, none |
| Change shape | before+after images, key + new image, key + partial patch, append-only, full refresh |
| Snapshot | consistent at a chosen offset, consistent at its own offset, non-consistent, none |
| Transaction boundaries | explicit, partial (ids spread over partitions), none |
| Upstream delivery | exactly once, at least once with duplicates, lossy past retention |
| Retention | bounded log, slot-held, indefinite |
| Schema evolution | DDL in the log, DDL out of band (must poll), per-record schema, schemaless |
| Network | private database, public cloud API, public SaaS API, push endpoint |

Real systems cluster into seven shapes. The table shows what v1 covers.

| Shape | Members | Needs from the SDK | v1 |
|---|---|---|---|
| S1 Ordered log CDC | Postgres, MySQL, SQL Server, Oracle, Db2 | total-order offset, consistent snapshot, transactions | Contract fits. `ExactAt` members (Oracle flashback) work in v1. `AtCurrent` members (PG/MySQL style) need the rewind, designed here, built in v2 |
| S2 Partitioned change stream with watermarks | **Spanner**, CockroachDB, TiDB, DynamoDB Streams, Scylla, sharded MongoDB | merge partitions into a frontier, timestamp-consistent snapshot | Yes when the upstream has a global commit order (Spanner, CockroachDB resolved timestamps, TiDB). DynamoDB Streams has no global order and needs partitioned offsets (v2) |
| S3 Replayable partitioned log | Kafka, Kinesis, Event Hubs, Pulsar | per-partition offsets | v2 (partitioned offsets) |
| S4 Ack queue | Pub/Sub, SQS, RabbitMQ | commit before ack, dedupe window | v2 (needs cursor state, uses `committed`) |
| S5 Versioned table | Iceberg, Delta, Snowflake streams | offset = table version, snapshot per version | Yes (`ExactAt`, `Differential`) |
| S6 Cursor-polled API | Salesforce, HubSpot, Stripe | opaque cursor, rate limits, full refresh | v2 (opaque cursors) |
| S7 Push | webhooks, client SDK ingest | client-held offset tokens | separate push API |

S2 generalizes S1 (one partition) and S3 (no watermarks), which is why Spanner is a good first
customer. v1 deliberately implements the subset with a global total order, because a single global
frontier is enough for exactly-once in Spanner (verified on the emulator under partition churn:
0 duplicates, 0 gaps, replayed state equal to a snapshot read at the frontier).

### The contract

The crate is `src/source-sdk`. Its only dependencies are `async-trait` (already a workspace
dependency) and `serde`. Everything below is in the crate with caller-contract doc comments. This
section explains the decisions.

#### Control plane

```rust
#[async_trait]
pub trait SourceConnector: Send + Sync + 'static {
    fn info(&self) -> &ConnectorInfo;
    fn validate_config(&self, scope: OptionScope, config: &Config) -> Result<(), ConnectorError> { Ok(()) }
    async fn check_connection(&self, cx: &dyn ConnectorContext, connection: &Config) -> Result<(), ConnectorError>;
    async fn discover(&self, cx: &dyn ConnectorContext, connection: &Config, source: &Config) -> Result<Discovery, ConnectorError>;
    async fn upstream_frontier(&self, cx: &dyn ConnectorContext, connection: &Config, source: &Config) -> Result<Offset, ConnectorError>;
    async fn open(&self, request: OpenRequest) -> Result<Box<dyn SourceReader>, ConnectorError>;
}

#[async_trait]
pub trait ConnectorContext: Debug + Send + Sync {
    async fn check_address(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>, ConnectorError>;
}
```

- `info` returns name, version, capabilities (`read_only_safe`) and
  option specs for the connection and source scopes. `Capabilities` is `#[non_exhaustive]`
  and built with `Capabilities::new()`, every flag false, and setters, so that v2 can add the
  snapshot mode without breaking connectors.
- `validate_config` checks cross-option rules the specs cannot express. It runs during planning, so
  it does no I/O, and Materialize skips it when re-planning stored statements at boot, so a
  connector can tighten it without breaking existing objects.
- `discover` returns every ingestible table: a `TableRef` path, columns (name, `DataType`,
  nullable), a `ChangeShape`, and opaque versioned `Details`. It is where a connector rejects
  upstream configuration it cannot ingest correctly, with a hint. It also explains what it leaves
  out: `excluded_columns` with a reason, and `unavailable` tables with a reason and a hint, which
  `CREATE TABLE ... FROM SOURCE` shows when the user names one.
- The **context** is how Materialize lends a connector what it cannot import. `check_address`
  resolves a host and applies the deployment's network policy (`ENFORCE_EXTERNAL_ADDRESSES` in
  Materialize, permissive in the testkit), returning the addresses to connect to, so a DNS change
  between check and connect cannot bypass it. `OpenRequest` carries the same context for the
  reader.
- `upstream_frontier` serves two callers: purification pins it as each new table's snapshot
  frontier, and real-time recency uses it in place of the per-source arm in
  `src/storage-controller/src/rtr.rs:44-115`.

#### Data plane

```rust
#[async_trait]
pub trait SourceReader: Send + Sync {
    async fn upstream_frontier(&self) -> Result<Offset, ConnectorError>;
    async fn revalidate(&self) -> Result<(), ConnectorError> { Ok(()) }
    async fn snapshot(&self, tables: &[SnapshotTable], out: &mut dyn SnapshotWriter) -> Result<(), ConnectorError>;
    async fn stream(&self, from: Offset, out: &mut dyn ChangeWriter) -> Result<StreamEnd, ConnectorError>;
    async fn committed(&self, frontier: Offset) -> Result<(), ConnectorError> { Ok(()) }
}

#[non_exhaustive]
pub enum StreamEnd { UpstreamClosed }

#[async_trait]
pub trait SnapshotWriter: Send {
    async fn start(&mut self, table: TableId, frontier: Offset) -> Result<(), ConnectorError>;
    async fn schema(&mut self, table: TableId, columns: Vec<Column>) -> Result<(), ConnectorError>;
    async fn rows(&mut self, table: TableId, rows: Vec<Row>) -> Result<(), ConnectorError>;
    async fn finish(&mut self, table: TableId) -> Result<(), ConnectorError>;
}

#[async_trait]
pub trait ChangeWriter: Send {
    async fn schema(&mut self, table: TableId, columns: Vec<Column>) -> Result<(), ConnectorError>;
    async fn changes(&mut self, offset: Offset, changes: Vec<Change>) -> Result<(), ConnectorError>;
    async fn progress(&mut self, frontier: Offset) -> Result<(), ConnectorError>;
}

pub struct Change { pub table: TableId, pub kind: ChangeKind }
pub enum ChangeKind { Upsert(Row), Delete(Key), Insert(Row), Retract(Row) }
```

Why this shape:

- **Push-style writers, not returned streams.** Materialize validates every call and fails the
  offending one immediately, so a connector learns at the call site that its output was rejected.
  Writer calls are async, so awaiting one is backpressure. Calls carry batches (`rows`, `changes`)
  because `async_trait` boxes one future per call.
- **Concurrency and cancellation.** `snapshot` and `stream` run concurrently on `&self`, so adding a
  table never stalls the running tables (this matches the per-export frontiers design). Materialize
  cancels by dropping futures and opens a fresh reader after any error. Connectors cannot call
  `tokio::spawn` (`clippy.toml` disallows it outside `mz_ore::task`, and connectors cannot depend
  on `mz-ore`). Concurrency inside a connector is structured, for example with
  `FuturesUnordered`, so dropping the reader really stops the work.
- **Closing is explicit.** `stream` returns `StreamEnd::UpstreamClosed` to close the source for
  good. Every other end is an error, so a connector cannot close a source by returning early.
- **`revalidate` replaces polling loops.** Some upstream changes never appear in the feed: a
  dropped or untracked table, changed feed options. Materialize calls `revalidate` once after
  `open`, before reading, and then every `storage_source_sdk_revalidate_interval` (default 60 s).
  A definite error scoped to a table seals only that table. Calling it after `open` is what makes
  a drop that happened while no reader ran surface before the stream passes it.
- **Ingested columns.** `ReaderTable::ingested` names the columns Materialize keeps after `EXCLUDE
  COLUMNS`, in column order and always with the key, so a connector can skip reading the rest.
- **One reader per source.** The reader covers all tables in `OpenRequest::tables`. The stream
  covers all of them from one `from`. Materialize drops changes a table does not need.
- **`committed` is optional.** It tells a connector what Materialize has made durable, for upstreams
  that must release resources (a replication slot, an ack queue). It is never called in read-only
  mode and never relied on for correctness. Spanner ignores it.
- **Engine fit.** An engine that yields `(commit_ts, Vec<(table, Upsert(row) | Delete(key))>)`
  transactions and `Progress(F)` maps one transaction to one `changes(commit_ts, ...)` call and
  each progress to `progress(F)`.

#### Offsets and frontiers

`Offset(u64)` is a totally ordered upstream position, and all changes that share an offset form one
atomic unit. It maps 1:1 to `MzOffset` as the source's `FromTime`, which already satisfies every
bound on the generic render path: `SourceTimestamp`, `TotalOrder`, `FuelSize`, and a real
`UpsertSourceTime` with `Order = u64` (`src/storage-types/src/sources.rs:264-276, 428`,
`src/storage/src/upsert.rs:268-273`). The progress relation is a single `UInt64` column, as for the
load generator (`src/storage-types/src/sources/load_generator.rs:50-54`), so users see raw
upstream offsets (Spanner commit microseconds) there.

Everything else in the contract is a **frontier**, always exclusive: a snapshot at `F` holds the
changes `< F`, `stream(from)` delivers changes `>= from`, `progress(P)` promises no future change
`< P`, and `upstream_frontier() = U` says every change `< U` has committed upstream and the stream
will eventually report progress `>= U`. A resume upper is a frontier, so the adapter never adds or
subtracts one. Only the connector converts at its edge (Spanner reads a snapshot at `F - 1µs`).

`Offset(0)` is reserved because Materialize places snapshot data at `MzOffset(0)`, and "needs
snapshot" is inferred from `resume_upper == [0]`. The resume upper is the minimum while the source's
upper has not passed its as-of (`src/storage/src/storage_state/async_storage_worker.rs:178-179`), and
each source tests for it (`src/storage/src/source/postgres/snapshot.rs:403`,
`src/storage/src/source/sql_server/replication.rs:128`).

Changes arrive with non-decreasing offsets, never below the last progress. A change at offset `H`
therefore also closes every offset `< H`, which lets the adapter advance capabilities on data and
restart a failed stream from `max(last progress, open offset)` with no duplicates.

**v2 extension points.** Partitioned offsets add a `(partition, u64)` offset plus split/merge
lineage. The adapter would map partitions to dense ids so they fit `Partitioned<P, MzOffset>`
(`src/timely-util/src/order.rs:61`), since connector partition tokens are not `Copy + Extrema`.
Opaque cursors (S4, S6) attach a cursor blob to progress statements and need a durable side store
next to the remap shard. Both are additive: `Offset(u64)` connectors do not change.

#### Snapshots

Materialize pins each table's snapshot frontier `I` when the table is created (`upstream_frontier`
at purification) and stores it in the table's generic details. Pinning is what makes the output at
`MzOffset(0)` the same on every restart and replica, which is the same reason native sources pin
`initial_lsn` (`src/sql/src/pure/sql_server.rs:222-235`). Without it, a restart before the snapshot
is durable would snapshot at a later point and show one table's future next to another table's
present.

There are two snapshot modes. v1 implements only `ExactAt`, so it is implicit, and v2 adds the
mode as a capability:

- **`ExactAt` (v1).** The connector reads table `t` exactly at `I_t`. The adapter emits the rows at
  offset 0, holds `t`'s capability at 0 until `finish(t)`, starts the stream at
  `min over tables(resume upper, or I_t when snapshotting)`, and drops `t`'s changes below `I_t`.
  No rewind. Spanner, CockroachDB (`AS OF SYSTEM TIME`), Oracle (flashback) and versioned tables
  fit.
- **`AtCurrent` (designed, v2).** The connector reads `t` at some `S_t >= I_t` and reports it in
  `start(t, S_t)`, before any rows, so the adapter can stage changes concurrently. The adapter
  emits `t`'s changes in `[I_t, S_t)` at their offsets and negated at offset 0, passes changes
  `>= S_t` through, and holds `t` at 0 until both `finish(t)` and progress past `S_t`. Output at 0
  is `snapshot(S_t) - changes[I_t, S_t) = state(I_t)`. This is the native rewind
  (`src/storage/src/source/postgres/replication.rs:620-635, 736-756`) moved into the adapter. The
  concurrent-replication switch and the `oltp_source` ceiling (`src/storage/src/render.rs:286-295`)
  apply to it too.

The signature is identical in both modes, so implementing `AtCurrent` changes only the adapter.
One rule falls out: **the rewind needs full-row retractions, so an `AtCurrent` connector's tables
must be `Differential`**. An `Upsert` table's input is a sequence of commands, not diffs. Replaying
changes in `[I, S)` over a snapshot taken at `S` would persist wrong intermediate states for keys
changed after each binding. The adapter must reject the combination at discovery.

#### Change shapes

Declared per table at discovery.

- **`Upsert { key }`.** Key plus full new row, key-only delete. Materialize's upsert state derives
  retractions, so updates or deletes of unseen keys are harmless. This is the preferred shape:
  connector-supplied retractions are where native sources go negative.
- **`Differential { key }`.** Full-row inserts and retractions, for upstreams with full before
  images. The optional key is declared to the optimizer, unchecked.

**Ties.** The upsert operator picks the winner per key by `FromTime`, and an equal `FromTime` gives
a nondeterministic winner (`src/storage/src/upsert.rs:722-737`). Spanner can produce equal commit
timestamps for different transactions. The contract says the change sent last wins, and the
connector must send changes in a deterministic order (Spanner sorts by transaction id and record
sequence). The adapter implements it by buffering each offset of an `Upsert` table until the offset
closes and keeping the last change per key. The buffer holds at most the largest single offset's
changes, which the upsert operator also holds until its input frontier passes the offset.
`Differential` changes need no buffer: equal-time inserts and retractions consolidate.

**Mapping onto the upsert envelope.** The `Default` upsert style prepends the key columns to the
value (`src/storage/src/render/sources.rs:600-606`), which would reorder an upstream table whose key
is not its leading columns. The Debezium style already keeps the key for identity only and uses the
full row as the value (`src/storage/src/render/sources.rs:591`). SDK tables use that behavior,
either through that style or a small `FullRow` style, so Materialize column order matches upstream.

#### Options

A connector declares `OptionSpec { name, ty, required, default, unsafe_only, description }` per
scope. Types are `Text`, `Int`, `Bool`, `Duration` and `Secret` (only
`SECRET name` accepted). The generic SQL is:

```sql
CREATE CONNECTION c TO spanner (PROJECT = 'p', INSTANCE = 'i', DATABASE = 'd', CREDENTIALS = SECRET key);
CREATE SOURCE s FROM spanner CONNECTION c (CHANGE STREAM = 'cs');
CREATE TABLE t FROM SOURCE s (REFERENCE "orders");
```

The generic planner validates names, types and required options against the spec, applies
defaults, and enforces `unsafe_only`. Redaction does not need the spec: the parser
cannot see specs, so redacted display hides every literal in a generic option list, and secrets
print only catalog names. Documentation for each connector's options is generated from
the spec. Values reach the connector as a `Config` of resolved, typed values, with secrets wrapped
in `Secret` (redacting `Debug`, no `Display`). Spec evolution follows from boot-time re-planning:
options can be added only as optional or with a default, and never removed or retyped.

#### Type system

The SDK owns `DataType` and `Value` so connectors never see `SqlScalarType` or `Datum`. One adapter
module maps them:

| `DataType` | `Value` | Materialize type |
|---|---|---|
| `Bool`, `Int16`, `Int32`, `Int64` | native | `boolean`, `int2`, `int4`, `int8` |
| `Float32`, `Float64` | native, NaN and infinities allowed | `float4`, `float8` |
| `Numeric { precision, scale }` | decimal text | `numeric` with `max_scale = scale`. More than 39 digits is a row error |
| `Text`, `Bytes` | `String`, `Vec<u8>` | `text`, `bytea` |
| `Date`, `Time` | days since epoch, nanos since midnight | `date`, `time` |
| `Timestamp`, `TimestampTz` | seconds + nanos | `timestamp`, `timestamptz`, nanos truncated to the microsecond, toward negative infinity |
| `Interval` | months, days, micros | `interval` |
| `Uuid`, `Jsonb` | 16 bytes, JSON text | `uuid`, `jsonb` |
| `Array(T)` | `Vec<Value>` | `T[]` (one dimension, nullable elements) |
| `Unsupported { upstream_type }` | `Text` | only through `TEXT COLUMNS`, else purification rejects it |

A value Materialize cannot represent (numeric overflow, out-of-range timestamp, invalid JSON) is a
**row error**, not a table error. For `Upsert` tables it becomes a keyed value error that a later
valid change to the key retracts (`src/storage/src/render/sources.rs:617-646`). For `Differential`
tables the error carries the row's diff, so retracting the row retracts the error.

#### Schema policy

The table schema is frozen at creation: the discovered columns, the ingested subset after
`EXCLUDE COLUMNS`, `TEXT COLUMNS`, and the key. Rows are positional against the table's current
row schema, which starts as the discovered columns. When the upstream changes, the connector calls
`schema(table, columns)` before sending rows in the new shape. The adapter maps declared columns to
ingested columns by name, once per declaration:

| Upstream change | Result |
|---|---|
| New column | ignored |
| Excluded column changes or disappears | ignored |
| Ingested column disappears | definite error for the table, at the offset of the first row in the new shape |
| Ingested column changes `DataType` | definite error for the table |
| `NOT NULL` column receives a null | row error |

This replaces per-connector projection code, and it matches the native policy that incompatible
upstream changes error the affected table. Picking up new columns means recreating the table in
v1.

#### Error model

`ConnectorError { kind, scope, message, detail, hint, cause }`, with `kind` one of `Transient`,
`Definite` or `Internal`, and `scope` either `Source` or `Table(id)`. The message says what is
wrong, and the hint says what to do. A contract violation that the adapter's writers detect is an
`Internal` error whose message names the broken rule.

| Category | Raised by | Materialize does | User sees |
|---|---|---|---|
| Transient | connector | report stalled, drop the reader, back off, reopen, resume the stream from the emitted frontier. During a snapshot, restart the ingestion, because rows already emitted at offset 0 cannot be withdrawn | `stalled` status with message and hint |
| Definite, table | connector, or adapter for schema incompatibility | write the error into the table's error collection at a bound offset at or past its resume upper, then stop ingesting it while still advancing its frontier, as PG's per-export seal does (`src/storage/src/source/postgres/replication.rs:829-862`) | the table errors on read |
| Definite, source | connector | the same for every table, then close the reader | every table errors |
| Row error | adapter (value conversion) | keyed or diffed error, retractable | that row errors until it changes |
| Internal error or contract violation | connector (`Internal`, a bug it detected), adapter writers, or a connector panic | halt with backoff, write nothing durable | `stalled`, naming a connector bug |
| Control-plane error | connector | return to the DDL statement | SQL error with detail and hint |

Errors from `open`, `revalidate` and the reader's `upstream_frontier` are handled like stream
errors. Errors from `committed` are logged and the next frontier retries, except internal errors
and contract violations, which halt. With no tables, a reader opened with none is the probe, and
any error other than a bug is transient, since there is nothing to seal.

Transient errors never enter the data. Every `Err` in a source data collection is definite and
permanent (`src/storage/src/source/source_reader_pipeline.rs:357-391`), so classification is the
connector's most important correctness duty after determinism.

**Pushback on "contract violations are definite errors".** I propose violations halt the source
instead. A definite error must be a deterministic function of upstream input, identical on every
replica and after every restart. A violation is a function of connector code: during a rolling
upgrade, two replicas running different connector versions would disagree, and after a fix the
error would remain baked into the data, forcing users to recreate tables. Halting writes nothing
durable, and a connector release recovers without a re-snapshot. The cost is that a deterministic
violation stalls the whole source rather than one table. A per-table stall (hold the table's
capability and report it stalled) is possible with per-export capabilities, but it pins the
source's resume point until upstream retention runs out, so it is left as an open question.

Connector panics would abort clusterd, because Materialize's panic handler aborts the process
(`src/ore/src/panic.rs`). The adapter polls connector futures under
`mz_ore::future::FutureExt::ore_catch_unwind` (`src/ore/src/future.rs:91-96`) and treats a panic as
an internal error (`src/storage-types/tests/sdk_connector_isolation.rs`). Tasks that a connector's
client libraries spawn with `tokio::spawn` run outside it, so a panic in one still aborts the
process.

#### Decisions from building v1

Building the conformance kit, the adapter, the control plane and the Spanner connector found
these footguns. v1 fixes all of them before anything is persisted in production.

| Change | Why |
|---|---|
| `stream` returns `StreamEnd` | Wrapping an engine channel made `Ok(())` the natural return when the channel closed, which closed the source for good (friction W1) |
| `ErrorKind::Internal` | Decode failures and protocol surprises had to be reported as transient, which hid connector bugs behind retries (W2) |
| `revalidate`, called by the adapter | Each connector wrote its own drift-polling loop, and the kit's `drop_table` check passed only because a restarted reader checked its tables (W3, kit round 2 item 20) |
| `ReaderTable::ingested`, `Discovery::excluded_columns` and `unavailable` | Readers fetched excluded columns, and `CREATE TABLE` on an untracked table said only "not found" (W4, round 2 item 15) |
| `ConnectorContext` | Connectors could not apply Materialize's network policy, so the gRPC prototype's `URL` bypassed it (control-plane review major 2) |
| Documented: errors outside `snapshot` and `stream`, order within an offset, the offset memory bound | Behavior the adapter already had, but the docs did not state (storage friction 13, 14, 16, W9) |
| Testkit: `Upstream` is not `Send`, `read_table` is checked against the workload, `assert_passed_except` | Upstream clients with non-`Send` futures needed a thread per call, a shared decoding bug passed both sides, and skipped checks passed silently (W11, W12) |
| Timestamps truncate | Rounding turned Spanner's maximum timestamp into year 10000 and could cross second, day and year boundaries |

v1 also leaves out what nothing uses yet. Each can return in v2 without breaking connectors:

| Left out | Why |
|---|---|
| `SnapshotMode` and its `AtCurrent` mode | Materialize cannot run `AtCurrent` yet, and a mode the kit accepts but storage refuses certifies connectors that fail in production. `ExactAt` is implicit |
| `ConnectorContext::spawn` | No connector needs it, and work merged into the reader's own futures stops when the reader drops. Only Materialize implements the trait, so adding a method breaks no connector |
| `ErrorKind::ContractViolation` | Every consumer handled it as `Internal`, and the writers detect violations from their own state, not from the kind a connector returns |
| `Connection`-typed options, list values, table-scope options | Planning can use none of them. A value is a literal or `SECRET <name>`, and `OptionType` and `ConfigValue` are `#[non_exhaustive]` so v2 can add types |

The prototype's gRPC protocol carries v1 as its only revision, since no server speaks an older
one.

### What the adapter owns

Connector authors never see any of this. It is written once in `mz-storage`.

- **Operators.** One `SourceRender` impl for `SdkSourceConnection` with `type Time = MzOffset`.
  Operators built with `build_fallible`, futures wrapped in `SignaledFuture` for the busy signal,
  output through `SharedFuel`. Per-export outputs and capabilities. `SourceExportDetails::None`
  skipped.
- **Isolation.** The reader runs on its own task (`mz_ore::task`), bridged to the timely operator by
  a bounded channel. A blocking or slow connector cannot stall the worker thread, and the channel's
  byte bound is the backpressure that writer calls await.
- **Resumption.** Decode resume uppers. "Needs snapshot" from `resume_upper == [0]`. Choose the
  stream start as the minimum over tables. Drop changes below each table's own threshold.
- **Snapshot protocol.** Emit at offset 0, hold capabilities, `ExactAt` now, `AtCurrent` rewinds
  later. Await `start_signal` after downgrading to the resume upper so upsert rehydration finishes
  first (`src/storage/src/source/kafka.rs:432`).
- **Progress.** A probe ticker on `timestamp_interval` from `upstream_frontier()`, independent of
  data, keeping the maximum seen. With no tables, probes alone advance the source and `stream` is
  not called.
- **Contract checks.** The writer state machines in the next section.
- **Value pipeline.** Schema projection, type conversion, row errors, `TEXT COLUMNS` rendering with
  Materialize's own text output, per-offset upsert deduplication, building `SourceMessage`s.
- **Errors and health.** Classification as in the table above, one `StatusNamespace::Sdk` with the
  connector name in messages, `Running` only after the first successful snapshot start or
  progress, definite-error placement at bound offsets.
- **Statistics.** `offset_known` from probes, `offset_committed` from `ResumeUppers::exports`
  (resolving the `TODO(maz)` at `src/storage/src/source/types.rs:71-74` for SDK sources),
  `snapshot_records_staged` counted, every gauge set on every worker, generic metrics labeled by
  connector name.
- **Side effects.** `committed()` from `ResumeUppers::source`, never in read-only mode.
  `supports_read_only` from `read_only_safe`.
- **One replica.** Every SDK source reports `prefers_single_replica`, so a multi-replica cluster
  runs it on one replica. Replicas must write the same data, and a definite error from a timed
  `revalidate` ends a table at the frontier that reader's stream has reached, which differs
  between replicas. Readers on every replica need that error placed at an offset the upstream
  decides.
- **Revalidation.** `revalidate` after `open` and on the `storage_source_sdk_revalidate_interval`
  timer.

### One-time control-plane plumbing

Each closed enum gets one `Sdk` arm whose body delegates to the registry, instead of one arm per
source.

- **Parser.** `CREATE CONNECTION c TO <ident> (...)` and `CREATE SOURCE ... FROM <ident> CONNECTION c
  (...)` fall back to an identifier where `expect_one_of_keywords` is used today
  (`src/sql-parser/src/parser.rs:2674, 3758`). Generic options: the name is the maximal run of words
  before `=`, `,` or `)`, and `=` is mandatory with a value, which removes the ambiguity of
  multi-word names with bare-word values. A value is a literal or `SECRET <name>`.
  `ALTER CONNECTION` rejects connections to a connector, because no option can change after
  creation. No new keywords per connector. The registry
  rejects connector names in the parser's `BUILTIN_CONNECTION_TYPE_KEYWORDS` (`KAFKA`, `POSTGRES`
  and the other built-in types), and a parser test fails when the parser reads a keyword as a
  built-in type that the list lacks. The `Sdk` display form must round-trip, since `create_sql` is
  re-parsed at every boot.
- **Storage types.** `Connection::Sdk { connector, options }` holding secrets as `CatalogItemId`s
  and connections through a new `ConnectionAccess` associated type, `GenericSourceConnection::Sdk`,
  `SourceExportDetails::Sdk`, and one `oneof` arm `sdk = 6` in `ProtoSourceExportStatementDetails`
  carrying `connector`, the `TableDesc`, the pinned frontier, and text/exclude columns. Materialize
  versions this envelope. The connector versions its own `Details` bytes, so connector upgrades never
  need adapter migrations like `ast_rewrite_sql_server_constraints`
  (`src/adapter/src/catalog/migrate.rs:865-942`). `AlterCompatible` compares the generic envelope.
- **Planner and purification.** `ConnectionDetails::Sdk`, spec validation in place of the static
  allow-lists (`src/sql/src/plan/statement/ddl/connection.rs:115-230`), and one arm each in create
  source, add table, refresh references, table-from-source, progress desc and `SHOW CREATE`.
  Column definitions and constraints come from `relation_desc_into_table_defs`, which other
  sources use too. Purification calls `discover` and `upstream_frontier` but not
  `check_connection`, because `discover` connects with the same options and fails the same way.
  Purification, connection validation and real-time recency call connectors through one wrapper,
  `call_connector`, which turns a panic into an internal error and fails a call after 60 s as
  transient. SDK sources support only `CREATE TABLE ... FROM SOURCE`, so the old-syntax migration
  needs no arm.
- **Catalog.** `mz_sources.type` and `mz_connections.type` are the connector name
  (`src/catalog-decode/src/create_sql.rs:312-320`). One generic builtin view of SDK table
  references replaces per-source views, so connectors add no builtins or OIDs.
- **Dependencies.** `mz-sql` and `mz-storage-types` depend on `mz-source-sdk` only and look
  connectors up in its process-wide registry, which every binary that plans or runs sources fills
  at startup. Only the binaries depend on `mz-source-connectors`, so editing a connector never
  recompiles `mz-sql`. `ci/test/lint-deps.toml` enforces it.

### Registry

```rust
// src/source-connectors/src/lib.rs
static CONNECTORS: &[&dyn SourceConnector] = &[&mz_source_spanner::CONNECTOR];

pub fn install() {
    mz_source_sdk::registry::install(CONNECTORS);
}
```

An explicit static list in the `mz_dyncfgs::all_dyncfgs` style. `inventory` or `ctor` would risk a
connector being linked into one binary but not the other (`src/dyncfgs/src/lib.rs:20-26`), and
environmentd plans what clusterd renders. Each binary installs the list in
`mz_source_sdk::registry` at startup. A lookup before that panics, because an empty registry would
report every stored object's connector as unknown. A unit test runs `ConnectorInfo::validate`, which
also rejects reserved option names (`DETAILS`, `TEXT COLUMNS`, `EXCLUDE COLUMNS`) and endpoint
options outside unsafe mode, plus the checks across connectors in
`mz_source_connectors::validate`: unique names and no keyword collisions. A connector cannot be removed while catalog objects use it, because boot re-plans them.
It is kept as a stub that plans but refuses to open.

### Feature gating and tiers

One dyncfg, `enabled_source_connectors`, a comma-separated list of connector names, checked at the
two sites SQL Server's flag used: connection planning and purification. It is bypassed whenever
the catalog re-plans a stored statement, which it does without a plan context or with
`PlanContext::replanning` set, as `enable_for_item_parsing` does today. A single list needs no
per-connector flag registration in mzcompose or parallel-workload, which would otherwise be one
more per-connector touch point. **The production default (empty, meaning off) is a product
decision to confirm.**

Tiers matter once others write connectors. v1 has one tier, Materialize-built. v2 adds Certified
(passes the kit, reviewed, named maintainer) and Custom (customer or field owned, sandboxed,
guarantee shown as declared, not certified), with an archive policy for unmaintained connectors.
The tier lives in the registry entry, not in connector code.

### Transports

**v1, in process.** Registry entries are `&'static dyn SourceConnector`. The adapter calls the
reader on its own task as described above.

**v2, out of process.** A versioned gRPC protocol maps the traits one to one, so a connector
can run in any language and in its own process. A prototype was built, and the conformance suite
passed through it. It is kept out of tree until out-of-process connectors are scheduled, and the
rest of this section records its design.

- The protocol is package `materialize.source.v1`. Each async method is a unary RPC, and each
  writer is a server stream with one event per writer call.
- The bridge is an ordinary `SourceConnector`, registered as `grpc`, that calls a remote server.
  The adapter drives and validates it like any in-process connector.
- A Python SDK sits on the protocol. An author subclasses `Connector` and `Reader`, writes
  through `SnapshotWriter` and `ChangeWriter`, and calls `serve`. A connector receives the
  source's `CONFIG` parsed from JSON. The writers check only what encoding needs, and Materialize
  checks the contract as for any connector.

```proto
service SourceConnector {
  rpc Info(InfoRequest) returns (InfoResponse);
  rpc CheckConnection(CheckConnectionRequest) returns (CheckConnectionResponse);
  rpc Discover(DiscoverRequest) returns (DiscoverResponse);
  rpc UpstreamFrontier(UpstreamFrontierRequest) returns (UpstreamFrontierResponse);
  rpc Open(OpenRequest) returns (OpenResponse);
  rpc ReaderFrontier(ReaderFrontierRequest) returns (ReaderFrontierResponse);
  rpc Revalidate(RevalidateRequest) returns (RevalidateResponse);
  rpc Snapshot(SnapshotRequest) returns (stream SnapshotResponse);
  rpc Stream(StreamRequest) returns (stream StreamResponse);
  rpc Committed(CommittedRequest) returns (CommittedResponse);
}

// Test only: lets the conformance suite change and read a remote upstream.
service ConformanceUpstream { ... }
```

The protocol makes these choices:

- **Errors are data.** Unary responses carry an optional `Error`, and streams end with an `end` or
  `error` event. `ErrorKind` has `TRANSIENT`, `DEFINITE` and `INTERNAL`, so a remote cannot claim
  a contract violation. A non-OK status other than a reader call's `NOT_FOUND` (below), a missed
  deadline, or a stream that ends without a terminal event is transient. An `end` event carries a
  reason, and one without a known reason is internal.
- **Servers keep readers.** Materialize names each reader with a random id. `Open` carries the
  full `Reader`, which is Materialize's `OpenRequest`, and later reader calls carry only the id,
  so one server-side reader serves the snapshot and the stream. A server that holds no reader for
  the id, after a restart or behind a load balancer, answers `NOT_FOUND`, and Materialize makes
  the call again with the full `Reader`. `Open` lets a server reject a reader early.
- **Versions are negotiated.** `Info` takes the client's version range and returns the chosen
  version, or 0, with the remote's name, version and capabilities. Later calls carry the version
  in a `materialize-protocol-version` header. Materialize speaks revision 1 only.
- **Violations cancel the call.** Materialize checks every event with the same `validate` checkers
  as in process. On a violation the bridge stops reading and drops the stream, which cancels it on
  the server. A message the bridge cannot decode is a violation too.
- **Backpressure is HTTP/2 flow control.** Each reader gets its own channel with a 2 MiB stream
  window and an 8 MiB connection window, so a stalled `Stream` cannot starve a `Snapshot`.
- **Liveness is bounded.** Unary calls have a 30 s deadline. Streams ask the server for a
  heartbeat every 5 s while idle, and the bridge fails a stream that is silent for six intervals.

The remote's options are opaque to Materialize in the prototype. The remote receives the source's
`CONFIG` JSON unchanged and declares no options of its own. Planning sees only the `grpc` entry's
capabilities, which do not set `read_only_safe`, whatever the remote reports in `Info`.

Guard rails in the prototype:

1. **Unsafe mode only.** Materialize connects to `URL` from `environmentd` and from replicas, so a
   user-chosen address could reach internal services. The bridge resolves the URL's host through
   `ConnectorContext::check_address` and connects only to the vetted addresses, but `URL` stays
   unsafe-only until the rest of the list below is done.
2. **Authentication.** `TOKEN` names a secret that the bridge sends as a bearer token on every
   call. The Python server compares it in constant time.
3. **TLS.** `https://` URLs use TLS with the system roots. Plaintext needs the unsafe-only
   `INSECURE` option.
4. **Deadlines and limits.** Every call has a deadline, and messages are capped at 4 MiB in both
   directions. The SDK batches rows at about 1 MiB.
5. **Validation stays in Materialize.** Remote names, types, rows, and frontiers are untrusted. The
   bridge forwards them unchanged into the same `validate` paths as native connectors and fixes
   nothing.

Before this ships outside unsafe mode:

- **Network policy for tunnels.** `ConnectorContext` vets direct connections. SSH tunnels and
  PrivateLink need the same hook.
- **Placement.** Either the customer hosts the server, and owns its availability and reachability,
  or Materialize hosts it in a sandbox, which needs isolation, resource limits, egress policy, and
  an image supply chain. The tiers above may map to these.
- **Reachability.** Customer-hosted servers in private networks need PrivateLink or SSH tunnel
  connections on the `grpc` connection, through the network policy hook.
- **Compatibility policy.** Which versions Materialize supports and for how long, additive-only
  proto evolution enforced by `buf breaking`, and how an unsupported server is reported.
- **Remote identity in the catalog.** One `grpc` entry hides the remote's options and
  capabilities from planning. Production needs per-remote entries, or a catalog object for the
  remote, so its options are planned and validated like a native connector's. Its secrets would
  then travel in the protocol, which makes TLS mandatory.
- **Remote text.** Error messages from a remote reach users, and definite errors persist them, so
  they need length and character limits.
- **mTLS and custom CAs**, and token rotation.

**Push ingest API (future).** A separate, cheaper public API: clients push rows into a named channel
with a client-held offset token, and Materialize stores the token atomically with the data so a
restarted client resumes exactly once, in the style of Snowpipe Streaming and BigQuery committed
streams. It would reuse this crate's type system and error model, but not the reader contract.

### Guard rails

1. **Crate boundary lint.** A `bin/lint` check over `cargo metadata`: `mz-source-sdk` has no
   workspace dependencies and only allowlisted external ones, and every package under
   `src/source-*` other than the registry has no workspace dependency except `mz-source-sdk`, plus
   `mz-build-tools` in build scripts, which `deny.toml` requires for `protoc`. The existing
   `clippy.toml` bans on `tokio::spawn` then force structured concurrency in connectors.
2. **Runtime contract enforcement.** The checkers in `mz_source_sdk::validate` (`SnapshotChecker`,
   `ChangeChecker`), used by both the adapter and the conformance kit, so the rules have one
   implementation. It checks:
   offset 0 or decreasing offsets, changes below the last progress, decreasing progress, unknown or
   unrequested tables, change kinds that do not match the table's shape, row arity and
   `DataType::admits` against the current row schema, key arity and types, duplicate column names
   in a schema declaration, snapshot protocol order (start, then schema and rows, then finish),
   snapshots at a frontier other than the requested one, and `snapshot` returning with tables
   unfinished. The reference driver also checks what needs a table's contents, distinct keys in an
   `Upsert` snapshot and non-negative `Differential` counts, which the adapter skips because it
   would hold those contents in memory.
3. **Conformance kit.** Below. Passing it gates a connector's registry entry.
4. **Gating and tiers.** As above.
5. **Resource limits.** The bounded channel caps bytes in flight per reader. Batch sizes are
   bounded. The per-offset upsert buffer is exported as a metric, with a high-water log line, and
   its bound is the largest upstream transaction. One reader per source, on one replica.
6. **Panic isolation.** `ore_catch_unwind` around connector futures.

### Limitations of v1

- One reader per source on one worker. Spanner's `PartitionQuery` splits run on that worker only.
- `ExactAt` only. `AtCurrent` is designed, and adding it changes only `Capabilities` and the
  adapter.
- Total-order offsets only. No partitioned offsets or opaque cursors.
- First-party, in-process connectors only.
- No `Connection`-typed options, so a connector cannot yet reuse an existing
  `CREATE CONNECTION ... TO GCP` (or AWS) object. No table-scope options either.
- Public endpoints only: no SSH tunnels or PrivateLink.
- Schemas are frozen at table creation. New upstream columns need the table to be recreated.
- `CREATE TABLE ... FROM SOURCE` only. No subsource syntax and no `INCLUDE` metadata columns.
- A transient error during a snapshot restarts the ingestion, and the snapshot restarts with it.
- A deterministic contract violation stalls the whole source.
- No snapshot size estimate, so `snapshot_records_known` stays 0.
- Connectors cannot export their own metrics.
- An `ExactAt` table's snapshot must be readable at its pinned frontier. For Spanner, the snapshot
  must finish within the database's `version_retention_period` (default 1 hour) after the table is
  created.
- One upstream offset (for Spanner, one commit timestamp) must fit in memory. The adapter holds an
  offset's converted changes until the offset is complete, up to `storage_source_sdk_max_offset_bytes`
  (default 1 GiB). A larger offset stalls the source until the bound is raised. Spanner limits a
  commit to 100 MB, well below the default.

### Spanner on the SDK

The engine (client, exact-timestamp snapshot, change-stream partitions and frontier) lives in
`src/source-spanner` and is wrapped in these traits.

| Contract | Spanner |
|---|---|
| Connection options | `PROJECT`, `INSTANCE`, `DATABASE` (required text), `CREDENTIALS` (secret holding a service-account key JSON), `EMULATOR HOST` (text, unsafe only). `validate_config`: exactly one of `CREDENTIALS` and `EMULATOR HOST`. Planned: `GCP CONNECTION` once `Connection`-typed options exist, and `DATABASE ROLE` for fine-grained access control |
| Source options | `CHANGE STREAM` (required text) |
| Capabilities | `read_only_safe` |
| Offset | commit timestamp in microseconds since the Unix epoch. Never 0. Fits `u64` |
| Atomic unit | one transaction, or several transactions with the same commit timestamp |
| `upstream_frontier` | strong `SELECT CURRENT_TIMESTAMP()` plus 1µs. Server time only: the emulator VM clock ran about 70 ms behind the host |
| `snapshot(t, F)` | `BatchReadOnlyTransaction` at `read_timestamp = F - 1µs`, `PartitionQuery` per table, `start(t, F)`, rows, `finish(t)` |
| `stream(from)` | `READ_<cs>(start_timestamp => from, partition_token => NULL)`. The start is inclusive, which matches frontier semantics |
| Frontier | per partition `F_p`: data at `C` gives `max(F_p, C)`, heartbeat `H` gives `max(F_p, H + 1µs)`, child record at `S` gives `max(F_p, S)` and registers children at `S`. Global `G = min` over live and registered partitions. Release transactions with `commit_ts < G` sorted by `(commit_ts, server_transaction_id, record_sequence)`, then `progress(G)`. A partition reads at most `read_ahead` (10 s of commit time) past `G`. Past that, its query is cancelled and reopened once `G` catches up, which bounds buffered records during catch-up |
| Shape | `value_capture_type = NEW_ROW`, `Upsert { key = primary key }`. INSERT and UPDATE become `Upsert(keys + new_values)`, DELETE becomes `Delete(keys)` |
| Schema | each record's `column_types`. When it differs from the last declared schema for the table, `schema()` |
| Restart | any non-resumable partition error is transient. A new reader resumes from the adapter's frontier with a NULL token, with no dedupe state |

Type mapping: `BOOL` to `Bool`, `INT64` to `Int64`, `FLOAT32`/`FLOAT64` to `Float32`/`Float64`,
GoogleSQL `NUMERIC` to `Numeric { 38, 9 }`, PG-dialect `numeric` to unbounded `Numeric`, `STRING`
to `Text`, `BYTES` to `Bytes` (base64 in the stream), `DATE` to `Date`, `TIMESTAMP` to `TimestampTz`
(nanoseconds preserved, truncated by the adapter), `JSON`/`jsonb` to `Jsonb`, `UUID` to `Uuid`,
`ARRAY<T>` to `Array(T)`, `PROTO` and `ENUM` to `Unsupported`. Spanner has no `INTERVAL` column type.

Discovery reads `information_schema.change_streams`, `_options`, `_tables` and `_columns`, and
rejects with a hint: a capture type other than `NEW_ROW` or `NEW_ROW_AND_OLD_VALUES`, any
`exclude_*` option set, `allow_txn_exclusion = true` (writers could hide transactions), and
`partition_mode = MUTABLE_KEY_RANGE` (a different record protocol). It returns only tables the stream
tracks, and only tracked columns that are not generated and not `TOKENLIST`, and reports the rest as
unavailable tables and excluded columns with reasons. Generated columns are absent from the stream,
so including them would make every row miss an ingested column. In a PostgreSQL-dialect database,
tables in the default schema are `public.<table>`, and a reference may leave out `public`. The
reader's `revalidate` re-checks the same views and raises a definite error when a table leaves the
stream or the options change, because those changes are silent in the stream itself.

Spanner-specific definite errors: resume point past change-stream retention (`OUT_OF_RANGE`, source
scope), stream dropped (`NOT_FOUND`, source scope), table untracked (table scope), and version GC
during a snapshot (table scope, hint: raise `version_retention_period`, then recreate the table).

## Testing strategy

**Unit tests** in `mz-source-sdk` cover spec validation, `DataType::admits` and the config getters.

### Conformance kit

`mz_source_sdk::testkit`, behind the crate's `testkit` feature, so connector crates can use it in
tests without crossing the boundary. It runs on Tokio, without timely or persist. The contract
rules live in `mz_source_sdk::validate`, which is always compiled and which the adapter uses too.

```rust
/// What Materialize's adapter does with a connector: opens readers, snapshots tables that have
/// committed nothing, streams from the smallest resume frontier, checks every writer call with
/// `validate`, and commits each table as its frontier advances. Uncommitted output is dropped
/// with the reader, so the next run resumes as Materialize does after a restart.
pub struct Driver<'a> { /* ... */ }
impl<'a> Driver<'a> {
    pub fn new(connector: &'a dyn SourceConnector, connection: Config, source: Config,
        options: DriverOptions) -> Self;
    pub fn add_table(&mut self, table: ReaderTable, snapshot_frontier: Offset)
        -> Result<(), Violation>;
    /// Runs readers until a frontier, the upstream frontier, or a number of writer calls,
    /// retrying transient errors.
    pub async fn run(&mut self, until: Until) -> Result<RunReport, RunError>;
    pub fn frontier(&self) -> Offset;
    pub fn contents(&self, table: TableId) -> Vec<Row>; // last row per key, or a multiset
    pub fn contents_at(&self, table: TableId, frontier: Offset) -> Option<Vec<Row>>;
    pub fn error(&self, table: TableId) -> Option<ConnectorError>;
    pub fn log(&self, table: TableId) -> BTreeMap<Offset, Effect>; // net effect per offset
}

/// Per-connector hooks to drive the upstream, implemented next to each connector's tests.
#[async_trait(?Send)]
pub trait Upstream {
    async fn apply(&mut self, txn: &[Mutation]) -> Result<(), String>;
    /// The oracle: the table's current contents, read independently of the connector.
    async fn read_table(&mut self, table: &TableDesc) -> Result<Vec<Row>, String>;

    // Optional. Each defaults to `UpstreamError::Unsupported`, which skips the checks that need it.
    async fn apply_tied(&mut self, txns: &[Vec<Mutation>]) -> Result<(), UpstreamError>;
    async fn add_column(&mut self, table: &TableRef, column: &Column) -> Result<(), UpstreamError>;
    async fn drop_column(&mut self, table: &TableRef, column: &str) -> Result<(), UpstreamError>;
    async fn drop_table(&mut self, table: &TableRef) -> Result<(), UpstreamError>;
    async fn fail_reads(&mut self, reads: usize) -> Result<(), UpstreamError>;
}

pub async fn conformance::run_all(connector: &dyn SourceConnector, connection: &Config,
    source: &Config, upstream: &mut dyn Upstream) -> Report;
```

`run_all` discovers the tables, writes a seeded random workload through `Upstream`, reads the
ground truth after every transaction, and pins the snapshot frontier between the first
transactions and the rest. It then drives the connector with fresh `Driver`s. Each check passes,
fails naming the table, offset and broken rule where it can, or is skipped with a reason:

| Check | Property |
|---|---|
| `discovery` | Connector info and discovered tables are well formed. |
| `workload` | The upstream accepts the workload and reads back what it wrote, and the connector reports an upstream frontier. |
| `snapshot` | Each snapshot equals the ground truth at its frontier. |
| `snapshot_and_stream` | Snapshot plus stream equals the ground truth after the workload. |
| `upstream_frontier` | Progress reaches the upstream frontier the reader reports. |
| `atomicity` | Every frontier exposes the state after whole transactions only. |
| `determinism` | A second reader commits the same changes at the same offsets. |
| `resume` | Restarting at every progress frontier, or mid-snapshot, commits the same changes. |
| `transient_errors` | Readers failed by injected transient errors recover to the same result. |
| `upstream_faults` | Failing upstream reads surface as transient errors, never definite ones. |
| `ties` | Transactions at one offset follow the last-sent rule, the same way in every reader. |
| `add_column` | An added column is ignored, also by readers that restart after it. |
| `drop_column` | Dropping an ingested column is a definite error for that table only. |
| `drop_table` | Dropping a table is a definite error for that table only. |

After every transaction, the suite compares `read_table` with the mutations it applied, so a value
that both the connector and `read_table` decode wrongly fails. `Report::assert_passed_except` names the
checks the upstream cannot support and requires every other one, so an upstream hook that goes missing
fails the test instead of skipping.

The last five need the optional `Upstream` methods. All but `upstream_faults` continue the first
reader, the way a running source sees these changes. Not covered by the suite: retyped columns,
dropping the upstream object a source reads as a whole, and extreme values, which connector tests
own. A table added to a running reader is covered by a driver test.

The kit also ships `testkit::mock`, an in-memory upstream and connector that supports both change
shapes and every optional `Upstream` method. It is the template for new
connectors, the subject of the adapter's own tests in `mz-storage` (real timely, in-memory
persist), and the base of a **mutation suite**: `Fault` variants that each break one rule
(duplicated, dropped or split changes, offset 0, regressing offsets, wrong arity, nondeterministic
order, stalled progress, wrong snapshot frontier, resume gaps, reversed tie order, undeclared
schema changes, a dropped table reported for the whole source, transient faults reported as
definite). The kit's own tests show it fails every one, at the check and rule the fault breaks.

### End to end

- **`test/spanner-cdc`** (mzcompose) against `gcr.io/cloud-spanner-emulator/emulator`, which ships a
  native arm64 image and supports change streams, exact-timestamp reads and `PartitionQuery`.
  Testdrive files cover connection validation, snapshot, streaming, types, schema changes, untracked
  tables and statistics. Upstream DML runs from a Python helper in the composition rather than a new
  testdrive action. A Python workflow runs a random multi-table workload through emulator partition
  churn (splits, merges and moves about every 20 s) while killing clusterd, then compares every table
  to a snapshot read at the source frontier. This is success criterion 4.
- **Real Cloud Spanner, nightly**, with credentials from the environment as `test/gcp` does, for
  what the emulator cannot show.
- Platform checks, 0dt and parallel-workload hooks come later through one connector-parameterized
  driver, not per-connector code in each framework.

### Production edge cases

| Case | Expected | Emulator |
|---|---|---|
| ADD COLUMN on a tracked table | ignored | yes |
| DROP COLUMN that is ingested | definite, table | yes |
| Column type change | transparent if the `DataType` is unchanged, else definite | yes |
| Table removed from the stream, `DROP FOR ALL` | silent in the stream, caught by `revalidate`, definite | yes |
| Stream options changed | caught by `revalidate`, definite if unsupported | yes |
| `DROP CHANGE STREAM` | `NOT_FOUND`, definite, source | yes |
| Resume past retention | `OUT_OF_RANGE`, definite, source | partly |
| Version GC during snapshot | definite, table, with hint | no (not enforced) |
| Large transaction across partitions | atomic at its commit timestamp, record counts asserted | no (never splits) |
| Commit timestamp ties, including disjoint columns of one row | one offset, last-sent wins | no |
| NaN and infinities in FLOAT32/64 | round-trip | no (emulator emits null) |
| NULL array elements | round-trip | no (emulator crashes or emits `"NULL"`) |
| Commit-timestamp columns | real value | no (sentinel on INSERT) |
| TTL deletes | DELETE records, require `exclude_ttl_deletes = false` | no |
| `allow_txn_exclusion = true` | rejected at discovery | yes |
| `MUTABLE_KEY_RANGE` | rejected at discovery | yes |
| Generated and `TOKENLIST` columns | excluded at discovery | yes |
| NULL in key columns (Spanner allows it) | one row per key, null as a value | yes |
| PG-dialect numeric beyond 39 digits | row error | yes |
| Permission errors (IAM, fine-grained access) | caught by discovery dry runs | no |
| Revoked credentials while running | transient, stalled | no |
| Values over 1 MiB | chunk merging in the client | yes |
| Many partitions | bounded concurrent partition queries | partly |

## Rollout

1. This PR: `mz-source-sdk` and this document.
2. Conformance kit, `testkit::mock`, and the shared `validate` checkers.
3. Adapter in `mz-storage`, tested against the mock connector.
4. One-time control-plane plumbing and `mz-source-connectors`, gated by
   `enabled_source_connectors` (empty by default, pending the product decision).
5. Spanner wrapper over the engine, emulator suite on the PR pipeline (arm64 works), nightly Cloud
   Spanner run.
6. Internal use, then private preview through LaunchDarkly, then GA.
7. v2: `AtCurrent`, parallel readers and partitioned offsets, out-of-process transport, push API.

## Minimal Viable Prototype

- The Spanner ingestion algorithm (frontier, snapshot at T, resume from a NULL token) was validated
  against the emulator before this design: 257 released transactions under partition churn and a
  stop and resume, 0 duplicates, 0 gaps, final state equal to a snapshot read at the frontier.
- The official `google-cloud-spanner` Rust client was exercised against the emulator for change
  stream queries, exact-timestamp reads and `PartitionQuery`, with no new versions of its locked
  dependencies.
- `mz-source-sdk` compiles with the contract in this document, and the conformance kit passes
  `testkit::mock` through the reference `Driver` while failing each of its `Fault` variants.

## Alternatives

- **Keep building native sources.** Repeats the census for every connector and adds another copy
  of the runtime. Contradicts the strategy.
- **Debezium-in-Java bridge.** Embed the Debezium engine, as RisingWave does, to reach Oracle, Db2
  and others in one step. It is at-least-once, so Materialize would own dedupe. It brings a JVM into
  clusterd, and Debezium's Spanner connector has no snapshot. It remains a candidate v2
  out-of-process connector, not a foundation.
- **Out-of-process first.** Crash isolation and any language, at an IPC and serialization cost, plus
  deployment work (sidecar or service, secrets delivery, networking). The first connectors are ours
  and need native performance. Defining the contract in process with the protocol as its mechanical
  image gets the same contract without paying that cost now.
- **Row-based contract.** Connectors produce `mz_repr::Row` and `SqlScalarType` directly. It avoids
  one conversion but couples every connector to internal crates, breaks the boundary, and has no
  out-of-process form. A borrowed or columnar fast path can be added inside the SDK type system if
  conversion shows up in profiles.
- **Partitioned offsets first.** Needed for parallel readers, but Spanner partition tokens are
  dynamic strings with lineage that do not fit `Partitioned<P, T>`, `UpsertSourceTime` is real only
  for `KafkaTimestamp` (`src/storage/src/upsert.rs:246-294`), and commit timestamps already give
  Spanner a total order.
- **Connector implements `SourceRender` directly.** Maximal power, but it hands timely,
  capabilities, reclocking and health to each connector, which is the duplication this design
  removes.
- **Returning a `Stream` of events.** Natural backpressure, but the adapter cannot reject a single
  call, and snapshot-plus-stream concurrency becomes two streams with a protocol hidden in the
  event order. Writers make each step explicit.
- **Extend the load generator `Generator` trait.** The right shape (events plus a generic driver)
  but synchronous, without errors, snapshots, upstream frontier or connections.
- **Per-connector feature flags.** Standard, but each adds registration in several test frameworks.
  One list dyncfg avoids that.
- **Inline cross-option rules in the spec language.** A spec DSL for "exactly one of" grows without
  bound. A small offline `validate_config` hook is simpler.

## Open questions

1. **Contract violations: halt or definite?** This doc proposes halting (see the pushback above).
   Decide, and decide whether a per-table stall is worth pinning the resume point.
2. **Production default of `enabled_source_connectors`.** Product decision.
3. **Spanner snapshot frontier aging out.** With the 1 hour default `version_retention_period`, a
   slow or restarted snapshot fails. `AtCurrent` cannot help, since Spanner tables are `Upsert`.
   Is it safe for the adapter to re-pin a table whose snapshot has never committed anything? It
   depends on whether two replicas can ever write the same export concurrently with different pins.
4. **Adapter overhead target.** Rows per second for a synthetic connector relative to the native
   load generator.
5. **`Array` mapping.** `T[]` (PostgreSQL arrays, chosen here) or Materialize `list`.
6. **Upsert dedupe memory.** Is "the largest upstream transaction" an acceptable bound, or should
   the buffer spill?
7. **Out-of-process runtime placement.** Sidecar in the clusterd pod or a separate service.
8. **Discovery cost.** Should `discover` accept a reference filter for upstreams with many tables?
9. **Credentials reuse.** v1 Spanner takes a service-account key in its own `CREDENTIALS` secret.
   Reusing `CREATE CONNECTION ... TO GCP` needs `Connection`-typed options in the SDK and the
   planner and a public credentials accessor in `src/storage-types/src/connections/gcp.rs`, and
   neither path supports workload identity yet. Is a service-account key acceptable for preview?
10. **`committed()` can outrun a new table's snapshot frontier.** `CREATE TABLE ... FROM SOURCE`
    pins the table's snapshot frontier at purification, but the running reader keeps acknowledging
    frontiers of the existing tables until the dataflow restarts with the new one. A connector that
    releases upstream history on `committed()` (a replication slot, for example) can release what
    the new table's stream needs, and the restarted reader then fails. Spanner does not implement
    `committed()`. Options: hold acknowledgements at or below the least pinned frontier of tables
    pending creation, or re-pin the frontier when the table first renders.
