# Adding a source with the Source SDK

How to build a new source (MongoDB, CockroachDB, ...) as a connector on `mz-source-sdk`. The
reasons and trade-offs are in the [design doc](design/20261203_source_sdk.md). The contract
itself is the rustdoc of `src/source-sdk`. `src/source-spanner` is the reference connector.

A connector is one crate, a registry entry, a test directory and a CI step. It never touches the
parser, planner, catalog, adapter or storage crates.

## When to use the SDK

An upstream fits v1 when all of these hold:

- [ ] Every committed change has a totally ordered position that fits a `u64` (`Offset`), such as
      a commit timestamp, an LSN or a table version. Changes that commit together share it.
- [ ] A table can be read exactly as of a position Materialize picks, for as long as a snapshot
      takes.
- [ ] The change feed resumes from any position within its retention.
- [ ] Tables have a key and changes carry the full new row (`Upsert`), or changes carry full
      before and after images (`Differential`).
- [ ] The endpoint is public and fixed by the connector, as for a cloud service that is addressed
      by project or account. v1 has no SSH tunnels or PrivateLink, and it cannot take a host, port
      or URL from the user outside unsafe mode (see step 4).

By shape, from the design's source classification:

| Shape | Examples | v1 |
|---|---|---|
| S2 partitioned change stream with a global commit order | Spanner, CockroachDB, TiDB | Yes |
| S5 versioned table | Iceberg, Delta, Snowflake streams | Yes, `ExactAt` with `Differential` |
| S1 log CDC that can snapshot at a chosen offset | Oracle (flashback) | Yes |
| S1 log CDC that snapshots only at the current position | PostgreSQL-, MySQL-style | No, needs `AtCurrent` (v2) |
| S2 without a global order | DynamoDB Streams | No, needs partitioned offsets (v2) |
| S3 replayable partitioned log | Kafka, Kinesis, Pulsar | No (v2) |
| S4 ack queue, S6 cursor-polled API | Pub/Sub, SQS, Salesforce | No, needs opaque cursors (v2) |
| S7 push | Webhooks, client ingest | No, separate push API |

The design lists sharded MongoDB under S2. Check the list above against its cluster time and
snapshot history window before starting.

## Steps

| # | Step | Done when |
|---|---|---|
| 1 | Classify the upstream (above) | Every v1 requirement holds |
| 2 | `bin/new-source <name> --display-name <Name>` | `cargo check -p mz-source-<name> --all-targets` passes |
| 3 | Test upstream: `Upstream` in `tests/conformance.rs` | The suite reaches the connector against an emulator or container |
| 4 | Options | Each `validate_config` rule has a case in `10-connection-validation.td`, and `REWRITE=1 cargo test -p mz-source-connectors` pinned the specs |
| 5 | `check_connection`, `discover`, `SourceConnector::upstream_frontier` | Checks `discovery` and `workload` pass |
| 6 | `open`, `SourceReader::upstream_frontier`, `snapshot` | Check `snapshot` passes, after the run times out waiting for the `stream` stub |
| 7 | `stream` | `snapshot_and_stream`, `upstream_frontier`, `atomicity`, `determinism`, `resume` pass |
| 8 | Error classification | `transient_errors`, `upstream_faults`, `drop_table` pass |
| 9 | Schema changes | `add_column`, `drop_column` pass, and `ties` if offsets can collide |
| 10 | End-to-end tests in `test/<name>-cdc` | `bin/mzcompose --find <name>-cdc run default` passes |
| 11 | CI | A pipeline runs the composition, and `cargo-test` starts the upstream |
| 12 | User docs | `doc/user/content/ingest-data/<name>/` |
| 13 | Rollout | Gated, then private preview, then GA |

### 2. Scaffold

`bin/new-source <name>` writes:

- `src/source-<name>/`: `Cargo.toml`, `src/lib.rs`, `src/connector.rs` (a stub of every trait
  method, whose rustdoc in `mz-source-sdk` is its contract, and an `OptionSpec` example),
  `tests/conformance.rs` (an `Upstream` stub wired to `conformance::run_all`).
- `test/<name>-cdc/`: `mzcompose.py` with `cdc`, `restart-clusterd` and `restart-materialized`
  workflows from `materialize.mzcompose.helpers.source_sdk`, which also starts Materialize with
  the connector enabled, `setup/setup.td` (checks the gate), connection and CDC `.td` files, and a
  bank-transfer workload whose invariants must hold across restarts.
- One line each in the root `members` and `default-members`, in
  `src/source-connectors/Cargo.toml`, and in `CONNECTORS` in `src/source-connectors/src/lib.rs`.

It refuses names that are not lowercase identifiers, names in `BUILTIN_CONNECTION_TYPE_KEYWORDS`
(`kafka`, `postgres` and the other built-in connection types), registered names and existing
directories, and then writes nothing. Unwritten methods return a transient "not implemented" error, so the
conformance test fails at `discovery` until step 5. The `stream` stub waits instead, because an
error from it would end the reader while its snapshot runs. Underscores in the name become hyphens
in paths and crate names (`sql_server` gives `src/source-sql-server`).

### 3. Test upstream

Write the harness first. Every later step is then test-driven.

- The suite checks the tables the connector discovers when it starts, so create them first, in a
  database or namespace of the test's own. Cover every type the connector maps, and a composite
  key.
- `apply` writes one upstream transaction. The docs of `Upstream` list the values the suite
  writes, which `apply` must encode. `read_table` is the suite's ground truth. The kit compares
  it with the mutations it applied, so a decoding bug it shares with the connector still fails.
- Implement the optional hooks (`apply_tied`, `add_column`, `drop_column`, `drop_table`,
  `fail_reads`). Without one, its check is skipped. List the checks your upstream cannot support
  in `Report::assert_passed_except`, so that any other skip fails the test.
- Pass options as a user writes them. The suite resolves them as planning does, with
  `testkit::resolve_config`: it applies defaults, rejects unknown, mistyped and missing required
  options, and runs `validate_config` with empty secrets.
- Read the upstream's address from an environment variable, as the scaffold does. Without it
  the test skips locally and fails when `CI` is set, so CI cannot pass without running the suite.

### 4. Options

- Names are uppercase words, such as `EMULATOR HOST`. `DETAILS`, `TEXT COLUMNS` and
  `EXCLUDE COLUMNS` are reserved.
- Credentials are `OptionType::Secret`.
- An option whose name contains `ADDRESS`, `BROKER`, `ENDPOINT`, `HOST`, `PORT`, `SERVER`, `URI`
  or `URL` (or a plural) must be `.unsafe_only()`, and a registry test fails otherwise.
  Materialize cannot yet vet an endpoint a user supplies, so only test endpoints are options, and
  the connector derives its production endpoint from the others. Do not rename an option to get
  around the rule. A connector that needs a user-supplied endpoint needs an endpoint option type
  first, which v1 does not have.
- Stored statements are re-planned at every boot: add options only as optional or with a default,
  and never remove or retype one.
- `validate_config` checks rules across options, with no I/O. Secret options are present but empty
  there, so check presence only.
- `REWRITE=1 cargo test -p mz-source-connectors` pins the specs in the registry's golden file and
  generates the option reference for the user docs. Commit both.
- Keep `table_options` empty: `CREATE TABLE ... FROM SOURCE` has no syntax for them yet, and the
  registry rejects them.

### 5. Control plane

- `discover` returns only tables and columns the reader can ingest, and explains the rest:
  `Discovery::unavailable` lists tables it cannot ingest with a reason and a hint, and
  `Discovery::excluded_columns` lists columns it leaves out with a reason (Spanner: generated and
  `TOKENLIST` columns). `CREATE TABLE ... FROM SOURCE` shows them to the user.
- Reject upstream settings the reader cannot handle in `discover`, with a hint, because a failing
  `discover` creates nothing.
- Every method gets a `ConnectorContext`. Resolve each host the user supplies with
  `check_address` and connect to the addresses it returns, so Materialize's network policy
  applies.
- `Capabilities::new()` sets every flag false. Set `read_only_safe()` only if `open` and the
  reader leave the upstream unchanged, and `prefers_single_replica()` when every replica of a
  cluster reading the upstream would cost too much.
- Prefer `ChangeShape::Upsert { key }`. Use `Differential` only with full before images: every
  retraction must match an earlier insert, or the table goes negative.
- `Details` carries a version. Keep decoding every version ever written.
- `upstream_frontier` reads the upstream's clock (Spanner: `CURRENT_TIMESTAMP()` plus 1µs), never
  the local one.

### 6 and 7. Snapshot and stream

- Every frontier is exclusive. A snapshot at `F` holds every change `< F`, `stream(from)` delivers
  changes `>= from`, and `progress(P)` promises no later change `< P`. Convert only at the
  connector's edge, with `Offset::prev` and `Offset::next` (Spanner reads its snapshot at
  `F - 1µs`).
- `open` may receive no tables. A source without tables keeps such a reader open and only polls
  its `upstream_frontier`, which the `upstream_frontier` check covers.
- `Offset(0)` is reserved for snapshot data.
- One upstream transaction per offset. If positions collide, merge everything at one position into
  one offset and send it in a deterministic order: the last change per key wins.
- Materialize holds an offset's changes in memory until the offset is complete, up to
  `storage_source_sdk_max_offset_bytes`.
- Send `progress` while the upstream is idle, from heartbeats or a timer, or the source stalls.
- `stream` returns `Ok(StreamEnd::UpstreamClosed)` only when the upstream can never change again,
  which closes the source for good. Every other end is an error. The suite fails a stream that
  closes while the upstream still accepts writes.
- To keep upstream rows by key, or sort changes deterministically, use `Value::total_cmp` and
  `order::OrderedValues` as a map key.
- `ReaderTable::ingested` names the columns Materialize keeps, in column order and with the key.
  Read only those where the upstream allows it, and declare them with `schema` first.
- No `tokio::spawn` (`clippy.toml` bans it). Merge concurrent work into the reader's own stream
  with `FuturesUnordered` or `SelectAll`, so dropping the reader cancels all of it.
- Output must be a deterministic function of upstream history. Sort `request.tables` by id if
  output order depends on it.

### 8. Errors

| Situation | Constructor | Scope |
|---|---|---|
| Network failure, timeout, revoked credentials | `transient` | source |
| Secret or option that `ALTER` can fix, `Details` version from a newer release | `transient` | source |
| Decode failure or protocol surprise (a connector bug) | `internal` | source |
| Dropped table or ingested column, table removed from the feed | `definite` | `.for_table(id)` |
| Resume point past retention, dropped feed, unsupported setting appeared | `definite` | source |
| A writer call failed | return its error unchanged | |

- A definite error is permanent data, so it must follow deterministically from upstream history.
- An `internal` error or a contract violation stalls the source with a status that names a
  connector bug, and Materialize retries after a delay.
- Errors from `open`, `revalidate` and `upstream_frontier` count like stream errors. Errors from
  `committed` are only logged, except internal errors and contract violations.
- `Config::get` errors are already `internal`: planning validated the options, so a failure is a
  mismatch between a spec and the connector's getter. Return them unchanged.
- The message says what is wrong, and the hint says what to do, such as the statement to run.
  Attach the underlying error with `with_cause`. Users see it after the detail, and the kit
  prints detail, causes and hint with every failure.

### 9. Schema changes

- Call `schema(table, columns)` before the first row in a new shape. The adapter ignores new
  columns and turns a missing or retyped ingested column into a definite table error. Do not write
  that projection yourself.
- Declare `nullable: true` for columns whose nullability the feed does not carry.
- Check for changes the feed does not show (a table dropped or untracked, feed options changed)
  in `SourceReader::revalidate`. Materialize calls it after `open`, before reading, and then every
  `storage_source_sdk_revalidate_interval`. Scope a dropped table's error to that table.

### 10. End-to-end tests

- Add the upstream as an mzcompose service in `misc/python/materialize/mzcompose/services/`
  (Spanner: `spanner_emulator.py`), with the image pinned by digest and a renovate comment. Fill in
  `UPSTREAM`, `UPSTREAM_ADDRESS` and the `TODO` steps in the generated files.
- The generated `.td` files write to the upstream mid-file. Use a testdrive action that speaks
  the upstream's protocol where one exists (`postgres-execute`, `mysql-execute`,
  `sql-server-execute`, `http-request`), or split the file and write from `mzcompose.py`. A new
  action (`src/testdrive/src/action/<name>.rs`, as Spanner did) edits shared code.
- List what the emulator cannot reproduce, and cover it with a nightly run against the real
  service, with credentials from the environment as `test/gcp` does.

### 11. CI

- Add a step with `composition: <name>-cdc` to `ci/test/pipeline.template.yml` or
  `ci/nightly/pipeline.template.yml` (Spanner runs nightly). `bin/lint` fails until one does.
- Start the upstream in `ci/test/cargo-test/mzcompose.py` and export its address, so the
  conformance suite runs on every PR.

### 12 and 13. Docs and rollout

- Write user docs in `doc/user/content/ingest-data/<name>/`. Include the option reference that
  step 4 generated from the specs with
  `{{< include-headless "/headless/source-connectors/<name>-options" >}}`, rather than copying
  each `OptionSpec::description`.
- `enabled_source_connectors` lists the connectors users may create connections and sources with.
  It defaults to empty, and the production default is a product decision. Taking a connector off
  the list blocks new connections and sources, and never breaks existing ones.
- Roll out through internal use, then private preview through LaunchDarkly, then GA. v1 has one
  tier, Materialize-built. The Certified and Custom tiers of v2 live in the registry entry.
- A connector cannot leave the registry while catalog objects use it. Keep a stub that plans but
  refuses to open.

## Guard rails

| Guard rail | Runs in | Catches |
|---|---|---|
| `bin/lint-cargo --lint source-connectors` | `bin/lint` (`check-cargo.sh`) | A connector or the SDK depending on a workspace crate other than `mz-source-sdk` (any section, including target-specific). Connectors may use `mz-build-tools` in `[build-dependencies]` to find `protoc`. `testkit` outside `[dev-dependencies]`. Dev features beyond `testkit`. No test calling `conformance::run_all` or `run`. A registered connector without a crate |
| `bin/new-source` | scaffolding | Invalid, reserved and taken names |
| `ConnectorInfo::validate`, `mz_source_connectors::validate` | `cargo test -p mz-source-connectors` | Invalid names, duplicate or reserved options, a required option with a default, a default of the wrong type, an endpoint option that is not unsafe-only, duplicate or keyword connector names |
| Golden files, generated option docs | `cargo test -p mz-source-connectors` | Removed, retyped or newly required options, changed type mappings and `DETAILS` encodings, option docs that differ from the specs |
| `mz_source_sdk::validate` | the adapter at runtime, and the kit | Offset 0, decreasing offsets or progress, changes below progress, unknown tables, change kinds the shape does not accept, row and key arity and types, nulls in non-nullable columns, snapshot order and frontier, ingested columns out of order or without the key |
| Conformance kit | `cargo test -p mz-source-<name>` | Options planning rejects, wrong snapshots, duplicate snapshot keys, gaps, duplicates, torn transactions, nondeterminism, broken resume and retry, a stream that closes a live upstream, tie order, schema-change and dropped-table handling, a `read_table` that disagrees with the applied mutations, required checks that were skipped |
| `ConnectorContext::check_address` | connecting | Addresses that `ENFORCE_EXTERNAL_ADDRESSES` forbids |
| `clippy.toml` | clippy | `tokio::spawn` and its variants, and `Iterator::zip` (use `itertools::Itertools::zip_eq`) |
| `check-rust-test-attributes.sh` | `bin/lint` | `#[tokio::test]` without `// allow(test-attribute)` |
| `check-mzcompose-files.sh` | `bin/lint` | A composition that no CI pipeline runs |
| `enabled_source_connectors` | planning | Unreleased connectors in use |

Connector crates cannot use `mz_ore`, so `#[mz_ore::test]` and `mz_ore::cast` are unavailable. Mark
tests `// allow(test-attribute)` and allow `clippy::as_conversions` locally where a narrowing cast
is needed.

## Review checklist

- [ ] The upstream meets every v1 requirement.
- [ ] `bin/lint-cargo --lint source-connectors` passes. New external dependencies follow the
      `mz-dependencies` skill, and `Cargo.lock` gains packages but changes no versions.
- [ ] No option was removed or retyped. Secrets use `Secret`, endpoint options are `unsafe_only`.
- [ ] `discover` rejects unsupported upstream settings with hints, and explains every table and
      column it leaves out.
- [ ] Every host the user supplies goes through `check_address`. No work outlives the reader.
      `prefers_single_replica` is set if extra readers cost too much.
- [ ] Frontier arithmetic happens only at the connector's edge. No change at `Offset(0)`.
- [ ] One upstream transaction per offset, in a deterministic order.
- [ ] `stream` returns `Ok(StreamEnd::UpstreamClosed)` only if the upstream can never change
      again.
- [ ] Every error is classified per the table above, with a hint, and definite errors are
      deterministic.
- [ ] `revalidate` reports changes the feed does not show, scoped to the table.
- [ ] No endpoint or credential is read from the environment.
- [ ] Every conformance check passes, `assert_passed_except` lists only checks the upstream cannot
      support, each with a written reason.
- [ ] CI runs the conformance suite and the composition. Emulator gaps have a nightly run against
      the real service.
- [ ] User docs exist and include the generated option reference. `enabled_source_connectors`
      stays empty by default.

## Pitfalls from Spanner

| Pitfall | Do instead |
|---|---|
| Commit timestamps collide, so two transactions can share an offset | Merge them into one offset and order changes deterministically |
| Off-by-one at frontiers | Snapshot at `F - 1` in upstream units, stream from `F` inclusive |
| Dropped or untracked tables emit nothing in the change stream | Check the upstream catalog in `revalidate` and raise a definite error for the table |
| A table dropped and recreated with the same columns looks unchanged in the catalog | Record when discovery read the table in its details, and look for a drop after that in the upstream's schema change history (Spanner: `UpdateDatabaseDdl` operations) |
| Classification by error text (`OUT_OF_RANGE` with "too far in the past") | Pin each case with a test, and verify the text against production |
| The Spanner client follows `SPANNER_EMULATOR_HOST` whenever it is set | Set endpoint and credentials explicitly |
| The emulator differs from production (NaN as null, no transaction splits, sentinel commit timestamps) | Record the differences in the crate docs and test them nightly |
| `ConnectorInfo` owns `String`s and `Vec`s | Build it once in a `LazyLock`, as the scaffold does |
| Each connector wrote its own total order on `Value` and frontier arithmetic | Use `Value::total_cmp`, `order::OrderedValues`, `Offset::next` and `Offset::prev` |
| Connectors coalesced each offset themselves | Not needed: per `ChangeWriter`, the last change per key at an offset wins. Order deterministically |
| `read_table` reused the connector's decoding, so shared bugs passed | The kit compares `read_table` with the applied mutations, which catches them |
| Env-gated tests skip silently, so a suite CI never runs looks green | Start the upstream in `ci/test/cargo-test/mzcompose.py`, export its address, and fail instead of skipping when `CI` is set, as the scaffold and the Spanner suite do |
