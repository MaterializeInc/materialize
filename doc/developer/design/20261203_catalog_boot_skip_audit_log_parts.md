# Skip audit-log parts when reading the catalog at boot

- Associated: [#38696](https://github.com/MaterializeInc/materialize/pull/38696) (decoupled coordination)

## The Problem

Every `environmentd` boot reads the whole catalog shard and decodes every row.
In each of the 21 production environments outside the canary set that hold at
least 100,000 audit-log entries, those entries are 96.4% to 99.6% of the rows
(`mz_catalog_collection_entries`, read 2026-12-03). The boot throws them away
(`UnopenedPersistCatalogState::open_inner`). The in-memory catalog does not
need them, because `mz_audit_events` is served from
`mz_internal.mz_catalog_raw`.

This cost sits on the critical path of a 0dt cutover. After promotion, the new
generation halts and reboots as the leader (`halt!` in
`src/environmentd/src/deployment/preflight.rs`), and the environment cannot
serve SQL until that boot finishes. The catalog snapshot is the largest single
step of that boot in the largest environment.

Production numbers from the v26.50 to v26.51 rollout (Nov 18 and 19, 2026),
taken from `environmentd` startup logs and the `mz_catalog_*` metrics:

| Env | Audit-log entries | Other entries | Leader-boot catalog snapshot | Leader boot | Cutover downtime |
|-----|------------------:|--------------:|-----------------------------:|------------:|-----------------:|
| A   | 9,486,312 | 31,719 | 34.2s | 85.5s | 99s |
| B   | 1,859,111 | 11,035 | 6.7s  | 23.8s | 26s |
| C   | 1,256,884 | 6,675  | 4.4s  | 29.6s | 31s |
| D   | 89,844    | 2,104  | 0.8s  | 14.9s | 16s |

The snapshot costs about 3.5 microseconds per row in A, B and C, so it grows
linearly with the audit log, which grows with DDL volume and is never
truncated.

The same snapshot also runs in the read-only boot, in every preflight DDL
check, and in the takeover. In env A each of these paid about 34s, read from
the `mz_catalog_snapshot_latency_seconds` histogram.

The audit log costs more than the snapshot. Env A's v26.51 to v26.53 cutover
(Dec 3, 2026) was down for about 106s, from fencing the old deployment to
serving SQL, and about 64s of it scales with the audit log:

| Step | Time | Scales with the audit log |
|------|-----:|---------------------------|
| Takeover, after fencing the old deployment | 10.5s | yes |
| Halt and restart | 1.5s | no |
| Leader boot: catalog init (snapshot 37.7s, apply updates 5.4s) | 43.4s | yes |
| Leader boot: durable catalog open | 10.2s | yes |
| Leader boot: coordinator catalog open | 19.5s | no |
| Leader boot: storage collections init | 16.4s | no |
| Leader boot: other steps | 4.2s | no |

Durable catalog open partitions out and drops the audit-log rows of the
snapshot. Across the largest production environments it grows by about 1
microsecond per audit-log entry: 10.2s at 9.7M entries, 2.4s at 2.9M, 0.3s at
0.48M. The takeover runs the same open right after it fences the old
deployment, which is why 9.1s of its 10.5s pass before the catalog upgrade
starts.

## Success Criteria

* The catalog snapshot at boot fetches only the parts at the edges of the
  audit-log range plus recent batches, so its cost stops growing with
  audit-log size.
* No change in what the opened catalog contains or in `mz_audit_events`.
* `catalog-debug` still shows and edits the audit log.
* The `mz_catalog_collection_entries{collection="audit_log"}` metric keeps
  reporting the audit-log size (see Open questions for when it is
  approximate).

## Out of Scope

* Removing the halt-and-reboot at promotion. Decoupled coordination
  ([#38696](https://github.com/MaterializeInc/materialize/pull/38696)) keeps
  the previous deployment serving across promotion, which hides the reboot.
  This proposal does not compete with that work. It shortens every boot until
  that work ships, and every boot after it.
* Moving the audit log out of the catalog shard, or truncating it. See
  Alternatives.
* Other leader-boot steps, such as storage collections init (14.3s in env A)
  and loading items into the in-memory catalog (17.9s in env A).
* A check on every production boot, left as a follow-up. Soft assertions are
  off in production, so a boot does not verify its skip. Each release candidate
  checks every Cloud catalog (see the release gate under Testing), but not
  self-managed catalogs or the parts written after that check. A follow-up can compare a sample of boots against a
  full snapshot, as `persist_stats_audit_percent` does for filter pushdown.

## Solution Proposal

A persist shard is a set of batches. Each batch holds sorted runs, and each run
is a sequence of parts: blobs of up to `persist_blob_target_size`, 128 MiB in
production. Persist records statistics for each part as it writes it
(`persist_stats_collection_enabled`, on in production), including the lowest
and highest value of each top-level field in a JSON column.
`ReadHandle::snapshot_cursor` takes a predicate over these statistics and does
not fetch the parts it rejects.

The catalog shard has one JSON column, whose top-level `kind` field names the
collection. When a part's lowest and highest `kind` both equal the audit-log
kind, every row in it is an audit-log entry, and the boot does not need to
fetch it.

`UnopenedPersistCatalogState::new` takes an `AuditLogParts` argument: `Fetch`,
`Skip` or `SkipAndVerify`. With `Skip`, the snapshot skips every part whose stats prove that it holds only
audit-log entries, and counts the rows in the skipped parts. Audit-log rows in
fetched parts are held and dropped at open, as today. The count of skipped rows
is added to the audit-log metric at open. Catalog upgrades are unaffected,
because they already run after the audit-log rows are dropped.

`environmentd` passes `Skip`, so the skip covers every catalog open on the
cutover path. `catalog-debug upgrade-check` passes `SkipAndVerify`. The other
`catalog-debug` commands and the catalog's test builder pass `Fetch`, because
they show and edit the whole audit log. If a catalog that skipped parts
reaches a debug or consolidated-trace method, the method returns an error
rather than incomplete data.

### Why the skip is safe

A part is skipped only when its stats prove all of these:

* The part has no error rows.
* Every row has a `kind` field.
* The lowest and highest `kind` both equal the audit-log kind.

Missing, trimmed, widened or undecodable stats fail one of these checks, and
the part is fetched. Persist's stats trimming can only remove a field or widen
its bounds, so it can make the boot fetch more, never less.

No skipped part holds a non-audit-log row. A non-audit-log row and its
retraction share a kind, so neither can sit in a skipped part, and skipping
cannot change the opened catalog.

With `SkipAndVerify`, or with soft assertions enabled (CI and tests), catalog
init also reads the full snapshot whenever it skipped a part, and returns an
error unless both hold the same non-audit-log rows.

### Why most parts qualify

Every sorted run compares a catalog row as its JSON text, byte by byte:

* Persist writes sorted runs only in `RunOrder::Structured`, which
  `BatchBuilderConfig::new` hardcodes and compaction always uses
  (`src/persist-client/src/batch.rs`, `src/persist-client/src/internal/compact.rs`).
* The catalog shard has one jsonb column, and the structured encoding stores
  jsonb as the compact text of `serde_json::to_writer`
  (`src/repr/src/row/encode.rs`). jsonb sorts map keys when it packs a value
  (`src/repr/src/adt/jsonb.rs`), so every row with a key starts `{"key":`.
* `ArrayOrd` compares strings with plain `Ord`, without a length prefix or tag
  (`src/persist-types/src/arrow.rs`).
* Every audit-log row starts `{"key":{"event":`. `AuditLogKey` is the only one
  of the 27 catalog key types with an `event` field, and the two kinds without a
  key, `FenceToken` and `TxnWalShard`, start differently
  (`src/catalog-protos/src/objects.rs`, catalog version 96).

Strings that share a prefix are adjacent in byte order, so the audit-log rows
of a sorted run are contiguous, and compaction cuts the run into parts in
order. Only the two parts at the edges of the range mix in other kinds.

Two kinds of run do not follow this order, and their parts are fetched when
mixed. A catalog write produces unordered single-part runs, because
`persist_batch_max_runs` is 1. Runs written before the structured order compare
protobuf bytes, which start with a length. Compaction rewrites both into the
structured order.

Only the two parts at the edges of that range, and small recent batches that
hold one transaction each, mix in other kinds. Every part in between is
skipped.

### Nested runs carry no stats

When a run has more parts than `persist_batch_max_run_len`, persist stores it
as a nested run (`RunPart::Many`). Nested runs report no stats, and the
snapshot fetches them whole. With a run length of 4 the skip saves nothing
(measured below).

Production serves `persist_batch_max_run_len = 1000000000` and
`persist_batch_max_runs = 1` from LaunchDarkly (read 2026-12-02), so production
catalog runs are never nested. mzcompose defaults to a run length of 4 and
16 MiB parts, randomized among 2, 3, 4 and 16 and from 4 KiB to 128 MiB
(`misc/python/materialize/mzcompose/__init__.py`). Test catalogs are small, so
their audit-log rows share a part with other rows or sit in nested runs, and
end-to-end CI runs rarely skip a part. The unit test and the pre-release check
(see Testing) cover the skip.

### Off switch

Catalog init runs before LaunchDarkly values and CLI system-parameter defaults
are applied (`src/environmentd/src/lib.rs`), so a dyncfg read there always sees
its compiled default and cannot act as a kill switch. Instead, setting
`MZ_CATALOG_DISABLE_AUDIT_LOG_SKIP=true` (or the `environmentd` flag
`--catalog-disable-audit-log-skip`) turns the skip off. Set it for a single
environment through the Materialize resource's `environmentdExtraEnv`, and it
takes effect at the next boot. Prefer the environment variable: if the flag is
removed later, a leftover environment variable is ignored, while a leftover
command-line flag stops `environmentd` from starting. The skip is on by
default.

## Minimal Viable Prototype

A benchmark (`bench_catalog_init_audit_log`, on branch
`tonydu/catalog-skip-audit-log-bench`, kept out of the implementation PR)
writes N DDL-like transactions through the catalog API. Each operation creates a view or drops one created by an earlier
transaction, and writes the matching audit event. About one in 50 created
views is kept. The benchmark then runs the forced compaction that a writable
catalog runs at boot, and times `UnopenedPersistCatalogState::new` with the
skip off and on, with soft assertions off.

Local results for 1M operations with 14 MiB parts. These use the dev profile
and in-memory persist, so the ratios matter more than the absolute times. Each
time is the mean of two inits.

| `persist_batch_max_run_len` | Shard state | Parts (audit-only) | Rows fetched with the skip | Catalog init, skip off | Catalog init, skip on |
|---|---|---|---|---:|---:|
| unlimited | compacted  | 21 (18) | 100,184 of 1,010,109 | 13.8s | 1.4s |
| unlimited | as written | 58 (18) | 99,924 of 1,010,109  | 17.3s | 3.6s |
| 4         | compacted  | 3 (0)   | all                  | 14.2s | 14.1s |

With a run length of 4, two of the three parts are nested runs without stats,
so nothing is skipped.

A second run used production-scale data: an optimized build on an m6i.8xlarge
scratch instance, S3 for blobs, Postgres for consensus, and production's
128 MiB parts. It wrote 9,705,233 operations, matching env A's audit-log size
and bytes per row: 11,716 other catalog entries and 372 bytes per row, 3.62 GB
in all.

| Shard state | Parts (audit-only) | Rows fetched with the skip | Catalog init, skip off | Catalog init, skip on |
|---|---|---|---:|---:|
| compacted | 28 (26) | 637,736 of 9,716,949 | 45.8s | 3.2s |

Projected effect, not measured in production. The production-scale run
fetches 2 of 28 parts and cuts catalog init by 93%. Durable catalog open and
the takeover's first 9.1s only drop the audit-log rows that were fetched, so
they shrink by the same ratio. For env A's Dec 3 cutover this projects catalog
init from 43.4s to about 3s, durable catalog open from 10.2s to about 0.7s and
the takeover from 10.5s to about 2s: about 58s off 106s of downtime. Envs B and C fill
about 5 and 4 parts and save a few seconds. Env D fits in one part and saves
nothing. The read-only boot and each preflight DDL check save the same share of
their snapshot.

## Testing

* `test_audit_log_only_part_len`: the classifier accepts an audit-log-only part
  and rejects mixed, non-audit-log, error and trimmed stats.
* `test_catalog_init_skips_audit_log_parts`: on a shard with small parts and
  inline writes off, init skips parts. Opened read-only, as a savepoint and
  writable, the catalog and the audit-log metric match an init without the
  skip. A catalog that skipped parts refuses `trace_consolidated`. After
  `catalog-debug` deletes audit-log entries, so that one retraction sits in a
  skippable part, init still skips parts and the catalog still matches.
* Each boot logs `catalog init: snapshot complete in ..., skipped N audit log
  updates`.
* Release gate: the release process already runs `catalog-debug upgrade-check`
  against every staging and production environment for each release
  candidate. Self-managed upgrades don't run it. `upgrade-check` passes `SkipAndVerify`, so it compares each
  catalog's skipped snapshot with a full one and fails on any difference. Its
  `catalog init: snapshot complete` line shows how many audit-log updates each
  catalog skipped. The benchmark uses synthetic data, so it cannot show that
  real parts carry stats or that real audit-log rows sort together.

## Alternatives

* **Move the audit log to its own shard.** This removes the cost entirely and
  stops the catalog shard from growing with DDL volume. But it is a durable
  format migration, and `mz_catalog_raw` and `mz_audit_events` read the audit
  log from the catalog shard today. It is worth doing eventually. Skipping
  parts gets most of the benefit now, and becomes a no-op if the move happens
  later.
* **Audit-log retention.** Truncating old events bounds the cost, but whether
  customers may lose audit history is a product decision. It is complementary.
* **Drop audit-log rows from fetched parts too, and serve debug reads from
  persist.** A prototype counted the audit-log rows of fetched parts instead
  of holding them, and made the debug methods read persist directly. Rejected:
  `catalog-debug` edits retry on an upper mismatch, and a persist read on every
  retry never catches up with a live writer (`test_persist_concurrent_debugs`
  hung).
* **Fetch the skipped parts when a debug method needs them.** This keeps the
  debug methods working on any catalog, but adds a code path that no
  production caller reaches, because `catalog-debug` turns the skip off.
* **Gate the skip on a dyncfg.** Rejected, because catalog init only ever sees
  a dyncfg's compiled default (see Off switch).
* **Promote without a reboot.** This removes the whole leader boot from the
  cutover. It overlaps with decoupled coordination and was rejected in
  `20251219_zero_downtime_upgrades_physical_isolation_high_availability.md`.

## Open questions

* The audit-log metric adds each skipped part's row count, because part stats
  carry no diffs. It is exact only while every skipped row is an insertion at
  or before the snapshot's as-of. A skipped part breaks this when it holds
  retractions, which a `catalog-debug` edit or delete writes, or when its batch
  straddles the as-of during a read-only boot while the leader writes, and the
  listen delivers some of its rows again. Is an approximate metric acceptable,
  or should persist expose each part's diff sum to the predicate?
* One production environment runs with `persist_stats_filter_enabled` off
  after an unresolved incident about stats-based filtering. The catalog skip
  reads only the string bounds of one JSON field, not the expression
  interpreter that filter pushdown uses. Should that environment get
  `MZ_CATALOG_DISABLE_AUDIT_LOG_SKIP=true` anyway until the incident is closed?
