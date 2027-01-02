# Plan: store pinned plans durably and instantiate them

Implements SQL-719 (store `PinnedDataflow` durably) and SQL-720 (instantiate
pins when available). Background: `doc/developer/design/20260826_pinned_lir.md`.

This file lands with `catalog-stores-pinned-plans` and is removed by the last
PR of the stack.

## Starting point

SQL-923 already wired the seams. `Coordinator::pinned_or_fresh_plan`
(`src/adapter/src/coord/pinned_plans.rs`) runs at index and MV creation
(`create_index.rs`, `create_materialized_view.rs`) and at boot (`coord.rs`,
the index and MV arms of the bootstrap loop). `drop_pinned_plan` runs from
`catalog_implications.rs`. Until `use-catalog-store-instead-of-files`, pins lived in a test-only
directory set by `--unsafe-pinned-plans-dir`. Only that storage was throwaway.

## Decisions

### Key: `(GlobalId, LIR_VERSION)`

`LIR_VERSION` is in the key because during a 0dt upgrade two live
`environmentd` processes may run different LIR versions.

`GlobalId` rather than `CatalogItemId`, because of `APPLY REPLACEMENT`.
`MaterializedView::apply_replacement` adds the replacement's `GlobalId` as a
new version of the target and the replacement's `CatalogItemId` disappears.
The running dataflow keeps its `GlobalId`, so a `GlobalId`-keyed pin needs no
rekey. A `CatalogItemId`-keyed pin would have to move from the replacement's
item to the target's, and a crash mid-move loses it. Renames change neither
id. A pin's contents already name imports and exports by `GlobalId`, and the
expression cache uses the same key.

### Storage: a persist-backed sidecar, like the expression cache

A `DurableCache` over a dedicated shard whose id is a catalog setting, as with
`EXPRESSION_CACHE_SHARD_KEY`. Values are JSON decoded only through
`mz_compute_types::plan::pinned::from_json`. The catalog does not grow with
plan size, and plans decode in parallel at open.

### Writes happen after the catalog commit, and lost writes are detectable

Pins are written in the side-effect closure after `catalog_transact`, as
today. A crash or failed write between commit and pin write leaves a committed
item with no pin. We do not prevent that, we detect it:

- Each stored value is `Pinned(json)` or `Unpinnable(reason)`. Every index and
  MV created while pinning is enabled leaves a record, including ones that
  cannot be pinned (for example, because they depend on builtins).
- The catalog setting `pinned_plan_watermark` holds the next user `GlobalId`
  at the moment pinning was enabled. User `GlobalId`s are allocated by a
  monotonic counter. The enable dyncfg is read once at boot. A writable boot
  with pinning enabled sets the watermark if it is unset. A writable boot
  with pinning disabled clears it in the catalog transaction it commits
  anyway, and never opens the pin shard. A read-only boot changes neither.
- The watermark is not an entry in the pin shard. If it were, a boot with
  pinning disabled would have to open the shard to clear it, or the items it
  created, which have no records, would read as lost writes once pinning is
  re-enabled.
- A write is lost to a crash between commit and write, to a dropped batch, or
  to the fence.
- At boot, the coordinator takes each index and materialized view from the
  opened store as it plans it. A take at or above the watermark that finds
  no record is a lost write and increments `mz_pinned_plan_lost_writes_total`
  (separate from `mz_pinned_plan_fallbacks_total`). One below the watermark
  predates pinning and is pinned as usual. Lost writes are found where the
  coordinator already enumerates exactly the pinnable items, so nothing else
  has to classify catalog items.

Moving the write before the commit was considered. It needs a persist write on
the DDL critical path and pinning against the transaction's catalog state
before the item exists. Revisit only if the lost-write counter shows it
matters.

### Ask of every PR: what does a run with pinning disabled leave behind?

The watermark first lived in the pin shard. That only showed up as a problem
once the enable flag forced the question. Each PR in the stack should answer
it up front for the state it adds.

### Read-only processes never write

A read-only `environmentd` loads, instantiates, and counts, but never writes,
repins, fences, or garbage-collects. Writes it would have made wait for
promotion. SQL-916 is the precedent: read-only expression cache opens that
wrote lost every compare-and-append during DDL bursts.

### One writer at a time: the fence

The LIR version need not change between releases, so an old leader and a newly
promoted one can write the same key. A fenced-out leader's queued pin write
could land after the new leader's open and overwrite the new leader's record.
A writable open therefore writes its catalog epoch under `fence`, in the same
append that removes stale records, and every write checks the fence after
syncing and is dropped if a newer epoch is there. Compare-and-append orders a
stale write against the fence, so the open either sees it or it never lands.
A writable open whose fence write conflicts for the whole retry budget fails
without writing anything, and boot runs without pinned plans: a process that
wrote unfenced could have its records overwritten by the old leader.

### Writes are batched and bounded

The store's task merges every queued operation into one append, so a burst of
DDL (or `CLONE OBJECTS` over ~10k objects) costs a handful of round trips.
Conflicts retry with backoff (10 ms doubling to 1 s) for up to
`pinned_plan_write_retry_max_duration` (default 30 s), then the batch is
dropped and the next boot reports its pins as lost. Metrics:
`mz_pinned_plan_store_write_retries_total`,
`mz_pinned_plan_store_writes_dropped_total`,
`mz_pinned_plan_store_writes_fenced_total`, and
`mz_pinned_plan_store_oldest_pending_write_timestamp_seconds`, which also
exposes a persist call that hangs. The coordinator never awaits a write on the
DDL path.

The store's queue is unbounded, so the coordinator bounds it: it keeps one
`update` outstanding and queues ids, not plans, behind it (see
`backfill-pins-in-background`). A hung persist call then holds back one batch
of plans plus a set of ids.

The batching and fence need review by someone who knows the catalog and
persist well.

### When pins become authoritative

Once a pin decides what runs, and dataflow creation waits on it, a lost write
is no longer acceptable. The change:

- Write the pin before the catalog commit, and have the DDL wait for it.
  Waiting after the commit does not work: if the write then fails, the item is
  committed but cannot ship. A failed write before the commit fails the DDL
  and commits nothing.
- A DDL that wrote its pin and then failed to commit leaves a record under an
  id the catalog never contains. `GlobalId`s are never reused, and the next
  writable open already removes such records as stale.
- `update` returns its outcome. A dropped or fenced write fails the DDL, and
  the retry budget then bounds DDL latency, so it likely wants its own value.
- No dataflow runs without a durable pin, so an item without one never ran.
  `Lost` becomes a bug, and the watermark only separates items created before
  pinning.
- DDL waiting on the write bounds memory by itself. The id queue remains for
  the backfill and repairs, and the store's merging acts as group commit for
  concurrent DDL.
- Sequencing ships exactly the plan it pinned.
- Costs one persist compare-and-append per DDL, or per group of concurrent
  DDL, on the critical path.
- Concurrent adapters need writes ordered through the catalog or per-key
  ownership, since the epoch fence admits one writer.
- Worth considering then: a hash of each pin in the catalog transaction, so
  boot can check that the record is the one committed.

## Stack

Branches are `mgree-<name>`, worktrees `~/<name>`.

### `catalog-stores-pinned-plans` (SQL-719)

- New store in `mz-catalog`, modeled on `src/catalog/src/expr_cache.rs`:
  `DurableCache` over a new shard, key `(GlobalId, LIR_VERSION)`, value
  `Pinned(bytes)` or `Unpinnable(reason)`, plus the fence entry. The open
  takes every catalog item's `GlobalId`s, used only to remove dropped items'
  records, and the watermark. `OpenedPins::take` returns a `Lookup` per id.
- Shard id and watermark settings in `durable.rs`. The shard id is allocated
  in `initialize.rs`, with a migration that allocates it for existing
  environments. The watermark has accessors only.
- Open decodes in parallel up to a bound. A writable open removes entries
  whose `GlobalId` is not in the catalog. A read-only open only filters them.
- Fence, batching, bounded retries, and metrics, as above.
- Not wired into the coordinator.

### `pinned-plan-test-hooks` (SQL-719)

- `TestServer::pinned_plan_shard`, which reads the shard id from the durable
  catalog read-only, so tests can use `mz_catalog::pinned_plans::testing`
  (`records`, `corrupt`, `upper`). Enables `mz-catalog/test` from
  `environmentd`'s `test` feature. No behavior change.

### `use-catalog-store-instead-of-files` (SQL-719)

- Spawn the open where catalog open reads the expression cache dyncfg, after
  system config is applied and before items are, so the scan and decode
  overlap applying items. Await it right before `bootstrap_dataflow_plans`,
  the first global optimization. Log how long the open took and how long
  bootstrap waited for it. Pass the catalog epoch for a writable process
  and register the store's metrics. Drop `OpenedPins` after bootstrap.
- Do not await store writes on the DDL path.
- Back the coordinator with it, and delete the file backend and
  `--unsafe-pinned-plans-dir` plumbing. Split `pinned_or_fresh_plan` by
  reading and writing: `bootstrap_pinned_plan` only reads (take, instantiate
  if on, count fallbacks and lost writes), and `write_pin` is the single
  writer (pin or `Unpinnable(reason)`, not awaited, never when read-only),
  which CREATE calls. Boot writes nothing, so pre-existing items stay
  unpinned and unreadable or lost records are counted on every boot until
  `backfill-pins-in-background`.
- Gate on a new dyncfg, `enable_pinned_plans`, on by default: production
  writes pins so the write path is exercised, but nothing runs them.
  Running pins at boot sits behind `Config::instantiate_pinned_plans`, which
  only the test harness sets (`with_pinned_plan_instantiation`), so the
  existing end-to-end tests keep checking that pins run correctly.
- Read the enable dyncfg once at boot. When enabled, set
  `pinned_plan_watermark` in the boot transaction if unset, pass it to the
  open, and count `Lookup::Lost` in the lost-write counter. When
  disabled, clear it and do not open the store.
- Open the store after `durable_migrate`, which allocates its shard for
  existing environments. Take the item ids for stale removal before
  migrations, from the committed state: the boot transaction commits after
  the store's open, so a migration's drop that never commits must not cost
  its item its record.
- Pass the persist client's `dyncfgs`, which receive system-variable updates,
  so `pinned_plan_write_retry_max_duration` can change at runtime.
- Port `test_pinned_plans_dir` (now `test_pinned_plans`),
  `test_pinned_plans_read_only`, and
  `test_pinned_plans_survive_apply_replacement` in
  `src/environmentd/tests/server.rs` to the store.
  `test_pinned_plans_survive_alters` runs every ALTER that reaches an index or
  MV (renames of the item, its inputs, schema, and cluster, schema and
  cluster swaps, RETAIN HISTORY, OWNER) and checks the pins stay unchanged
  and run after a restart. `test_pinned_plans_count_lost_writes` removes a
  record and checks the boot counts it and repins. Records land after the DDL
  returns, so tests wait for them. The read-only test compares the shard's
  upper across the read-only boot, which shows it wrote nothing at all.
- Port `lir_corpus_covers_lir` the same way.

### `backfill-pins-in-background` (SQL-719)

- `bootstrap_pinned_plan` queues the ids that need a pin: `Unrecorded`,
  `Unreadable`, `Lost`, `NewerOnly`, and failed instantiations.
- After bootstrap, a self-sent coordinator message pins up to 100 queued ids
  from the catalog's physical plans through `write_pin`, and re-sends itself
  until the queue is empty. Boot no longer pays for a clone and pin per item;
  each batch delays the commands queued behind it.
- DDL writes go through the same loop, which bounds the store's queue (see
  "Writes are batched and bounded"). The coordinator keeps two sets, ids that
  need a pin and ids that need removal, and sends the next batch only once the
  previous `update` resolves. A create adds its id to the first set. A drop
  moves its id to the second, in the same coordinator step that removes the
  item from the catalog, so every id still waiting for a pin has a catalog
  entry; a missing one is a bug (`soft_panic_or_log!`). A drop after its pin
  was handed to the store lands in a later batch, and the store applies
  batches in order. Neither set is durable: after a crash, the open removes
  dropped items' records as stale and reports pending pins lost, and the
  backfill writes them.
- `use-catalog-store-instead-of-files` sends one `update` per DDL without
  waiting, so it does not bound the queue. This PR fixes that, so land it
  before pinning is enabled in production.
- Items whose newest record is at an older LIR version, and readable and
  instantiable, are not queued: that version's migration is
  `write-pins-at-promotion`'s. An unreadable or unusable record at any version
  is overwritten with the running plan.
- Tests: a boot with an empty store backfills every existing item. Restore
  the assertions this PR's predecessor dropped: `test_pinned_plans` checks
  the control's corrupt record is repinned with its fresh plan (reading
  `t1_a`), and `test_pinned_plans_count_lost_writes` checks the lost record
  is written again.

### `catalog-open-turmoil-harness` (on hold)

Hold until adapter reviewers weigh in on whether they want it.

A turmoil harness that runs a full `Catalog::open` per simulated host, with
a chosen access mode, deploy generation, and version, helpers to create user
indexes and materialized views, and crashes at any step. The existing
harness in `src/adapter/src/catalog/open/builtin_schema_migration_tests.rs`
drives only `Migration::run`. Useful beyond pins: read-only opens racing a
writable leader (the SQL-916 class, for the expression cache too), builtin
migrations interacting with `durable_migrate` and the boot commit, 0dt
promotion, and future concurrent `environmentd` processes. First test: an
existing behavior, such as the expression cache's read-only open. Risks:
catalog open runs some work on blocking threads outside turmoil's scheduler,
so a failing seed may not replay exactly; creating items without the
coordinator needs catalog expertise.

### `pinned-plan-boot-turmoil` (on hold, after the harness)

Catalog-open scenarios for pins:

1. A crash after the store's open fenced and removed stale records, before
   the boot transaction commits, around a migration that drops an item. The
   next boot finds every surviving item's record.
2. A boot with pinning disabled between two enabled boots. Items created in
   between are not reported lost.
3. A read-only boot racing a writable leader leaves the pin shard's upper
   where it was.

### `write-pins-at-promotion` (SQL-720)

- On promotion, write the pins for the plans actually running under the
  current `LIR_VERSION`, along with any records a read-only process deferred.
- A pin at an older `LIR_VERSION` falls back for now. This PR owns the hook
  where future `LIR_VERSION` migrations go.

### `read-pins-at-boot` (SQL-720)

Turn `Config::instantiate_pinned_plans` into a dyncfg; its production default
is a product decision.

Consult the pin before optimizing at boot. Today boot optimizes fully and then
substitutes the pinned LIR, so there is no boot-time win and the catalog's MIR
and metainfo describe the fresh plan. Needs decisions on what `optimized_plan`
and metainfo hold on a pin hit, `EXPLAIN OPTIMIZED PLAN`, and ordering against
the expression cache (pin first). Write a short design-doc addendum first.

### `platform-check-lir-corpus` (SQL-923 follow-up)

Platform check that replays `test/sqllogictest/lir-corpus` as MVs across an
upgrade with pinning enabled, asserting zero fallbacks. Nightly plus a
path-triggered PR step on execution-side paths. Depends on #41555.
Comes after `read-pins-at-boot`: mzcompose runs the real binary, which can
only run pins once instantiation is a dyncfg. Before that, the check would
pass without running any pin.

### `pin-introspection-and-notices` (SQL-720)

An `mz_internal` relation giving each index and MV's pin state: pinned (with
`LIR_VERSION`), unpinnable (with reason), lost write, or predates pinning.
Surface fallbacks to users, per the design doc's SLA section.
