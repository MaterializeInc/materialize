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
`catalog_implications.rs`. Pins currently live in a test-only directory set by
`--unsafe-pinned-plans-dir`. Only that storage is throwaway.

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
- The store holds a watermark: the next user `GlobalId` at the moment pinning
  was enabled. User `GlobalId`s are allocated by a monotonic counter. If the
  dyncfg goes off and on again, the watermark is raised to the next id.
- `DurableCache::set_many` retries until the write is durable, so a write is
  lost only to a crash between commit and write.
- At boot, an item at or above the watermark with no record is a lost write
  and increments `mz_pinned_plan_lost_writes_total` (separate from
  `mz_pinned_plan_fallbacks_total`). An item below the watermark predates
  pinning and is pinned as usual.

Moving the write before the commit was considered. It needs a persist write on
the DDL critical path and pinning against the transaction's catalog state
before the item exists. Revisit only if the lost-write counter shows it
matters.

### Read-only processes never write

A read-only `environmentd` loads, instantiates, and counts, but never writes,
repins, or garbage-collects. Writes it would have made wait for promotion.

## Stack

Branches are `mgree-<name>`, worktrees `~/<name>`.

### `catalog-stores-pinned-plans` (SQL-719)

- New store in `mz-catalog`, modeled on `src/catalog/src/expr_cache.rs`:
  `DurableCache` over a new shard, key `(GlobalId, LIR_VERSION)`, value
  `Pinned(bytes)` or `Unpinnable(reason)`, plus the watermark entry.
- Shard id setting in `durable.rs`, allocated in `initialize.rs`, with a
  migration that allocates it for existing environments.
- Open decodes in parallel up to a bound. A writable open removes entries
  whose `GlobalId` is not in the catalog. A read-only open only filters them.
- Not wired into the coordinator. Unit tests mirror the expression cache's,
  including read-only opens racing leader writes.

### `use-catalog-store-instead-of-files` (SQL-719)

- Open the store at bootstrap behind a handle, like `ExpressionCacheHandle`.
- Back `pinned_or_fresh_plan` and `drop_pinned_plan` with it, record
  `Unpinnable` outcomes, and delete the file backend and
  `--unsafe-pinned-plans-dir` plumbing.
- Gate on a new dyncfg. Its production default is a product decision: ask,
  and use the `mz-feature-flags` skill.
- Set the watermark when pinning is enabled (raising it on re-enable), and
  count `OpenedPins::lost` in the lost-write counter at boot.
- Port `test_pinned_plans_dir`, `test_pinned_plans_read_only`, and
  `test_pinned_plans_survive_apply_replacement` in
  `src/environmentd/tests/server.rs` to the dyncfg. Add a test per ALTER that
  touches an index or MV, asserting whether its pin survives, and a test that
  a simulated lost write is counted at boot.

### `platform-check-lir-corpus` (SQL-923 follow-up)

Platform check that replays `test/sqllogictest/lir-corpus` as MVs across an
upgrade with pinning enabled, asserting zero fallbacks. Nightly plus a
path-triggered PR step on execution-side paths. Depends on #41555.

### `write-pins-at-promotion` (SQL-720)

- On promotion, write the pins for the plans actually running under the
  current `LIR_VERSION`, along with any records a read-only process deferred.
- A pin at an older `LIR_VERSION` falls back for now. This PR owns the hook
  where future `LIR_VERSION` migrations go.

### `read-pins-at-boot` (SQL-720)

Consult the pin before optimizing at boot. Today boot optimizes fully and then
substitutes the pinned LIR, so there is no boot-time win and the catalog's MIR
and metainfo describe the fresh plan. Needs decisions on what `optimized_plan`
and metainfo hold on a pin hit, `EXPLAIN OPTIMIZED PLAN`, and ordering against
the expression cache (pin first). Write a short design-doc addendum first.

### `pin-introspection-and-notices` (SQL-720)

An `mz_internal` relation giving each index and MV's pin state: pinned (with
`LIR_VERSION`), unpinnable (with reason), lost write, or predates pinning.
Surface fallbacks to users, per the design doc's SLA section.
