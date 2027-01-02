# Move the main Console into DDIR

Base the work on `upstream/main`, inspected at `ad7671e593` on 2026-12-28.
Start from `console/src/platform` and the sync engine in
`console/doc/design/20260902_sync_engine.md`. Leave the worksheet PR and its
experimental UI out of this series. Paths below are relative to `console/`.

## Rendering decision

DDIR generates the DOM by default. Each view produces the spreadsheet's
`html` collection of keyed Node, Attribute, Label, Decimal and Position facts.
Subscriptions, browser events, URL state and local preferences feed the program.
A shared host applies signed changes to existing DOM nodes, preserves input
focus and restricts tags, attributes and links. Links target local routes or
the configured support URL.
React may mount a host inside an existing route. Any additional React use needs
a documented reason at the boundary and a condition for removing it. Existing
React pages are migration targets. Keep React where it provides useful browser
or library integrations. Measure progress by how much state, computation and
rendering DDIR owns.

Move Object Explorer first, including the search field and type controls.
Use the same output for cluster metrics and status tables, workflow positions
and highlighting, SQL results with ordering, filters and pagination, notification
visibility and dismissal, navigation, breadcrumbs and contextual actions.
Verify DOM identity on unrelated updates and removals, keyboard operation,
back and forward navigation and focus while subscriptions advance.

## Spike status

The [rendering guide](../../console/src/ddir/README.md) records the active
programs and their remaining host responsibilities. TanStack DB is removed.
The first pass opts 69 executeSqlV2 call sites into live reads and makes 39
timers conditional on fallback. Run `yarn ddir:inventory --json` to review
the current list. These are static counts, not measured subscription coverage.

Workflow simulation and SQL comparisons now maintain local reference sets
alongside live inputs. DDIR generates both graph cards and SVG paths, and
renders page tabs. The worker sends changed row handles and counts after each
sealed batch. Existing query consumers still request snapshots.

Next, trace the remaining reads by route, verify fallback and reconnection,
and replace snapshot adapters with signed input batches. Extend the DOM
programs to the rest of the cluster tables, notifications and
contextual actions. Measure steady-state costs before expanding rollout.

## What we want to delete

Make DDIR the default place where the Console computes what the user sees and
what happens after an interaction. Replace every feasible Console-owned
Materialize read with a shared SUBSCRIBE feeding DDIR. Include one-shot detail
reads, dropdowns, checks and background refreshes. Also migrate the computation
behind existing subscriptions. A hook that reconstructs an array from a stream
and still does the original join in JavaScript is unfinished.

Keep the same jobs possible across the main Console. A list can reorder live,
a chart can update on progress, and loading, grouping, selection, page boundaries
and navigation can change. Prefer deleting a special case when a simpler live
interaction answers the same question. Keep deep links usable and preserve
SQL meaning, data accuracy, access boundaries, deployment support, cancellation
and write confirmations. No new product surfaces are required.

Measure actual removal of application logic. Count hand-written TypeScript
removed and added, DDIR source, generated bindings, tests and host glue separately.
Track the remaining reads, page reducers, live queries, selectors and caches by
owner. Do not claim a win for moving code to another TypeScript package.

## Measure the work first

1. Build a repeatable inventory from the TypeScript AST and compiled SQL. Trace
   callers through `executeSql`, `executeSqlV2`, the `useSql*` family, query
   factories, raw requests, mutation callbacks that perform reads, and WebSocket
   send sites. Include lazy routes, option lists and version-specific paths.
   Classify each statement in a batched request. Separate user SQL, Console SQL,
   existing streams, writes and non-SQL services.
2. Extend `e2e-tests/scalability/helpers.ts` and `query-audit.spec.ts` to observe
   both HTTP and WebSocket traffic. Record normalized fingerprints, route,
   frequency, open and close times, rows, bytes, progress and time to useful
   results. Omit parameters, credentials and statement text. Exercise cold and
   warm loads, revisits, idle tabs, filter churn, permission levels and reconnects.
   Join traces back to the static inventory. Keep unobserved callers visible.
3. Give each Console read a disposition in a checked, generated report.
   Record its source, stable key or bag semantics, required scope, retention,
   consumers, replacement DDIR output, and any remaining exception with evidence.
   Fail the audit on new unclassified reads or a migrated route resuming polling.
   Report unique fingerprints and executions per task separately. Include how
   many SELECTs disappeared because a view already had the data.
4. Capture main's answers to representative user tasks before changing code.
   Use the existing SQL, unit and browser tests as reference oracles. Compare
   observable data and actions at equivalent progress.

Initial search at this revision finds **52** explicit `refetchInterval:`
settings across 15 files. Reproduce from `console/` with
`rg -c 'refetchInterval\s*:' src -g '*.ts' -g '*.tsx' -g '!*.test.*' -g '!*.stories.*'`.
The seven platform query modules for clusters, sources, sinks, freshness,
maintained objects, roles and query history contain 42. These counts include
conditional paths and exclude reads without timers. Use the inventory to establish the
denominator for conversion.

## Runtime and data contract

Use the [DDIR spreadsheet](https://github.com/TimelyDataflow/differential-dataflow/tree/59d36012da39e766784fe46dbcc34739ab9b8074/interactive/tutorial/page/playground/projects/sheet)
from `master-next` as the model. Its inputs include both data and user actions.
Its state survives ticks, recursive rules resolve dependencies and separate
outputs drive the view. Apply that division to each Console surface.

- Pin the upstream revision. Build the WASM runtime reproducibly for dev,
  tests, CI and the Console image. Check licensing and the existing dependency
  workflow before changing dependencies. Probe the tutorial ABI with real
  catalogs. Generate typed codecs and output bindings from program declarations
  and query result types. Test nulls, timestamps, intervals, decimals, large
  integers, Unicode and composite keys. Avoid lossy numeric conversion. Measure
  the text interface before deciding on a binary bridge.
- Start one long-lived worker per active authorization and environment scope
  in `src/components/AppInitializer.tsx`. Use the store session lifecycle in
  `src/api/materialize/subscribeSession.ts`. One logical program shares catalog
  relations. Scope high-volume modules by active consumers. The DOM host subscribes
  to signed HTML updates. Publish one coherent change set per tick,
  preserve identity for unchanged rows and avoid copying every table per frame.
- The host owns authenticated I/O, codecs, worker lifetime, browser storage,
  URL and DOM effects, SQL execution, painting and external libraries. Turn
  route, filter, expansion, selected ID, page, viewport, time range, focus and
  clock changes into inputs. Use DDIR rules for membership, joins, recursion,
  counts, ranking, selection repair, derived status, disabled actions, form
  dependencies and request demand. Use `var` and `set` for stateful interactions.
  Test sparse updates and ties. Never replay a write on a new tick or reconnect.
- Expose logical feed demand from DDIR. The host maps it to typed SQL builders
  and shares identical subscriptions within a scope. Key by query family,
  normalized server parameters, effective identity, database, cluster, version
  and address. Reference count, briefly retain hot scopes and close unused ones.
  Changing a client filter should usually produce no SQL. Deduplicate within
  a tab first, then evaluate cross-tab sharing for equivalent scopes.
- Keep subscriptions narrow. Prefer existing indexed relations and reusable
  projections. Push access checks, sensitive filtering, large reductions and
  time bounds to Materialize when needed. Move overlapping joins and presentation
  logic to DDIR. Compare combined feeds against separate feeds on the wire
  and on `mz_catalog_server`. A subscription per component is a regression.
- Adapt `MaterializeWebsocket`, `WebsocketConnectionManager` and
  `buildSubscribeQuery` first. Feed signed `mz_diff` directly for bags.
  For ENVELOPE UPSERT retain just enough keyed state to retract the previous
  value and insert its replacement. Treat deletes, violations and errors
  explicitly. A progress frontier closes times strictly below it. Apply each
  closed batch atomically, including empty progress. Align related feeds at
  their common frontier when timelines are comparable. Otherwise use a single
  server query for invariants that require a consistent snapshot.
- Stage reconnect snapshots separately and replace the old input at completion.
  Never append a fresh snapshot to stale state. Reject late messages by
  generation. Clear outputs and terminate old consumers on identity, role,
  organization, region or endpoint changes. Preserve permitted warm starts
  from `src/store/syncEngineCache.ts` only for a matching, versioned scope.
  Cache complete permitted inputs only. Keep query text, results and sensitive
  data out of shared persistence. Bound history, queued bytes, idle feeds and
  interned handles. On overflow resnapshot safely instead of losing diffs.

## Migration sequence

Deliver vertical slices. For each one, run the old and new computation on the
same captured inputs in tests, replace all consumers, then remove the superseded
path. Temporary adapters must have an identified last caller.

| Slice                                | What moves into DDIR                                                                                                                                                                                                                                                                                                                                                                | What should disappear                                                                                                                                                                                                                                     |
| ------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1. Catalog and Object Explorer       | Feed the existing app-wide objects, schemas and clusters plus the route's namespaces. Compute the database tree, empty namespaces, search, type filters, expansion, breadcrumbs, selections and picker options. Serve database, schema and object details from these views. Add scoped feeds for missing columns, indexes, comments and dependency data.                            | The atom-to-collection copy in `src/store/allObjectsCollection.ts`, `allNamespacesCollection.ts` live queries, `buildObjectExplorerTree.ts`, most of `objectExplorerState.ts` and redundant detail requests in `src/platform/object-explorer/queries.ts`. |
| 2. Workflow and dependencies         | Use the existing indexed `mz_internal.mz_object_graph_edges` feed where supported. Compute upstream and downstream closures separately with distinct fixed points. Join node data, active node, sidebar relatives and maintained-object dependencies. Keep isolated roots. Test cycles, diamonds and last-path deletion.                                                            | `workflowGraphTraversal.ts` adjacency rebuilds, `workflowGraphEdgesCollection.ts` full-edge reads, repeated node lookups and sidebar traversals. Retain the pre-26.39 compatibility path until an equivalent feed works there.                            |
| 3. Sources, sinks and overview       | Share catalog and status inputs across lists, details, overview cards and search. Reuse statistics streams for current values. Scope error events and source tables. Compute rates, buckets, empty states, filtering and totals incrementally.                                                                                                                                      | Five source and four sink polling settings, duplicate current and history reads, and per-card scans where the streams cover them.                                                                                                                         |
| 4. Clusters and replicas             | Tackle all 22 polling sites in `src/platform/clusters/queries.ts`. Share cluster, replica, deployment lineage, index, owner and process inputs. Port the existing `useLiveClusterUtilization`, `useLiveLargestObjects` and `useLiveHydration` paths. Compute maxima with their associated samples, memory breakdown, top lists, offline spans, hydration episodes and chart series. | Parallel polling and live implementations, collection-specific queries, repeated sorts, `replicaUtilizationBinning.ts` transformations and per-replica fan-out.                                                                                           |
| 5. Freshness and maintained objects  | Reuse lag and hydration aggregates, cluster membership and graph edges. Derive current status, list joins, scoped time buckets, critical paths and drill-downs. Compare percentiles to authoritative SQL and keep exact server summaries where appropriate.                                                                                                                         | `buildMaintainedObjectsList`, duplicate lag maps, overlapping freshness, source statistics and history requests in both query modules.                                                                                                                    |
| 6. Roles, privileges, creation flows | Reuse the roles feed. Add scoped memberships, grants, owners and connection metadata. Compute role closure, display privileges, option availability, dependencies, validation and wizard state. Recheck authorization and mutation preconditions on the server.                                                                                                                     | Repeated role graph, membership, option and owner queries, form-specific joins and invalidation chains.                                                                                                                                                   |
| 7. Query history                     | Subscribe to authorized bounded activity and lifecycle data. Derive filter choices, status, running duration and pagination. Request sensitive detail only on selection. Use bounded historical feeds for older pages. Exclude the Console's own monitoring traffic as main does where applicable.                                                                                  | Per-statement lifecycle polling, redundant users and cluster queries, repeated client filtering and list refreshes.                                                                                                                                       |
| 8. SQL shell and remaining routes    | Keep user statements and their sessions intact. Feed user-requested SUBSCRIBE output to DDIR for raw and consolidated views. Derive result pages, follow state, history selection, completions and catalog lookups. Sweep every remaining route, including connections, secrets, admin, billing and non-SQL services, for client computation to port.                               | `mergeMzDiffs` in `src/platform/shell/store/shell.ts`, duplicate result state, remaining SQL-backed selectors, ad hoc caches and timers.                                                                                                                  |

After the final consumer moves, delete the unused branches of `SubscribeManager`,
`subscribeCollection.ts`, `useScopedSubscribeCollection.ts`, session factories,
collection dependencies, duplicated atoms and SQL-specific query adapters.
Audit imports and runtime traces before removal. Keep a small effect boundary
for transport and genuinely external requests.

## How to exhaust the SELECT inventory

For each read, try these in order.

1. Derive it from an existing DDIR relation. This includes reads triggered by
   hover, navigation, picker changes and post-mutation invalidation.
2. Add missing columns to a shared feed or subscribe to a narrow keyed relation.
   Rewrite unsupported query shapes into streamable inputs plus DDIR operations.
3. For long histories, use a bounded initial range and a live tail, with
   explicit handoff at a common frontier and expiry by retraction. Try finite
   `UP TO` subscriptions for fixed windows when supported. Cover the handoff
   with insert, correction and deletion tests. Expire rows even on quiet streams.
4. If a direct read remains, try driving it only when a subscribed dependency
   changes. For example, test catalog-driven refresh of `SHOW CREATE` against
   an in-place definition change that preserves the object ID. Keep an explicit
   refresh path if the subscribed facts cannot detect it.
5. Document the smallest remaining direct read and why. Examples include
   session-specific diagnostics, transaction-bound validation, unsupported
   versions, or measured resource costs after trying narrower feeds. Keep user
   SQL, DDL, cancellation, authentication, connectivity probes and external APIs
   faithful to their actual protocols. Feed returned facts into DDIR where useful.

## Verification and finish line

- Prove the first slice end to end before spreading the host API. Open Object
  Explorer, search and expand, create and rename objects from another session,
  then drop a selected object. Verify the tree, picker and detail update without
  a refetch. Switching regions must never expose the old rows. Repeat on a warm
  cache, a cold cache and after a connection loss.
- Run real WASM in unit tests. Compare output maps with reference queries after
  randomized signed batches, repeated keys, empty frontiers, skewed feeds,
  canceled requests and concurrent UI edits. Include older supported versions
  and restricted roles. Exercise the full Console against a fresh local emulator.
- Run `yarn typecheck`, `yarn lint`, targeted and full Vitest, SQL tests,
  production build and relevant end-to-end suites. Extend query audit to check
  zero repeat SELECTs for converted tasks, one feed per active scope, no
  duplicate subscriptions after remount, and release after leaving the route.
- Compare main and candidate bundles with the same workload, host and seed
  using `../test/workload-replay`'s `console-scalability` workflow. Measure cold
  load, steady state, multi-tab stress and 10, 20 and 30 viewers. Compare
  baseline-adjusted CPU per viewer, subscription operators, bytes, worker heap,
  time to first useful render, update latency, React commits and main-thread
  stalls. Use browser viewers to measure sustained subscriptions. HTTP replay
  alone misses that cost. Investigate regressions before accepting a conversion.
- Finish when every known read has a tested disposition, every compatible
  Console-owned SELECT has been eliminated or converted, every retained one
  has evidence, and migrated views have one implementation. Publish the
  before/after counts, measured costs, intentional UX differences and the
  remaining host responsibilities. Remove this temporary plan at the end.
