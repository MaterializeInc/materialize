# Decoupled coordination: current handoff

## Completed cleanup and next action

The review stack is complete on `decoupled-coordination-review` in
`/home/ubuntu/materialize-review`: 80 dependency-ordered commits, with independent
utilities at the bottom and tests and contract documentation alongside their
owners. The original final head `fa4ee872` is preserved as
`decoupled-coordination-before-cleanup`. The original branch, workspace and
unrelated TOML remain untouched. No upstream rebase was performed.

The final tracked tree matches `decoupled-coordination-cleanup` exactly. See the
[review-stack map](20260903_decoupled_coordination_review_stack.md) for checkpoint
commits, exact package scopes, reproduction commands and evidence provenance.
Intermediate checkpoints build their named crate sets, not the entire workspace.
Independent review checked history grouping, manifest/lock edges, deletion and
relocation accounting, and tree equality. Its two findings were resolved by adding
that map and folding guide contracts into 15 implementation owners.

Approved cuts removed about 17,000 net lines, mostly obsolete experimental schema
snapshots and investigation tooling. Focused reproducers and idle measurements are
archived outside the checkout. Short Zippy is randomized again. Final schema v93
replaces the experimental sequence after base v92. Historical codecs remain, but
pre-native opening is rejected rather than converted. Fresh environments are
required, including for earlier experimental v93 state.

Writable storage compaction now follows committed catalog bounds only. Read-only
leases, alias protection and explicit finalization permission remain. Temporary
phase clocks and tracing switches were removed, not retry budgets, validation or
operational metrics. Working documents and `AGENTS.md` remain. Independent removal
reviews found no correctness regression.

## Cleanup verification

- Schema tests, all 33 storage-collection tests and coherent-v92 rejection passed.
- Scoped checkpoint checks and eight selected Persist tests passed. The native
  runtime checkpoint passed strict all-target Clippy across 21 packages.
- Final Python checks: 274 passed, one explicit unsupported-case skip and eight
  passing subtests. Formatting, Cargo dependency lint and whitespace checks passed.
- Final catalog library suite: 427 passed, two ignored. The initial default-stack
  invocation overflowed. The established CI setting `RUST_MIN_STACK=4194304`
  resolved that prerequisite. A subsequent run failed only because PostgreSQL was
  absent. With the PostgreSQL fixture, the unchanged complete suite passed.
- Default-debug native binaries rebuilt at `66de55a4`. A fresh v93 environment
  passed the unchanged frontier fixture, including peer join/restart/removal,
  survivor writes and catalog-replica reconstruction, and the two-adapter
  temporary-object fixture. These binaries contain the final Rust/Cargo/protobuf
  bytes. Later history and handoff changes are documentation-only.
- Runtime caps stayed at six CPUs/28 GiB plus two CPUs/8 GiB for fixtures, with no
  swap. Memory-event counters did not change. Owned native processes and the
  PostgreSQL fixture were stopped after collecting binary and inventory receipts.

The broad offline lint was stopped after starting unrelated code-generation builds
and is not a pass. Native smoke is not the full compatible-version M3 acceptance
suite. Historical results below remain historical.

**Next action:** review the reconstructed stack. Full final-head compatible-version
lifecycle, DDL, adapter-loss and scheduled-refresh MV acceptance remains outstanding.
Do not implement the deferred concurrent-DDL redesign or classifier exception as
part of cleanup.

Cleanup evidence: `~/.local/share/aj/m3-cleanup/`. Key logs are
`final-catalog-tests-with-postgres.log`, `final-native-smoke.log`,
`final-native-provenance-teardown.log`, `review-final-python-tests.log` and the
checkpoint logs named in the review-stack map. Rust 1.98.1 was used. Do not run
concurrent builds against `/home/ubuntu/materialize/target`. Old split-debug caches
were removed to retain disk headroom.

## Decisions in force

- Fixed-refresh revalidation keeps the chosen timestamp and protection. It
  rechecks dependencies, the target namespace and CREATE/USAGE privileges. It
  borrows the approach of upstream main's DDL command framework without a
  rebase, because main does not cover CREATE MATERIALIZED VIEW yet. See
  `upstream-ddl-command-survey.md`.
- Merging main is not authorized. Keep pinned upstream
  `d9a2c5dc402fd9fa359607305669d05f27215cc4`.
- The pre-native upgrade-smoke job is marked unsupported. List it with its
  reason in the PR description.
- Deferred: statistics and compute introspection ownership, positive
  builtin-schema migrations, pre-native conversion, and
  Kubernetes/operator/Terraform integration. The retry-scheduling cut stays
  approved. See the [follow-ups](20260903_decoupled_coordination_followups.md).
- Do not weaken assertions, raise deadlines or runtime limits, change Persist or
  the 60s publication default, or add unrelated optimizations.

## Outstanding work

- **Inherited coverage gap.** The native branch already removed the old
  `workflow_test_occ_zero_row_write_linearization`. Current unit tests check the
  no-row answer timestamp, and integration tests check oracle-driven progress and
  write visibility. No equivalent deterministic delayed-oracle zero-row witness
  was identified. Cleanup does not remove further coverage or claim those tests
  are equivalent.
- **CI.** [Build 144551](https://buildkite.com/materialize/test/builds/144551)
  finished with Testdrive 6 and 7 failing on `DDLTransactionRace` during explicit
  `CREATE SOURCE` / `CREATE TABLE FROM SOURCE` transactions. Cluster 4 passed the
  frontier-publication setup repair. Merge skew remains accepted and pre-native
  upgrade smoke remains unsupported. No other jobs failed.
  Evidence: `ci-144551/` and `cluster-lag-gate/outcome.md`.
- **DDL diagnosis.** Do not implement the narrow runtime-classifier exception.
  The broader concurrent-DDL question is deferred. The historical CI writer
  remains unattributed. Both full local fixture attempts exceeded the fixed memory cap,
  so they are not passing workflow evidence. The controlled one-cluster run is
  diagnostic only. See `explicit-ddl-conflict/` and
  `ci-144551/policy-delay-{run,outcome}.log`.
- **Startup proposal.** Current debug cold startup reaches controller HTTP in
  19.81 s and SQL in 48.96 s. Ordinary builtin optimization costs about 15 CPU-s,
  mostly logical optimization. Exact metadata rules out simply enabling replica
  deferral on the controller. Paired cache publication could avoid duplicate
  adapter work, but needs compatibility and startup-order decisions. No such
  change is approved. See `current-controller-startup-outcome.md`.
- **Two unexplained events.** A walkthrough run stopped on the resource guard
  and passed on rerun. A probe shows a guard weakness but not the original
  process. The scheduled-MV suite failed once intermittently. A recurrence of
  either needs diagnosis, not a rerun.

## Historical implementation outcomes

Prior CI built the normal x86 images without publishing standalone pubsubd.
Both parallel platform-check partitions passed, with the Iceberg commit-interval
check actually executed. Cargo tests, native adapter-loss, catalog publication,
warm promotion, hydration stability and Console E2E jobs also passed. Native
tests retain the materialized multi-call image and separate relay process.
Public-image checks are unchanged. See `ci-144537/` and
`pubsub-image-publication/`.

ALTER SINK acquires earlier protected input history through existing durable
admission rather than reusing a later adapter grant. Ordinary SQL acquisition
is unchanged. The debug Iceberg witness timed out at 300s before the repair and
completed in 0.238s afterward, with external rows verified. The unchanged
commit-interval check passed before and after. Targeted protection tests and
independent review cover admission and races. The full adapter library suite
also passed. See `alter-sink-overlap/outcome.md`
for the exact witness, limits, receipts and failed harness attempts.

Implementation `c1b310c5` passed the default-debug two-version walkthrough,
DDL with combined ingestion, adapter loss, subscription identity, the 60s
four-index workflow and scheduled/replica-targeted MV suites. Both versions wrote before and after promotion, with warmed
execution and surviving protection preserved. Retired reopening was rejected.
The pair shares implementation and plan encoding, not arbitrary-release
compatibility. DDL used a stricter resource split, so do not compare its timing
with earlier container runs. Other container runs retained the original caps.
Evidence: `current-native-acceptance/`. Its `catalog-completion-outcome.md`
records the test-only repair's reproduced failure, passing result and checks.
Receipts are preserved locally. These are not full acceptance reruns after the
ALTER SINK repair.

Targeted checks cover fixed-refresh snapshot retention and current privilege
validation, conditional shared maintenance, catalog-derived introspection,
status-history retention and replica reconstruction. Earlier connector handover
runs kept predecessors live and forced reconnects, at reduced input volume.
Detailed outcomes: `fixed-refresh-outcome.md`, `final-cdc-evidence/`,
`replica-startup-comparison.md` and `native-final-bounded-audit.md`.

## Machines and evidence

Resource rules are in the prompt. Builds on scratch use every vCPU. The editing
VM is available for compiles, targeted tests and the full `bin/controllerd`
setup. Runtime limits stay fixed: container runs 40 GiB and eight CPUs, direct
native runs 28 GiB and six CPUs plus 8 GiB and two CPUs for fixtures. Never
overlap builds and runtimes. Keep a 30 GiB disk reserve.

Worker `i-04aaff9ac16f9c30c` no longer exists in the scratch account and region.
Authentication works again, but the post-expiry lookup returns no instance.
See `ci-144551/worker-after-expiry.json` and
`ci-144551/policy-delay-collection-retry.log`. Its historical `remote.py` must not be reused without
rebinding it to a recorded worker. Cleanup used the separately recorded worker
`i-0ef64fb39d2e5fa76` through the helper in `m3-cleanup/`. Its one-day expiry still
applies. Runtime processes are stopped, while build artifacts remain available
until expiry. No shared network ingress was changed.

The following former worker paths are not available: `materialize-m3-final-head`,
`materialize-m3-controller-followups`, and `materialize-m3-fixture-checks` under
`/home/ubuntu/`. Their source and binary receipts identify prior evidence, not
currently usable installations. The last controlled run's local wrapper result
is preserved, but its remote SQL trace and diagnostic artifacts were not
recovered. Rebuild from recorded source on a fresh worker for further checks.

The fixed-refresh overlay was verified in the former fixture worktree. Source
and binary receipts are preserved off-worker in `mv-final-receipts/`. Do not
replay old transfer packets without checking their base and source hashes.

Historical debug artifact paths include `native-decoder-json-guard/artifacts/`
and its `testdrive-helper/`. Verify availability before reuse. The matching
`libduckdb.so` needs its library path set. Cached testdrive v26.43
cannot read v26.46 Persist state. Do not mix sibling binaries.

Evidence root: `~/.local/share/aj/m3-evidence/native-only/native-ci-recovery/`.
The previous, longer handoff with every log pointer is
`handoff-before-cleanup-2026-11-23.md` there. Key entries:

- `ci-144427/`: annotations, job logs and the failure inventory.
- `final-acceptance/`: bounded drivers, decoder probes and the
  temporary-cleanup overlay.
- `status-history-diagnosis.md`, `storage-shards-decoder-investigation.md`,
  `liveness-fixture-outcome.md`, `temporary-cleanup-outcome.md`: diagnoses
  behind the committed repairs.
- `replica-metadata-verification.md`, `replica-boundary-independent-review.md`:
  replica startup change.
- `native-final-bounded-audit.md`, `remaining-inline-owner-inventory.md`: scope
  and retained work.

Preserve the unrelated temporary TOML file in the editing worktree.
