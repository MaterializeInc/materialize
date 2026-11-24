# Native coordination review stack

The review branch is `decoupled-coordination-review`, based on
`d9a2c5dc402fd9fa359607305669d05f27215cc4`. The original work is preserved as
`decoupled-coordination-before-cleanup`. The cleanup reference is
`decoupled-coordination-cleanup`. Their final tracked trees are compared separately
from history. No upstream rebase or pre-native state conversion is included.

## Review order and build boundaries

The stack has 80 focused commits. Tests and implementation-specific guide sections
travel with their owning contracts. Cross-component integration coverage follows
the native entrypoints. Architecture, follow-ups and this handoff stay at the top.
Individual commits between the checkpoints are review units, not promises that
all workspace targets build. Check only the packages named at each boundary.

All bookmarks below start with `decoupled-coordination-`.

| Bookmark suffix | Commit | Review group | Verified scope |
| --- | --- | --- | --- |
| `utilities` | `e114194358e427ddcd73a7291ade7965d780d849` | Independent utilities and repository guidance | Python unit checks, not a Rust build boundary |
| `foundation` | `6c1524368364b88ca70714eec088a25c478ec306` | Shared schema and identity types | catalog-protos, repr, cluster-client, controller-types |
| `persist-api` | `8fe0ce24e3edf919ac9af442a6b1424aed16bf57` | Persist admission, observations and relay contract | eight selected mz-persist-client library tests |
| `client-contracts` | `c025545c6bff7aa264a30a16069e3af6a0b8dd9c` | SQL and lower-layer protocol contracts | sql, compute-client, storage-client, txn-wal, cluster-controller |
| `shared-catalog` | `440a0745ef44760f3e7f958ec8d2728720ef43a7` | Durable state, projection, protection and initialization | catalog |
| `replica-runtime` | `c2264d4f8d50f7ec3a3a3a0f280e55bfd073cb49` | Native compute and storage execution owners | clusterd, compute, storage |
| `native-runtime` | `bd8768927d9275244d759c38a4928fe0677b8e41` | Adapters, provisioning, native entrypoints and tools | 21-package all-target strict Clippy below |

The final group adds local launchers, integration workflows, platform deferrals,
workloads, CI and working documents. It changes no Rust, Cargo or protobuf inputs
after `native-runtime`.

Excluded targets matter. Foundation does not build the extracted catalog. Client
contracts do not build the old controller implementation. Shared catalog does not
yet build the adapter. Replica runtime does not build the native adapter/controller
entrypoints. Native runtime checks the 21 packages below, not every workspace
member, and does not constitute runtime acceptance.

## Reproducing scoped checks

Use Rust 1.98.1. Check out the named boundary in a separate workspace. Do not run
concurrent builds against a shared Cargo target directory. The following commands
specify the package and test scopes of the passing evidence. The older logs did
not embed command/revision headers, so this map also records their provenance.

```sh
# foundation
cargo check --locked --all-targets -p mz-catalog-protos -p mz-repr \
  -p mz-cluster-client -p mz-controller-types
# client-contracts
cargo check --locked --all-targets -p mz-sql -p mz-compute-client \
  -p mz-storage-client -p mz-txn-wal -p mz-cluster-controller
# shared-catalog
cargo check --locked --all-targets -p mz-catalog
# replica-runtime
cargo check --locked --all-targets -p mz-clusterd -p mz-compute -p mz-storage
# native-runtime
cargo clippy --locked --all-targets -p mz-catalog -p mz-adapter \
  -p mz-environmentd -p mz-sqllogictest -p mz-compute -p mz-clusterd \
  -p mz-storage -p mz-storage-client -p mz-storage-controller -p mz-controller \
  -p mz-orchestrator-process -p mz-sql -p mz-sql-parser -p mz-txn-wal \
  -p mz-persist-client -p mz-pubsubd -p mz-materialized -p mz-catalog-debug \
  -p mz-debug -p mz-testdrive -p mz-clusterd-test-driver -- -D warnings
# persist-api
cargo test --locked -p mz-persist-client --lib -- --exact --test-threads=2 \
  cfg::tests::initialization_requires_catalog_authorization \
  internal::machine::tests::authorized_state_version_target \
  operators::shard_source::tests::test_query_source_admission_before_start \
  operators::shard_source::tests::test_shard_source_fetch_error_freeze \
  rpc::wire_tests::compatible_relay_envelope \
  tests::recent_since_observes_without_protecting \
  tests::upper_frontiers_without_registration \
  tests::wait_for_upper_without_registering
```

Evidence is retained under `~/.local/share/aj/m3-cleanup/`:

| Scope | Passing log |
| --- | --- |
| Foundation | `review-foundation-check.log` |
| Persist, 8 tests | `review-persist-checkpoint-tests.log` |
| Client contracts | `review-client-contracts-complete-check.log` |
| Shared catalog | `review-shared-catalog-check-fixed.log` |
| Replica runtime | `review-replica-runtime-check-fixed.log` |
| Native runtime | `review-native-runtime-clippy.log` |
| Final formatting | `review-final-format.log` |
| Final Python, 274 passed, 1 skipped, 8 subtests passed | `review-final-python-tests.log` |

Foundation was checked at `4165d70e`. Its later ancestor change only adds the
independent Docker image-tag Python fix and test. Shared catalog, replica runtime
and native runtime were checked before guide folding at `f34c1d83`, `b791b520` and
`91526887`. Direct tree comparisons establish that their only subsequent changes
are to `doc/developer/guide-adapter.md`. Persist and client-contract checkpoint
commits did not change in guide folding. Commit hashes changed as documentation
moved into its owners, not because unchecked Rust repairs were added.

The integration-workflow split has an external manifest at
`harness-stack/manifest.md`. Applying its eight feature patches in order reproduced
all four input files exactly. Independent review checked relocation accounting,
manifest and lockfile edges at every checkpoint, and final tree equality.

See the [handoff](20260903_decoupled_coordination_log.md) for runtime evidence,
failed prerequisite invocations and outstanding acceptance. Historical two-version
results are not a final-head acceptance claim.
