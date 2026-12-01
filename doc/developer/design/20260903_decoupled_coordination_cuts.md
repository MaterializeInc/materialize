# Decoupled coordination cuts

| Proposal | Decision | Lines actually removed |
| --- | --- | ---: |
| Remove the catalog publication measurement workflow and its CI job (`9ac0f4724f`, `fcd570ed39`) | Denied | 0 |
| Remove replica-only deferred builtin-view optimization | Approved and committed | 397 |
| Share the catalog commit retry stage for DROP OBJECTS (`84e1f4f1be`) | Approved and committed | 139 |
| Remove mzcompose fixture-wide cgroup parent injection (`03c98f59e0`) | Approved and committed | 166 |
| Replace ordinary DDL retry continuations with bounded inline attempts and SQLSTATE 40001 on definitive contention | Approved and committed | 889 |
| Reject DDL that removes a surviving selected plan’s physical import instead of reoptimizing the dependent plan | Approved and committed | 1258 |
| Remove the standalone native Persist relay and use durable fallback by default | Denied | 0 |
| Keep live adapter inventory in controller HTTP only; remove durable AdapterRuntime observations and their two SQL projections | Set aside for adapter and catalog hunt | 0 |
| Run each query-owned transient dataflow on one replica instead of merging redundant executions (15cff860a8) | Denied | 0 |
| Remove the cluster, limits and upsert mock simulations of native replica launch, keeping the live workflows | Set aside for broader test cuts | 0 |
| Remove the ten branch-added clusterd catalog-follower test modules and their private harnesses, retaining live integration workflows | Approved and committed | 5036 |
| Remove four branch-added compute query worker and wire test modules, keeping live peek and subscription workflows | Approved and committed | 2575 |
| Remove four branch-added storage worker and transport test modules, keeping live source and sink workflows | Approved and committed | 2117 |
| Remove the branch-added catalog retention and compute read-protection test suites, keeping live protection workflows | Approved and committed (test-only; local checks passed) | 3940 |
| Remove the branch-added deployment initialization tests and their private table-registration pause | Approved and committed | 1242 |
| Remove the branch-added replica plan transaction suite, retaining live selected-plan and catalog open tests | Approved and committed | 1814 |
| Remove the branch-added Python tests of mzcompose workflow behavior in test_mzcompose_results.py, retaining the workflows themselves | Approved and committed | 1506 |
| Remove the five branch-added adapter query-client test modules, retaining live query and subscription workflows | Approved and committed | 2970 |
| Remove the standalone catalog oracle race tests, retaining the parent read/write suite and live lifecycle workflows | Approved and committed | 1019 |
| Remove the branch-added durable transaction lifecycle test module, retaining catalog open, read/write, and live lifecycle workflows | Approved and committed | 915 |
| Remove four branch-added catalog transaction fixtures for replica and temporary-item identity, keeping live DDL and restart workflows | Approved and committed | 1002 |
| Remove the branch-added environmentd catalog completion and contention test, retaining live DDL workflows | Approved and committed | 1108 |
| Remove the controller reconciliation test fixture, retaining live provisioning and restart workflows | Approved and committed | 673 |
| Remove three branch-added Python test modules for deployment preflight, deferral and platform lifecycle, keeping live workflows | Approved and committed | 625 |
| Remove all five workload-specific Python simulations of native launch and restart, retaining their live mzcompose workflows | Approved and committed | 579 |
| Remove the branch-added frontier semijoin SQL equivalence fixture, keeping production-view checks | Approved and committed | 151 |
| Remove branch-added storage collection compaction and recovery tests and their private fixture, retaining the inherited snapshot-stats test and live workflows | Approved and committed; kept ported finalization and alias regressions | 2329 |
| Remove the two catalog unit scenarios for storage retained across native client retirement, preserving inherited ephemeral-item cleanup tests | Approved and committed | 747 |
| Remove two native catalog progress observation and conflict scheduling tests, keeping inherited revision and multi-subscriber tests | Approved and committed | 313 |
| Remove the nine branch-added catalog state read-protection projection tests and their local fixture, preserving the inherited deep-chain regression | Approved and committed | 863 |
| Remove four branch-added retirement preparation race tests, keeping the two-version explicit retirement contract test | Approved and committed | 392 |
| Remove the branch-added storage frontier publisher test module while retaining live frontier workflows | Approved and committed | 839 |
| Remove five branch-added collection write contention tests and their fixture, preserving the five inherited row tests | Approved and committed | 708 |
| Remove the five branch-added adapter storage facade tests, retaining storage integration workflows | Approved and committed | 374 |
| Remove two branch-added durable catalog append-conflict tests, preserving the version-step and coexistence tests | Approved and committed | 184 |
| Remove the branch-added cached collection certification test, keeping live frontier and durable read-protection coverage | Approved and committed | 212 |
| Remove the two branch-added catalog initialization flag tests, retaining version-step and explicit retirement coverage | Approved and committed | 89 |
| Remove five mocked CLI launch, listener and prebuilt binary tests while preserving stop and reset safeguards | Approved and committed | 139 |
| Remove three branch-added command construction tests for pubsub, overrides and Cargo service selection | Approved and committed | 88 |
| Remove the branch-added Iceberg competing-catalog fixture and its five commit-race tests, preserving live commit-conflict and fenced-writer workflows | Approved and committed | 687 |
| Remove the adapter registration retry race fixture, preserving inherited transaction-write retry coverage | Approved and committed | 343 |
| Remove two branch-added retired write-target tests, retaining group-commit ordering and inherited retry coverage | Approved and committed | 184 |
| Remove the branch-added group-commit ordering test and its private event and payload recordings | Approved and committed | 119 |
| Remove seven branch-added caught-up readiness tests while retaining the four inherited replica-health tests and live deployment workflows | Approved and committed | 380 |
| Remove the branch-added written metric plan test fixture while retaining the production plan builder and live workflows | Approved and committed | 386 |
| Remove five branch-added standalone table writer tests and their test-only writer constructors, preserving catalog recovery and write-conflict tests | Approved and committed | 495 |
| Remove eight adapter read-protection publication tests and their synthetic input helpers, retaining the cancellation test and live publication workflows | Approved and committed | 422 |
| Remove the branch-added DDL commit response fixture, retaining inherited session parameter protocol coverage | Approved and committed | 158 |
| Remove two branch-added storage bootstrap registration batch tests, keeping catalog-backed writer recovery coverage | Approved and committed | 84 |
| Remove two branch-added cluster policy retry tests and their preparation fixture, retaining the inherited audit-reason test | Approved and committed | 179 |
| Remove the two branch-added timestamp selection unit tests, preserving inherited SQL timestamp coverage | Approved and committed | 148 |
| Remove two branch-added mock deployment-status wait tests, retaining deployment workflows and the wait helper | Approved and committed | 50 |
| Remove the branch-added capture descriptor regression test, retaining the subprocess cleanup fix | Approved and committed | 74 |
| Remove four branch-added compatible-build manifest fixture tests, keeping the builder and live two-version CI | Approved and committed | 88 |
| Remove the branch-added Docker image tag classification test file, retaining the tag fix and real image-selection workflows | Approved and committed | 33 |
| Remove the branch-added parallel-workload error classification fixture, retaining the classifier and live workload | Approved and committed | 94 |
| Remove five native storage-controller lifecycle and hydration tests and their local fixture, keeping storage history and live workflows | Approved and committed | 504 |
| Remove three branch-added WAL retirement race tests and their stale-writer fixture, retaining the inherited WAL tests | Approved and committed | 198 |
| Remove two branch-added durable written-plan selection tests, retaining environmentd plan integration coverage | Approved and committed | 188 |
| Remove the branch-added render-plan enrichment test, keeping production conversion and live dataflow coverage | Approved and committed | 99 |
| Remove the branch-added two-adapter storage usage claims test, preserving the five inherited usage tests | Approved and committed | 158 |
| Remove the competing builtin history pruners test and its exclusive failpoints, retaining inherited retention tests | Approved and committed | 376 |
| Remove the fixed-refresh DDL race fixture and its exclusive optimizer pause, preserving the materialized-view SQL tests | Approved and committed | 344 |
| Remove the branch-added catalog certification snapshot-count test, preserving SQL and HTTP execution paths | Approved and committed | 117 |
| Remove the branch-added pre-installation timeline protection test, keeping durable read-protection coverage and the ported comment ID collision test | Approved and committed | 192 |
| Remove the synthetic plan introspection fixture while keeping the real-plan integration test and inherited SQL suites | Approved and committed | 441 |
| Remove the two branch-added prepared role password transaction tests, preserving SQL role tests | Approved and committed | 143 |
| Remove three branch-added catalog index candidate and snapshot overlay tests, preserving the inherited transaction and skip-scan tests | Approved and committed | 160 |
| Remove two branch-added OID allocation transaction tests, retaining duplicate-OID snapshot replay coverage | Approved and committed | 222 |
| Remove three synthetic retirement ownership tests and their raw-row helper, retaining admission and live retirement coverage | Approved and committed | 233 |
| Remove the port hint and overlapping bind-address reservation tests, retaining TCP discovery and connection adoption | Approved and committed | 53 |
| Remove the branch-added synthetic adapter lag-metrics fixture, retaining inherited cluster metrics workflows | Approved as autonomous batch and committed | 63 |
| Remove three branch-added replica-isolation compaction-probe meta-tests, keeping the inherited live disruption workflow | Approved and committed | 111 |
| Remove the branch-added local test-driver subprocess cleanup fixture, retaining group cleanup and the driver workflows | Approved as autonomous batch and committed | 69 |
| Remove the staged-batch WAL retry test and its private gated consensus backend, retaining inherited WAL retry, conflict and stress tests | Approved and committed | 171 |
| Remove the branch-added cross-shard cleanup and restart fixture, retaining inherited WAL cleanup, retry and contention tests | Approved as autonomous batch and committed | 108 |
| Remove two branch-added WAL writer adoption tests, retaining inherited shard registration, race, and stress cases | Approved and committed | 65 |
| Remove the branch-added strict index-drop SQLLogicTest matrix, retaining the live testdrive fixture and ports | Approved and committed | 193 |
| Remove the branch-added metric sink descriptor collision fixture, preserving the relocated base tests | Approved and committed | 47 |
| Remove the branch-added query statistics result matrix | Denied: keep the active test. The inherited cardinality.slt halts before its first query | 0 |
| Remove the adapter-only restart harness test, keeping the dedicated adapter-loss integration workflow | Approved and committed. Local bootstrap passed. Scratch lacked rustc before any adapter-loss assertion ran | 87 |
| Remove the peer-declared replica and metric plan test, restoring the ten inherited builtin cluster tests unchanged | Approved and committed | 122 |
| Remove two synthetic catalog update tests for written plans and compaction bounds, preserving the four ported state-machine tests | Approved and committed | 69 |
| Remove the branch-added remote COPY cancellation and session-reuse test, retaining the base HTTP harness and cross-process COPY workflow | Approved and committed | 89 |
| Remove the branch-added selected-plan EXPLAIN restart workflow, keeping cache-disabled restart and live index-drop coverage | Approved and committed | 222 |
| Remove twelve branch-added controllerd API and observation unit tests, preserving production inventory and live workflows | Approved and committed | 573 |
| Remove three branch-added catalog creation-time read-permission tests, retaining fresh-bound DDL replay and durable read-protection coverage | Approved and committed | 1077 |
| Remove eight synthetic compute-client partition and channel tests, retaining the two inherited peek response tests | Approved and committed | 496 |
| Remove three branch-added catalog replica configuration tests for compute and storage, retaining production configuration derivation | Approved and committed | 468 |
| Remove three branch-added live-input as-of conflict tests and their private helper, preserving the table-driven selection suite | Approved and committed | 119 |
| Remove the branch-added controller-free collection metadata lifecycle fixture, preserving the ported shard alias and finalization tests | Approved and committed | 363 |
| Remove the branch-added downstream publication after MV replacement catalog test, keeping inherited SQL and testdrive replacement cases | Approved and committed | 131 |
| Remove two branch-added image adoption fallback tests, retaining the live image replacement and connection adoption scenarios | Approved and committed | 57 |
| Remove the branch-added durable catalog exact-prefix stress fixture, keeping catalog snapshot reconstruction and peer-update isolation tests | Approved and committed | 183 |
| Remove the branch-added committed-row traffic accounting test, retaining the publication measurement workflow, counters and peer-update churn test | Approved and committed | 265 |
| Remove the branch-added rejected prewarming configuration test, retaining the write guard and live deployment suites | Approved and committed | 96 |
| Remove three branch-added catalog authority and status view tests that substitute literal inputs into builtin SQL | Approved and committed | 196 |
| Remove the branch-added adapter runtime publication fixture, preserving durable inventory, SQL projections, and declaration lifecycle coverage | Approved and committed | 142 |
| Remove the branch-added replica reconstruction configuration JSON round-trip test, preserving the live controller-to-replica handoff and schema reconstruction test | Approved and committed | 26 |
| Remove the branch-added clusterd frontier publisher queue test, retaining the live frontier workflows and storage history tests | Approved and committed | 113 |
| Remove the branch-added workload label unit fixture, retaining the inherited live workload-class metrics workflow | Approved and committed | 43 |
| Remove two mocked retirement argument-validation tests, preserving CLI guards, wrong-generation protection, and live retirement coverage | Approved and committed | 46 |
| Remove branch-added query timeline windows testdrive scenario, keeping the inherited replica-less transaction and retain-history fixtures and dedicated live protection workflow | Approved and committed | 116 |
| Remove branch-added materialized-view creation-time timestamp cases, preserving inherited refresh cases and live read protection | Approved and committed | 86 |
| Remove branch-only catalog and shard diagnostic dumps from the inherited Kafka exactly-once restart workflow | Approved and committed | 52 |
| Remove branch-only Iceberg commit-overlap recovery workflow, fixtures and dedicated CI step, retaining inherited prefix-writer and fenced-writer regressions | Approved and committed | 291 |
| Remove branch-only pending-index EXPLAIN workflow, preserving inherited SQL plan tests | Approved and committed | 55 |
| Remove branch-only lagging-target replacement MV testdrive case, preserving the stronger cache-disabled restart case and inherited replacement tests | Approved and committed | 42 |
| Remove three hosted-adapter fixture self-tests and their private setup, retaining the orchestrator fixture and its integration consumers | Approved and committed | 194 |
| Remove the branch-added process address discovery parity fixture, preserving child-process discovery and adoption tests and Kubernetes DNS coverage | Approved and committed | 94 |
| Remove the branch-added controllerd adapter launch configuration fixture, retaining real hosted-adapter startup and provisioning workflows | Approved and committed | 116 |
| Remove the branch-added source/sink history publication test, keeping current-health replacement and late-predecessor coverage | Approved and committed | 89 |
| Remove the branch-only clusterd catalog argument omission matrix, retaining the required arguments and startup workflows | Approved autonomous cut and committed | 56 |
| Remove Kubernetes address discovery parity test | Keep: checks predicted addresses against generated StatefulSet DNS and Service ports | 0 |
