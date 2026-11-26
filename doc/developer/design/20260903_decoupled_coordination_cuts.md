# Decoupled coordination cuts

| Proposal | Decision | Lines actually removed |
| --- | --- | ---: |
| Remove the catalog publication measurement workflow and its CI job (`9ac0f4724f`, `fcd570ed39`) | Denied | 0 |
| Remove replica-only deferred builtin-view optimization | Approved and committed | 397 |
| Share the catalog commit retry stage for DROP OBJECTS (`84e1f4f1be`) | Approved and committed | 139 |
| Remove mzcompose fixture-wide cgroup parent injection (`03c98f59e0`) | Approved and committed | 166 |
| Replace ordinary DDL retry continuations with bounded inline attempts and SQLSTATE 40001 on definitive contention | Approved and committed | 889 |
| Reject DDL that removes a surviving selected plan’s physical import instead of reoptimizing the dependent plan | Approved and committed | 1258 |
