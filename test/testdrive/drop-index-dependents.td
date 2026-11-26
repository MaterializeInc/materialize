# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Check written-plan dependencies across clusters. Also inspect the running
# reader on the single-replica cluster: a rewritten recovery plan alone would
# not prove that the replica released its original import.
#
# test/sqllogictest/drop_index_dependents.slt covers the error messages.

$ set-arg-default single-replica-cluster=quickstart

> SET cluster = ${arg.single-replica-cluster}

$ set orphaned-dataflows
SELECT count(*) FROM mz_internal.mz_compute_dependencies WHERE (object_id LIKE 'u%' AND object_id NOT IN (SELECT global_id FROM mz_internal.mz_object_global_ids)) OR (dependency_id LIKE 'u%' AND dependency_id NOT IN (SELECT global_id FROM mz_internal.mz_object_global_ids))

> CREATE TABLE t (a int, b int)
> INSERT INTO t VALUES (1, 10), (2, 20)

# A materialized view that reads from the index blocks the drop until it is
# dropped by hand.
> CREATE INDEX t_idx ON t (a)
> SELECT EXISTS (
    SELECT 1 FROM mz_internal.mz_frontiers f
    JOIN mz_internal.mz_object_global_ids g ON g.global_id = f.object_id
    JOIN mz_indexes i ON i.id = g.id
    WHERE i.name = 't_idx' AND f.read_frontier IS NOT NULL
  )
true

> CREATE MATERIALIZED VIEW mv AS SELECT a, b FROM t WHERE a > 0

# Capture the producer ID while it is in the catalog so the check also works
# after a successful drop.
$ set-from-sql var=producer-id
SELECT g.global_id FROM mz_indexes i JOIN mz_internal.mz_object_global_ids g USING (id) WHERE i.name = 't_idx'

$ set runtime-imports
SELECT count(*) FROM mz_introspection.mz_compute_import_frontiers WHERE import_id = '${producer-id}' AND time > 0

> ${runtime-imports}
1

! DROP INDEX t_idx
contains:cannot drop index "materialize.public.t_idx": still depended upon by materialized view "materialize.public.mv"

! DROP INDEX t_idx CASCADE
contains:cannot drop index "materialize.public.t_idx": still depended upon by materialized view "materialize.public.mv"

> ${orphaned-dataflows}
0

> ${runtime-imports}
1

> DROP MATERIALIZED VIEW mv
> DROP INDEX t_idx

> ${runtime-imports}
0

> ${orphaned-dataflows}
0

# Sibling indexes are dropped newest first.
> CREATE INDEX t_idx ON t (a)
> CREATE INDEX t_idx2 ON t (b)

! DROP INDEX t_idx
contains:cannot drop index "materialize.public.t_idx": still depended upon by index "materialize.public.t_idx2"

> DROP INDEX t_idx2
> DROP INDEX t_idx

> ${orphaned-dataflows}
0

# CASCADE drops of the relation, its schema, or its cluster take the readers
# along.
> CREATE CLUSTER drop_idx_c SIZE 'scale=1,workers=1'
> CREATE SCHEMA drop_idx_s
> CREATE TABLE drop_idx_s.t (a int)
> CREATE INDEX drop_idx_s_t_idx IN CLUSTER drop_idx_c ON drop_idx_s.t (a)
> CREATE MATERIALIZED VIEW drop_idx_s.mv IN CLUSTER drop_idx_c AS SELECT a FROM drop_idx_s.t WHERE a > 0
> DROP SCHEMA drop_idx_s CASCADE

> ${orphaned-dataflows}
0

> CREATE INDEX c_idx IN CLUSTER drop_idx_c ON t (a)
> CREATE MATERIALIZED VIEW c_mv IN CLUSTER drop_idx_c AS SELECT a FROM t WHERE a > 0
> DROP CLUSTER drop_idx_c CASCADE

> ${orphaned-dataflows}
0

> CREATE TABLE t2 (a int)
> CREATE INDEX t2_idx ON t2 (a)
> CREATE MATERIALIZED VIEW mv2 AS SELECT a FROM t2 WHERE a > 0
> DROP TABLE t2 CASCADE

> ${orphaned-dataflows}
0

> DROP TABLE t
