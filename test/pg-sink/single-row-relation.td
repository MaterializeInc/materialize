# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Relations that hold at most one row: an aggregate over a whole relation,
# and a single constant row. Materialize knows such a relation is unique on
# no columns at all, an empty key. A sink that names no key falls back to the
# relation's own, and has to cope with there being no column in it.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_single CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_single;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

> CREATE TABLE single_t (a int NOT NULL)

> INSERT INTO single_t VALUES (1), (2), (3)

> CREATE MATERIALIZED VIEW single_total AS SELECT count(*) AS total, sum(a) AS sum_a FROM single_t

> CREATE MATERIALIZED VIEW single_const AS SELECT 1 AS a, 'x' AS b

> CREATE SINK single_total_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM single_total
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_single', TABLE = 'total')

> CREATE SINK single_const_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM single_const
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_single', TABLE = 'const')

# Each sink either commits its snapshot or halts. This lists both with the
# error they halted on, and fails if either did.

> SELECT s.name, coalesce((SELECT max(h.error) FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = s.id AND h.status = 'stalled'), 'ok')
  FROM mz_sinks s
  WHERE s.name LIKE 'single_%'
    AND (
      EXISTS (SELECT 1 FROM mz_internal.mz_sink_statistics st WHERE st.id = s.id AND st.messages_committed > 0)
      OR EXISTS (SELECT 1 FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = s.id AND h.status = 'stalled')
    )
single_total_snk ok
single_const_snk ok

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT total, sum_a FROM pgsink_single.total
3 6

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_single.const
1 x

# The one row changes in place.

> INSERT INTO single_t VALUES (4)

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT total, sum_a FROM pgsink_single.total
4 10

> DELETE FROM single_t

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT total, sum_a FROM pgsink_single.total
0 <null>
