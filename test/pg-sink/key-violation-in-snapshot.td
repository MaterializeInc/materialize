# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# A relation that holds two rows for a NOT ENFORCED key when the sink is
# created. The sink halts, as key-violation.td shows. Once the relation is put
# right the sink has to carry on, as it does when the second row arrives
# later.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_kvs CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_kvs;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

# Both rows for a key are there when the sink starts.

> CREATE TABLE kv_snapshot (a int NOT NULL, b text)

> INSERT INTO kv_snapshot VALUES (1, 'one'), (1, 'another one'), (2, 'two')

> CREATE SINK kv_snapshot_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM kv_snapshot
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_kvs', TABLE = 'in_snapshot')
  KEY (a) NOT ENFORCED

$ set-from-sql var=snapshot-id
SELECT id FROM mz_sinks WHERE name = 'kv_snapshot_snk'

> SELECT bool_or(h.error ~ 'inconsistent with one row per key, so the sink''s key does not identify rows uniquely')
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${snapshot-id}' AND h.status = 'stalled'
true

> DELETE FROM kv_snapshot WHERE b = 'another one'

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_kvs.in_snapshot
1 one
2 two

> SELECT status, error FROM mz_internal.mz_sink_statuses WHERE id = '${snapshot-id}'
running <null>
