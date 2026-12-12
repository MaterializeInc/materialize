# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# A key declared NOT ENFORCED is the user's promise that the relation has one
# row per key. When the relation breaks the promise, the sink cannot keep one
# row per key in the target, and has to halt and say so. When the relation is
# put right, the sink has to carry on.
#
# The target's primary key is what catches a second row for a key that is
# already there. Two rows for a key inside one window are caught by the sink.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_kv CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_kv;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

# The second row for a key arrives after the first is in the target.

> CREATE TABLE kv_later (a int NOT NULL, b text)

> INSERT INTO kv_later VALUES (1, 'one'), (2, 'two')

> CREATE SINK kv_later_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM kv_later
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_kv', TABLE = 'later')
  KEY (a) NOT ENFORCED

$ set-from-sql var=later-id
SELECT id FROM mz_sinks WHERE name = 'kv_later_snk'

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_kv.later
1 one
2 two

> INSERT INTO kv_later VALUES (1, 'second row for key 1')

> SELECT bool_or(h.error ~ 'duplicate key value violates unique constraint "later_pkey"')
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${later-id}' AND h.status = 'stalled'
true

# The target was left as it was.

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_kv.later
1 one
2 two

> DELETE FROM kv_later WHERE b = 'second row for key 1'

> INSERT INTO kv_later VALUES (3, 'three')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_kv.later
1 one
2 two
3 three

> SELECT status, error FROM mz_internal.mz_sink_statuses WHERE id = '${later-id}'
running <null>

# Both rows for a key are there when the sink starts.

> CREATE TABLE kv_snapshot (a int NOT NULL, b text)

> INSERT INTO kv_snapshot VALUES (1, 'one'), (1, 'another one'), (2, 'two')

> CREATE SINK kv_snapshot_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM kv_snapshot
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_kv', TABLE = 'in_snapshot')
  KEY (a) NOT ENFORCED

$ set-from-sql var=snapshot-id
SELECT id FROM mz_sinks WHERE name = 'kv_snapshot_snk'

> SELECT bool_or(h.error ~ 'inconsistent with one row per key, so the sink''s key does not identify rows uniquely')
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${snapshot-id}' AND h.status = 'stalled'
true

# Nothing of the snapshot was written.

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT count(*) FROM pgsink_kv.in_snapshot
0

# What happens once this relation is put right is in
# key-violation-in-snapshot.td.
