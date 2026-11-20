# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Somebody other than the sink changes the target table or the progress
# table. Where the sink can no longer apply what Materialize holds, it has to
# halt and say why. It must not guess, and it must pick up by itself once the
# target is put right.
#
# One relation feeds a sink with a key and a sink without one, so each step
# also shows that the other sink is unaffected.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_oob CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_oob;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

> CREATE TABLE oob_t (a int NOT NULL, b text)

> INSERT INTO oob_t VALUES (1, 'one'), (2, 'two'), (3, 'three'), (4, 'four'), (5, 'five')

> CREATE SINK oob_keyed_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM oob_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_oob', TABLE = 'keyed')
  KEY (a) NOT ENFORCED

> CREATE SINK oob_keyless_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM oob_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_oob', TABLE = 'keyless')

$ set-from-sql var=keyed-id
SELECT id FROM mz_sinks WHERE name = 'oob_keyed_snk'

$ set-from-sql var=keyless-id
SELECT id FROM mz_sinks WHERE name = 'oob_keyless_snk'

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'keyed', a, b FROM pgsink_oob.keyed UNION ALL SELECT 'keyless', a, b FROM pgsink_oob.keyless
keyed 1 one
keyed 2 two
keyed 3 three
keyed 4 four
keyed 5 five
keyless 1 one
keyless 2 two
keyless 3 three
keyless 4 four
keyless 5 five

# A sink with a key owns the columns of its rows. A value changed behind its
# back is overwritten by the next update of that key.

$ postgres-execute connection=postgres://postgres:postgres@postgres
UPDATE pgsink_oob.keyed SET b = 'tampered' WHERE a = 1;

> UPDATE oob_t SET b = 'one v2' WHERE a = 1

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_oob.keyed WHERE a = 1
1 "one v2"

# A row that is gone cannot be updated. The sink expected to update one row
# and found none.

$ postgres-execute connection=postgres://postgres:postgres@postgres
DELETE FROM pgsink_oob.keyed WHERE a = 2;

> UPDATE oob_t SET b = 'two v2' WHERE a = 2

> SELECT bool_or(h.error ~ 'expected to delete 0 rows and update 1, but deleted 0 and updated 0, so the target table has diverged')
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${keyed-id}' AND h.status = 'stalled'
true

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_oob.keyless WHERE a = 2
2 "two v2"

# Putting a row back for the key lets the halted window through.

$ postgres-execute connection=postgres://postgres:postgres@postgres
INSERT INTO pgsink_oob.keyed VALUES (2, 'restored by hand');

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_oob.keyed WHERE a = 2
2 "two v2"

# Nor can a row that is gone be deleted.

$ postgres-execute connection=postgres://postgres:postgres@postgres
DELETE FROM pgsink_oob.keyed WHERE a = 3;

> DELETE FROM oob_t WHERE a = 3

> SELECT bool_or(h.error ~ 'expected to delete 1 rows and update 0, but deleted 0 and updated 0, so the target table has diverged')
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${keyed-id}' AND h.status = 'stalled'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
INSERT INTO pgsink_oob.keyed VALUES (3, 'restored by hand');

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_oob.keyed
1 "one v2"
2 "two v2"
4 four
5 five

# A key somebody else inserted collides with the sink's insert of that key.

$ postgres-execute connection=postgres://postgres:postgres@postgres
INSERT INTO pgsink_oob.keyed VALUES (10, 'theirs');

> INSERT INTO oob_t VALUES (10, 'ten')

> SELECT bool_or(h.error ~ 'duplicate key value violates unique constraint "keyed_pkey"')
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${keyed-id}' AND h.status = 'stalled'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
DELETE FROM pgsink_oob.keyed WHERE a = 10;

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_oob.keyed WHERE a = 10
10 ten

# A sink without a key finds a row to retract by its whole contents, so a
# changed row is a missing row.

$ postgres-execute connection=postgres://postgres:postgres@postgres
UPDATE pgsink_oob.keyless SET b = 'tampered' WHERE a = 4;

> DELETE FROM oob_t WHERE a = 4

> SELECT bool_or(h.error ~ 'retracted 1 rows but found 0 to delete, so the target table is missing rows')
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${keyless-id}' AND h.status = 'stalled'
true

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT count(*) FROM pgsink_oob.keyed WHERE a = 4
0

$ postgres-execute connection=postgres://postgres:postgres@postgres
UPDATE pgsink_oob.keyless SET b = 'four' WHERE a = 4;

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_oob.keyless
1 "one v2"
2 "two v2"
5 five
10 ten

# Rows it never wrote are not the keyless sink's to remove. A row nobody
# retracts stays, and of two copies of a row one is removed per retraction.

$ postgres-execute connection=postgres://postgres:postgres@postgres
INSERT INTO pgsink_oob.keyless VALUES (99, 'theirs'), (5, 'five');

> DELETE FROM oob_t WHERE a = 5

> INSERT INTO oob_t VALUES (6, 'six')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_oob.keyless
1 "one v2"
2 "two v2"
5 five
6 six
10 ten
99 theirs

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_oob.keyed
1 "one v2"
2 "two v2"
6 six
10 ten

# A progress row claimed by somebody else fences the running sink off. Its
# restart claims the row again and carries on, with nothing lost or repeated.

$ postgres-execute connection=postgres://postgres:postgres@postgres
UPDATE materialize.sink_progress SET epoch = epoch + 100;

> INSERT INTO oob_t VALUES (7, 'seven')

> SELECT s.name, bool_or(h.error ~ 'fenced off by a newer incarnation of the sink')
  FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id
  WHERE s.name LIKE 'oob_%' AND h.status = 'stalled'
  GROUP BY s.name
oob_keyed_snk true
oob_keyless_snk true

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'keyed', count(*) FROM pgsink_oob.keyed WHERE a = 7 UNION ALL SELECT 'keyless', count(*) FROM pgsink_oob.keyless WHERE a = 7
keyed 1
keyless 1

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT sink_table, epoch > 100 FROM materialize.sink_progress
keyed true
keyless true

# A frontier no sink writes is refused. While the sinks are down, the keyed
# sink's frontier is made negative, and put back afterwards.

$ postgres-execute connection=mz_system
ALTER CLUSTER ${arg.single-replica-cluster} SET (REPLICATION FACTOR 0);

$ postgres-execute connection=postgres://postgres:postgres@postgres
CREATE TABLE pgsink_oob.saved AS SELECT sink_id, mz_frontier FROM materialize.sink_progress;
UPDATE materialize.sink_progress SET mz_frontier = -5 WHERE sink_id = '${keyed-id}';

$ postgres-execute connection=mz_system
ALTER CLUSTER ${arg.single-replica-cluster} SET (REPLICATION FACTOR 1);

> SELECT bool_or(h.error ~ 'sink_progress.mz_frontier is negative')
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${keyed-id}' AND h.status = 'stalled'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
UPDATE materialize.sink_progress p SET mz_frontier = s.mz_frontier FROM pgsink_oob.saved s WHERE s.sink_id = p.sink_id AND p.sink_id = '${keyed-id}';

> INSERT INTO oob_t VALUES (8, 'eight')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'keyed', count(*) FROM pgsink_oob.keyed WHERE a = 8 UNION ALL SELECT 'keyless', count(*) FROM pgsink_oob.keyless WHERE a = 8
keyed 1
keyless 1

# A progress row that is gone means the sink no longer knows what the target
# holds. It comes back at the beginning, behind what Materialize knows was
# committed, and the sink refuses to continue. The same goes for the whole
# `materialize` schema.

$ postgres-execute connection=mz_system
ALTER CLUSTER ${arg.single-replica-cluster} SET (REPLICATION FACTOR 0);

$ postgres-execute connection=postgres://postgres:postgres@postgres
DELETE FROM materialize.sink_progress WHERE sink_id = '${keyless-id}';

$ postgres-execute connection=mz_system
ALTER CLUSTER ${arg.single-replica-cluster} SET (REPLICATION FACTOR 1);

> SELECT bool_or(h.error ~ 'is behind its progress shard')
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${keyless-id}' AND h.status = 'stalled'
true

> SELECT status FROM mz_internal.mz_sink_statuses WHERE name = 'oob_keyed_snk'
running

$ postgres-execute connection=mz_system
ALTER CLUSTER ${arg.single-replica-cluster} SET (REPLICATION FACTOR 0);

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA materialize CASCADE;

$ postgres-execute connection=mz_system
ALTER CLUSTER ${arg.single-replica-cluster} SET (REPLICATION FACTOR 1);

> SELECT bool_or(h.error ~ 'is behind its progress shard')
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${keyed-id}' AND h.status = 'stalled'
true

# Neither sink wrote anything after losing its progress row.

> INSERT INTO oob_t VALUES (9, 'nine')

> SELECT name, status FROM mz_internal.mz_sink_statuses WHERE name LIKE 'oob_%'
oob_keyed_snk stalled
oob_keyless_snk stalled

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'keyed', count(*) FROM pgsink_oob.keyed WHERE a = 9 UNION ALL SELECT 'keyless', count(*) FROM pgsink_oob.keyless WHERE a = 9
keyed 0
keyless 0
