# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# What a new sink writes first: the relation's contents, or nothing when the
# relation is empty or the user asks for no snapshot.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_snap CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_snap;
CREATE TABLE pgsink_snap.loaded_keyed (a int PRIMARY KEY, b text);
CREATE TABLE pgsink_snap.loaded_keyless (a int NOT NULL, b text);
INSERT INTO pgsink_snap.loaded_keyed VALUES (1, 'one'), (2, 'two'), (3, 'three');
INSERT INTO pgsink_snap.loaded_keyless VALUES (1, 'one'), (2, 'two'), (3, 'three');

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

# A relation that is empty when the sink starts. The target table is created
# and the frontier moves, with nothing to write.

> CREATE TABLE snap_empty (a int NOT NULL, b text)

> CREATE SINK snap_empty_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM snap_empty
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_snap', TABLE = 'empty')
  KEY (a) NOT ENFORCED

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT (SELECT count(*) FROM pgsink_snap.empty), (SELECT mz_frontier > 0 FROM materialize.sink_progress WHERE sink_table = 'empty')
0 true

> INSERT INTO snap_empty VALUES (1, 'first')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_snap.empty
1 first

# A snapshot much larger than the chunks the sink hands to COPY, about 6 MB
# of rows against chunks of 1 MiB.

> CREATE TABLE snap_big_keyed (a int NOT NULL, b text)

> CREATE TABLE snap_big_keyless (a int NOT NULL, b text)

> INSERT INTO snap_big_keyed SELECT g, repeat('x', 100) FROM generate_series(1, 50000) AS g

> INSERT INTO snap_big_keyless SELECT g, repeat('x', 100) FROM generate_series(1, 50000) AS g

> CREATE SINK snap_big_keyed_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM snap_big_keyed
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_snap', TABLE = 'big_keyed')
  KEY (a) NOT ENFORCED

> CREATE SINK snap_big_keyless_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM snap_big_keyless
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_snap', TABLE = 'big_keyless')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'keyed', count(*), count(DISTINCT a), sum(a), min(length(b)), max(length(b)) FROM pgsink_snap.big_keyed UNION ALL SELECT 'keyless', count(*), count(DISTINCT a), sum(a), min(length(b)), max(length(b)) FROM pgsink_snap.big_keyless
keyed 50000 50000 1250025000 100 100
keyless 50000 50000 1250025000 100 100

# With a key, a change to every row at once is one window of 100,000 updates,
# and deleting them all is another of 50,000.

> UPDATE snap_big_keyed SET b = 'y'

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT count(*), count(DISTINCT a), max(length(b)) FROM pgsink_snap.big_keyed
50000 50000 1

> DELETE FROM snap_big_keyed

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT count(*) FROM pgsink_snap.big_keyed
0

# Without a key, every retracted row is looked for by its whole contents,
# with no index to help, so the cost of a window grows with the number of
# retractions times the size of the table. Against these 50,000 rows, 5,000
# retractions were measured at about 5 seconds and 50,000 at about 170, which
# is why this change is kept to 2,000.

> UPDATE snap_big_keyless SET b = 'y' WHERE a <= 2000

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT count(*), count(DISTINCT a), count(*) FILTER (WHERE b = 'y') FROM pgsink_snap.big_keyless
50000 50000 2000

> DELETE FROM snap_big_keyless WHERE a <= 2000

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT count(*), min(a) FROM pgsink_snap.big_keyless
48000 2001

# SNAPSHOT = false, for a target the user has loaded themselves. The sink
# writes only what changes after it starts. The pause lets the relation's
# contents settle into the past, since the sink starts reading a moment
# before its creation and would otherwise see the inserts as changes.

> CREATE TABLE snap_loaded (a int NOT NULL, b text)

> INSERT INTO snap_loaded VALUES (1, 'one'), (2, 'two'), (3, 'three')

> SELECT mz_unsafe.mz_sleep(5)
<null>

> CREATE SINK snap_loaded_keyed_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM snap_loaded
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_snap', TABLE = 'loaded_keyed')
  KEY (a) NOT ENFORCED
  WITH (SNAPSHOT = false)

> CREATE SINK snap_loaded_keyless_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM snap_loaded
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_snap', TABLE = 'loaded_keyless')
  WITH (SNAPSHOT = false)

> INSERT INTO snap_loaded VALUES (4, 'four')

> UPDATE snap_loaded SET b = 'uno' WHERE a = 1

> DELETE FROM snap_loaded WHERE a = 2

# The rows loaded by hand were not written a second time, and the changes to
# them found them.

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'keyed', a, b FROM pgsink_snap.loaded_keyed UNION ALL SELECT 'keyless', a, b FROM pgsink_snap.loaded_keyless
keyed 1 uno
keyed 3 three
keyed 4 four
keyless 1 uno
keyless 3 three
keyless 4 four

# A restart does not bring the snapshot back.

$ postgres-execute connection=mz_system
ALTER CLUSTER ${arg.single-replica-cluster} SET (REPLICATION FACTOR 0);
ALTER CLUSTER ${arg.single-replica-cluster} SET (REPLICATION FACTOR 1);

> INSERT INTO snap_loaded VALUES (5, 'five')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'keyed', a, b FROM pgsink_snap.loaded_keyed UNION ALL SELECT 'keyless', a, b FROM pgsink_snap.loaded_keyless
keyed 1 uno
keyed 3 three
keyed 4 four
keyed 5 five
keyless 1 uno
keyless 3 three
keyless 4 four
keyless 5 five

# A relation that can never change again: a view over constants. The sink
# writes it out and records that there is nothing more to come.

> CREATE MATERIALIZED VIEW snap_const AS SELECT * FROM (VALUES (1, 'x'), (2, 'y'), (2, 'y')) AS v (a, b)

> CREATE SINK snap_const_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM snap_const
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_snap', TABLE = 'const')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_snap.const
1 x
2 y
2 y

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT mz_frontier = 9223372036854775807 FROM materialize.sink_progress WHERE sink_table = 'const'
true

$ postgres-execute connection=mz_system
ALTER CLUSTER ${arg.single-replica-cluster} SET (REPLICATION FACTOR 0);
ALTER CLUSTER ${arg.single-replica-cluster} SET (REPLICATION FACTOR 1);

> INSERT INTO snap_loaded VALUES (6, 'six')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT (SELECT count(*) FROM pgsink_snap.loaded_keyed WHERE a = 6), (SELECT count(*) FROM pgsink_snap.const)
1 3

> SELECT s.name, h.error FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id WHERE s.name LIKE 'snap_%' AND h.status = 'stalled'
