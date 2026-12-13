# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# A sink without a key treats its relation as a multiset. The target holds as
# many copies of a row as the relation does, and a retraction removes exactly
# as many copies as were retracted.
#
# Two identical rows of a table cannot be told apart by a DELETE, so the sunk
# relation is a view that projects away an id.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP PUBLICATION IF EXISTS pgsink_all_tables;
DROP SCHEMA IF EXISTS pgsink_keyless CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_keyless;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

> CREATE TABLE keyless_src (id int, v text, qty int)

> INSERT INTO keyless_src SELECT g, 'dup', 1 FROM generate_series(1, 1000) AS g

> INSERT INTO keyless_src VALUES (2000, 'other', NULL), (2001, NULL, NULL), (2002, NULL, NULL), (2003, NULL, NULL)

> CREATE MATERIALIZED VIEW keyless_mv AS SELECT v, qty FROM keyless_src

> CREATE SINK keyless_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM keyless_mv
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_keyless', TABLE = 'target')

# The snapshot holds one row with a multiplicity of 1,000, which arrives as
# 1,000 rows.

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT v, qty, count(*) FROM pgsink_keyless.target GROUP BY v, qty
dup 1 1000
other <null> 1
<null> <null> 3

# The target has no index, and nothing but the target is created.

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT count(*) FROM pg_index WHERE indrelid = 'pgsink_keyless.target'::regclass
0

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT tablename::text FROM pg_tables WHERE schemaname = 'pgsink_keyless'
target

# A table without a primary key has no replica identity, and PostgreSQL
# refuses to delete from such a table once a publication covers it. The sink
# gives its target the full row as replica identity up front, whether or not
# a publication exists yet.

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT relreplident::text FROM pg_class WHERE oid = 'pgsink_keyless.target'::regclass
f

# Retracting some copies leaves the rest.

> DELETE FROM keyless_src WHERE id <= 400

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT v, qty, count(*) FROM pgsink_keyless.target GROUP BY v, qty
dup 1 600
other <null> 1
<null> <null> 3

# A row of nothing but NULLs is matched by its retraction, one copy at a
# time.

> DELETE FROM keyless_src WHERE id = 2001

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT v, qty, count(*) FROM pgsink_keyless.target GROUP BY v, qty
dup 1 600
other <null> 1
<null> <null> 2

# Changing one of many identical rows removes one copy and adds the new row.

> UPDATE keyless_src SET v = 'changed' WHERE id = 401

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT v, qty, count(*) FROM pgsink_keyless.target GROUP BY v, qty
changed 1 1
dup 1 599
other <null> 1
<null> <null> 2

# Changing a row into a copy of existing ones adds to their count.

> UPDATE keyless_src SET v = 'dup', qty = 1 WHERE id IN (401, 2000)

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT v, qty, count(*) FROM pgsink_keyless.target GROUP BY v, qty
dup 1 601
<null> <null> 2

# One statement that retracts some copies of a row and inserts others.

> UPDATE keyless_src SET v = CASE WHEN id <= 500 THEN NULL ELSE 'dup' END, qty = CASE WHEN id <= 500 THEN NULL ELSE 1 END WHERE id BETWEEN 401 AND 2003

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT v, qty, count(*) FROM pgsink_keyless.target GROUP BY v, qty
dup 1 503
<null> <null> 100

# Every copy retracted, and the row inserted again.

> DELETE FROM keyless_src

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT count(*) FROM pgsink_keyless.target
0

> INSERT INTO keyless_src VALUES (1, 'dup', 1), (2, 'dup', 1), (3, 'dup', 1)

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT v, qty, count(*) FROM pgsink_keyless.target GROUP BY v, qty
dup 1 3

# A publication created after the target exists covers it, and deletes still
# work.

$ postgres-execute connection=postgres://postgres:postgres@postgres
CREATE PUBLICATION pgsink_all_tables FOR ALL TABLES;

> DELETE FROM keyless_src WHERE id = 1

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT v, qty, count(*) FROM pgsink_keyless.target GROUP BY v, qty
dup 1 2

> SELECT h.status, h.error FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id WHERE s.name = 'keyless_snk' AND h.status = 'stalled'

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP PUBLICATION IF EXISTS pgsink_all_tables;
