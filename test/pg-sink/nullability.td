# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# The target table's columns are NOT NULL exactly where the relation's are.
# A column wrongly marked NOT NULL would fail the first NULL the relation
# produces, so each case checks what Materialize reports for the relation,
# then the target, then sends a NULL through every nullable column.
#
# Keys on nullable columns are covered in keys.td.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_nulls CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_nulls;
CREATE VIEW pgsink_nulls.cols AS SELECT c.relname::text AS tbl, a.attnum AS pos, a.attname::text AS col, a.attnotnull AS not_null FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'pgsink_nulls' AND a.attnum > 0 AND NOT a.attisdropped;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

# A table, where the user declares which columns are NOT NULL.

> CREATE TABLE nulls_t (a int NOT NULL, b text, c int NOT NULL, d numeric)

> INSERT INTO nulls_t VALUES (1, 'one', 10, 1.5), (2, NULL, 20, NULL)

> CREATE SINK nulls_t_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM nulls_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_nulls', TABLE = 't')
  KEY (a) NOT ENFORCED

> SELECT c.name, c.nullable FROM mz_columns c JOIN mz_tables t ON t.id = c.id WHERE t.name = 'nulls_t'
a false
b true
c false
d true

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT col, not_null FROM pgsink_nulls.cols WHERE tbl = 't'
a true
b false
c true
d false

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b, c, d::text FROM pgsink_nulls.t
1 one 10 1.5
2 <null> 20 <null>

# A nullable column of a keyed sink is set to NULL and back by updates in
# place.

> UPDATE nulls_t SET b = NULL, d = NULL WHERE a = 1

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b, c, d::text FROM pgsink_nulls.t
1 <null> 10 <null>
2 <null> 20 <null>

> UPDATE nulls_t SET b = 'two', d = 2.5 WHERE a = 2

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b, c, d::text FROM pgsink_nulls.t
1 <null> 10 <null>
2 two 20 2.5

# Views, where Materialize infers nullability. `coalesce` with a constant and
# `count` are never NULL. The inner side of an outer join and an aggregate
# over a nullable column can be.

> CREATE TABLE nulls_other (a int NOT NULL, w text NOT NULL)

> INSERT INTO nulls_other VALUES (1, 'w1')

> CREATE MATERIALIZED VIEW nulls_coalesce AS
  SELECT a, coalesce(b, 'none') AS b_or_none, b FROM nulls_t

> CREATE MATERIALIZED VIEW nulls_join AS
  SELECT l.a, r.w FROM nulls_t l LEFT JOIN nulls_other r ON l.a = r.a

> CREATE MATERIALIZED VIEW nulls_agg AS
  SELECT c, count(*) AS n, max(b) AS max_b, sum(d) AS sum_d FROM nulls_t GROUP BY c

> CREATE SINK nulls_coalesce_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM nulls_coalesce
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_nulls', TABLE = 'coalesce')

> CREATE SINK nulls_join_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM nulls_join
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_nulls', TABLE = 'joined')

> CREATE SINK nulls_agg_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM nulls_agg
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_nulls', TABLE = 'agg')

> SELECT v.name, c.name, c.nullable FROM mz_columns c JOIN mz_materialized_views v ON v.id = c.id WHERE v.name LIKE 'nulls_%'
nulls_coalesce a false
nulls_coalesce b_or_none false
nulls_coalesce b true
nulls_join a false
nulls_join w true
nulls_agg c false
nulls_agg n false
nulls_agg max_b true
nulls_agg sum_d true

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT tbl, col, not_null FROM pgsink_nulls.cols WHERE tbl IN ('coalesce', 'joined', 'agg')
coalesce a true
coalesce b_or_none true
coalesce b false
joined a true
joined w false
agg c true
agg n true
agg max_b false
agg sum_d false

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b_or_none, b FROM pgsink_nulls.coalesce
1 none <null>
2 two two

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, w FROM pgsink_nulls.joined
1 w1
2 <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT c, n, max_b, sum_d::text FROM pgsink_nulls.agg
10 1 <null> <null>
20 1 two 2.5

# The outer join's NULL is filled in and comes back.

> INSERT INTO nulls_other VALUES (2, 'w2')

> DELETE FROM nulls_other WHERE a = 1

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, w FROM pgsink_nulls.joined
1 <null>
2 w2

# A row of nothing but NULLs, several times over, in a sink without a key.

> CREATE TABLE nulls_all_src (id int, x int, y text)

> INSERT INTO nulls_all_src VALUES (1, NULL, NULL), (2, NULL, NULL), (3, NULL, NULL), (4, 4, NULL), (5, NULL, 'y')

> CREATE MATERIALIZED VIEW nulls_all AS SELECT x, y FROM nulls_all_src

> CREATE SINK nulls_all_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM nulls_all
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_nulls', TABLE = 'all_nulls')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT x, y, count(*) FROM pgsink_nulls.all_nulls GROUP BY x, y
<null> <null> 3
4 <null> 1
<null> y 1

> DELETE FROM nulls_all_src WHERE id = 2

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT x, y, count(*) FROM pgsink_nulls.all_nulls GROUP BY x, y
<null> <null> 2
4 <null> 1
<null> y 1

# A retraction of (4, NULL) must not take a row that is NULL in both columns.

> DELETE FROM nulls_all_src WHERE id = 4

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT x, y, count(*) FROM pgsink_nulls.all_nulls GROUP BY x, y
<null> <null> 2
<null> y 1

> SELECT s.name, h.error FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id WHERE s.name LIKE 'nulls_%' AND h.status = 'stalled'
