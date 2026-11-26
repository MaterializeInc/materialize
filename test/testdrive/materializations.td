# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

$ set-arg-default default-replica-size=scale=1,workers=1
$ set-arg-default single-replica-cluster=quickstart

# Test creating and dropping various views and sources that depend upon
# on another, and indices on those views and sources.

$ set schema={
    "type": "record",
    "name": "row",
    "fields": [
      {"name": "a", "type": "long"},
      {"name": "b", "type": "long"}
    ]
  }

$ kafka-create-topic topic=data

> CREATE CONNECTION kafka_conn
  TO KAFKA (BROKER '${testdrive.kafka-addr}', SECURITY PROTOCOL PLAINTEXT);

> CREATE CONNECTION IF NOT EXISTS csr_conn TO CONFLUENT SCHEMA REGISTRY (
    URL '${testdrive.schema-registry-url}'
  );

> BEGIN
> CREATE SOURCE data
  IN CLUSTER ${arg.single-replica-cluster}
  FROM KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-data-${testdrive.seed}')

> CREATE TABLE data_tbl FROM SOURCE data (REFERENCE "testdrive-data-${testdrive.seed}")
  FORMAT AVRO USING SCHEMA '${schema}'
> COMMIT

> SELECT * FROM data_tbl

> CREATE VIEW data_view as SELECT * from data_tbl

> SELECT * FROM data_view

> CREATE MATERIALIZED VIEW test1 AS
  SELECT b, sum(a) FROM data_tbl GROUP BY b

> SHOW VIEWS
name       comment
------------------
data_view  ""

> SHOW MATERIALIZED VIEWS
name    cluster     comment
---------------------------
test1   quickstart  ""

> SELECT * FROM test1
b  sum
------

$ kafka-ingest format=avro topic=data schema=${schema} timestamp=1
{"a": 1, "b": 1}
{"a": 2, "b": 1}
{"a": 3, "b": 1}
{"a": 1, "b": 2}

> SELECT * FROM test1
b  sum
------
1  6
2  1

> SHOW COLUMNS FROM test1
name nullable type     comment
------------------------------
b     false   bigint   ""
sum   false   numeric  ""

> SHOW VIEWS LIKE '%data%'
data_view  ""

> SHOW CREATE MATERIALIZED VIEW test1
name                      create_sql
-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
materialize.public.test1  "CREATE MATERIALIZED VIEW materialize.public.test1\n    IN CLUSTER quickstart\n    WITH (REFRESH = ON COMMIT)\n    AS SELECT b, pg_catalog.sum(a) FROM materialize.public.data_tbl GROUP BY b;"

# Materialized view can be built on a not-materialized view.
> CREATE MATERIALIZED VIEW test2 AS
  SELECT b, 1 + sum(a + 1) FROM data_view GROUP BY b

> SELECT * FROM test2
b  ?column?
-----------
1  10
2  3

# Materialize data_view.
> CREATE DEFAULT INDEX ON data_view

> SELECT * FROM data_view
a  b
----
1  1
2  1
3  1
1  2

> CREATE VIEW test3 AS
  SELECT b, min(a) FROM data_view GROUP BY b

> SELECT * FROM test3
b  min
------
1  1
2  1

# Wait until the producer index is readable so the dependent can import it.
> SELECT EXISTS (
    SELECT 1
    FROM mz_internal.mz_frontiers AS f
    JOIN mz_internal.mz_object_global_ids AS g ON g.global_id = f.object_id
    JOIN mz_catalog.mz_indexes AS i ON i.id = g.id
    WHERE i.name = 'data_view_primary_idx' AND f.read_frontier IS NOT NULL
  )
true

> CREATE MATERIALIZED VIEW test4 AS
  SELECT b, max(a) FROM data_view GROUP BY b

> SELECT * FROM test4
b  max
------
1  3
2  1

# Wait for the dependent's runtime import to advance beyond its initial frontier.
# A catalog dependency alone does not establish that the import is running.
# Inspect the same replica as the final arrangement assertion.
> SET cluster_replica = r1

> SELECT EXISTS (
    SELECT 1
    FROM mz_introspection.mz_compute_import_frontiers AS f
    JOIN mz_internal.mz_object_global_ids AS eg ON eg.global_id = f.export_id
    JOIN mz_catalog.mz_objects AS e ON e.id = eg.id
    JOIN mz_internal.mz_object_global_ids AS ig ON ig.global_id = f.import_id
    JOIN mz_catalog.mz_indexes AS i ON i.id = ig.id
    WHERE e.name = 'test4' AND i.name = 'data_view_primary_idx' AND f.time > 0
  )
true

> RESET cluster_replica

! DROP INDEX data_view_primary_idx
contains:cannot drop index "materialize.public.data_view_primary_idx": still depended upon by materialized view "materialize.public.test4"

# Rebuild the reader without the index.
> DROP MATERIALIZED VIEW test4
> DROP INDEX data_view_primary_idx
> CREATE MATERIALIZED VIEW test4 AS
  SELECT b, max(a) FROM data_view GROUP BY b

> SELECT * FROM test4
b  max
------
1  3
2  1

> SELECT * FROM test4 where b = 2
b  max
------
2  1

> SELECT * from data_view
a  b
----
1  1
2  1
3  1
1  2

# Cannot create sink from unmaterialized view.
! CREATE SINK not_mat_sink2
  IN CLUSTER ${arg.single-replica-cluster}
  FROM data_view
  INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-data-view2-sink-${testdrive.seed}')
  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
  ENVELOPE DEBEZIUM
contains:view data_view cannot be exported as a sink

# Can create indexed view from unmaterialized view.
> CREATE VIEW test5 AS
  SELECT b, max(a) AS c FROM data_view GROUP BY b
> CREATE DEFAULT INDEX ON test5

# or from an indexed unmaterialized view
! CREATE SINK not_mat_sink2
  IN CLUSTER ${arg.single-replica-cluster}
  FROM test5
  INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-data-view2-sink-${testdrive.seed}')
  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
  ENVELOPE DEBEZIUM
contains:view test5 cannot be exported as a sink

$ set-regex match=(\s\(u\d+\)) replacement=

? EXPLAIN OPTIMIZED PLAN AS VERBOSE TEXT FOR SELECT * FROM test5;
Explained Query (fast path):
  ReadIndex on=materialize.public.test5 test5_primary_idx=[*** full scan ***]

Used Indexes:
  - materialize.public.test5_primary_idx (*** full scan ***)

Target cluster: quickstart

> SELECT * FROM test5
b  c
------
1  3
2  1

> SELECT c+b from test5
4
3

> CREATE INDEX idx1 ON test5(c)

! SELECT * FROM idx1
contains:index materialize.public.idx1 cannot be depended upon

# If there exists a second primary index, dropping one primary index will not
# unmaterialize the view. idx1 reads from test5_primary_idx, so it is dropped
# first and recreated once test5_primary_idx is gone.
> DROP INDEX idx1

> DROP INDEX test5_primary_idx

> CREATE INDEX idx1 ON test5(c)

? EXPLAIN OPTIMIZED PLAN AS VERBOSE TEXT FOR SELECT * FROM test5
Explained Query (fast path):
  Project (#1, #0)
    ReadIndex on=materialize.public.test5 idx1=[*** full scan ***]

Used Indexes:
  - materialize.public.idx1 (*** full scan ***)

Target cluster: quickstart

> SELECT * from test5
b  c
------
1  3
2  1

> SELECT c-b from test5
2
-1

# Unmaterialize test5.
> DROP INDEX idx1

# Still works.
> SELECT * from test5
b  c
------
1  3
2  1

# Test that materialized views can be even if it requires multiple layers of
# recursing through the AST to find a source.
> CREATE MATERIALIZED VIEW test6 AS SELECT (-c + 2*b) AS d FROM test5

> SELECT * from test6
d
----
-1
3

# Dependencies are still queryable after creating a dependent
# materialized view.
> SELECT * from test5
b  c
------
1  3
2  1

> SELECT * from data_view
a  b
----
1  1
2  1
3  1
1  2

# Rematerialize data_view creating an index on it.
> CREATE INDEX data_view_idx on data_view(a)

> SELECT * from data_view
a b
---
1 1
2 1
3 1
1 2

# Existing materialized dependencies can be selected from as normal.
> SELECT * from test6
d
----
-1
3

# Dependencies can be selected from again if they do not depend on any other raw
# source.
> SELECT * from test5
b  c
------
1  3
2  1

# Wait until the producer index is readable so the dependent can import it.
> SELECT EXISTS (
    SELECT 1
    FROM mz_internal.mz_frontiers AS f
    JOIN mz_internal.mz_object_global_ids AS g ON g.global_id = f.object_id
    JOIN mz_catalog.mz_indexes AS i ON i.id = g.id
    WHERE i.name = 'data_view_idx' AND f.read_frontier IS NOT NULL
  )
true

# Create a suboptimal second index on the same column in data_view.
> CREATE INDEX data_view_idx2 on data_view(a)

> SELECT * from data_view
a b
---
1 1
2 1
3 1
1 2

> SELECT * from test6
d
----
-1
3

> SELECT * from test5
b  c
------
1  3
2  1

# A trace alias releases its unused import wrapper. Observe its export and
# completed wrapper, as in mz_compute_error_counts, rather than waiting for
# an import frontier that disappears on completion. Inspect the final replica.
> SET cluster_replica = r1

> SELECT EXISTS (
    SELECT 1
    FROM mz_internal.mz_compute_dependencies AS d
    JOIN mz_introspection.mz_compute_exports AS x ON x.export_id = d.object_id
    JOIN mz_internal.mz_object_global_ids AS eg ON eg.global_id = d.object_id
    JOIN mz_catalog.mz_indexes AS e ON e.id = eg.id
    JOIN mz_internal.mz_object_global_ids AS ig ON ig.global_id = d.dependency_id
    JOIN mz_catalog.mz_indexes AS i ON i.id = ig.id
    WHERE e.name = 'data_view_idx2' AND i.name = 'data_view_idx'
      AND NOT EXISTS (
        SELECT 1 FROM mz_introspection.mz_dataflows WHERE id = x.dataflow_id
      )
  )
true

> RESET cluster_replica

# Even with its wrapper gone, the duplicate still reads the original trace.
! DROP INDEX data_view_idx
contains:cannot drop index "materialize.public.data_view_idx": still depended upon by index "materialize.public.data_view_idx2"

> DROP INDEX data_view_idx2

> SELECT * from data_view
a b
---
1 1
2 1
3 1
1 2

> SELECT * from test6
d
----
-1
3

> SELECT * from test5
b  c
------
1  3
2  1

# Materialized sources tests

$ kafka-create-topic topic=mat

> BEGIN
> CREATE SOURCE mat_data
  IN CLUSTER ${arg.single-replica-cluster}
  FROM KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-mat-${testdrive.seed}')

> CREATE TABLE mat_data_tbl FROM SOURCE mat_data (REFERENCE "testdrive-mat-${testdrive.seed}")
  FORMAT AVRO USING SCHEMA '${schema}'
> COMMIT

> CREATE DEFAULT INDEX ON mat_data

> SELECT * from mat_data_tbl

$ kafka-ingest format=avro topic=mat schema=${schema} timestamp=1
{"a": -1, "b": 0}
{"a": -1, "b": 1}
{"a": 3, "b": 4}
{"a": 1, "b": 2}

> SELECT * from mat_data_tbl
a  b
----
-1 0
-1 1
3  4
1  2

> SHOW SOURCES
name              type    cluster                          comment
-------------------------------------------------------------------
data              kafka     ${arg.single-replica-cluster}  ""
mat_data          kafka     ${arg.single-replica-cluster}  ""

# If there exists another index, dropping the primary index will not #
# unmaterialize the source. This also tests creating a default index when the
# default index name is already taken.

> CREATE DEFAULT INDEX ON mat_data

# mat_data_primary_idx1 reads from mat_data_primary_idx, so it is the one
# dropped here.
> DROP INDEX mat_data_primary_idx1

> SELECT a+b from mat_data_tbl
-1
0
7
3

# Can create both materialized and unmaterialized views from materialized
# source.
> CREATE MATERIALIZED VIEW test7 as SELECT count(*) from mat_data_tbl

> SELECT * from test7
count
-----
4

> CREATE VIEW test8 as SELECT -b as c, -a as d from mat_data_tbl

> SELECT * from test8
c  d
-----
0  1
-1 1
-4 -3
-2 -1

# Unmaterialize source.
> DROP INDEX mat_data_primary_idx

# Still works.
> SELECT * from mat_data_tbl
a  b
----
-1 0
-1 1
3  4
1  2

> SELECT * from test7
count
-----
4

> SELECT * from test8
c  d
-----
0  1
-1 1
-4 -3
-2 -1

$ kafka-ingest format=avro topic=mat schema=${schema} timestamp=2
{"a": -3, "b": 0}
{"a": -1, "b": 0}
{"a": 0, "b": 4}
{"a": 1, "b": 2}

# Rematerialize source.
> CREATE INDEX mat_data_idx3 on mat_data_tbl(b)

> SELECT * from mat_data_tbl
a  b
----
-1 0
-1 1
3  4
1  2
-3 0
-1 0
0  4
1  2

> SELECT * from test7
count
-----
8

> SELECT * from test8
c    d
------
0    1
-1   1
-4  -3
-2  -1
0    3
0    1
-4   0
-2  -1

# Check arrangements, seeing new arrangements can mean a significant increase
# in memory consumptions and should be understood before adapting the values.
# Live MVs also need their export identities: their internal build IDs are transient.
> SET cluster_replica = r1



> SELECT mdod.dataflow_name, mdod.name
  FROM mz_introspection.mz_arrangement_sharing mash
  JOIN mz_introspection.mz_dataflow_operator_dataflows mdod ON mash.operator_id = mdod.id
  WHERE EXISTS (
    SELECT 1 FROM mz_introspection.mz_compute_exports e
    WHERE e.dataflow_id = mdod.dataflow_id AND e.export_id LIKE 'u%'
  ) OR EXISTS (
    SELECT 1 FROM mz_introspection.mz_dataflow_global_ids g
    WHERE g.id = mdod.dataflow_id AND g.global_id LIKE 'u%'
  )
"Dataflow: materialize.public.test4" "ArrangeMonotonic [val: empty]"
"Dataflow: materialize.public.test4" "ReduceMonotonic"
"Dataflow: materialize.public.test6" "ArrangeMonotonic [val: empty]"
"Dataflow: materialize.public.test6" "ReduceMonotonic"
"Dataflow: materialize.public.data_view_idx" "ArrangeBy[[Column(0, \"a\")]]"
"Dataflow: materialize.public.data_view_idx" "ArrangeBy[[Column(0, \"a\")]]-errors"
"Dataflow: materialize.public.mat_data_idx3" "ArrangeBy[[Column(1, \"b\")]]"
"Dataflow: materialize.public.mat_data_idx3" "ArrangeBy[[Column(1, \"b\")]]-errors"
"Dataflow: materialize.public.test1" AccumulableErrorCheck
"Dataflow: materialize.public.test1" "ArrangeAccumulable [val: empty]"
"Dataflow: materialize.public.test1" ReduceAccumulable
"Dataflow: materialize.public.test2" AccumulableErrorCheck
"Dataflow: materialize.public.test2" "ArrangeAccumulable [val: empty]"
"Dataflow: materialize.public.test2" ReduceAccumulable
"Dataflow: materialize.public.test7" AccumulableErrorCheck
"Dataflow: materialize.public.test7" "ArrangeAccumulable [val: empty]"
"Dataflow: materialize.public.test7" ReduceAccumulable
"Dataflow: materialize.public.test1" "Arrange errors"
"Dataflow: materialize.public.test1" "Distinct errors"
"Dataflow: materialize.public.test2" "Arrange errors"
"Dataflow: materialize.public.test2" "Distinct errors"
"Dataflow: materialize.public.test4" "Arrange errors"
"Dataflow: materialize.public.test4" "Distinct errors"
"Dataflow: materialize.public.test6" "Arrange errors"
"Dataflow: materialize.public.test6" "Distinct errors"
"Dataflow: materialize.public.test7" "Arrange bundle err"
"Dataflow: materialize.public.test7" "Arrange errors"
"Dataflow: materialize.public.test7" "Distinct errors"
"Dataflow: materialize.public.test7" "Distinct errors[[]]"
