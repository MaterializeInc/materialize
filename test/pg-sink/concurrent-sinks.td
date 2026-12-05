# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Several sinks into one database. Each writes its own target table, and they
# have nothing to do with each other, so none of them may halt because the
# others are running.
#
# All of them record their progress in `materialize.sink_progress`, inside
# the SERIALIZABLE transaction of each window. The sinks here read one
# relation, so their windows cover the same timestamps and their transactions
# overlap.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_conc CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_conc;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

> CREATE TABLE conc_t (a int NOT NULL, b text)

> INSERT INTO conc_t SELECT g, 'snapshot' FROM generate_series(1, 20000) AS g

> CREATE SINK conc_snk_1
  IN CLUSTER ${arg.single-replica-cluster}
  FROM conc_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_conc', TABLE = 't1')
  KEY (a) NOT ENFORCED

> CREATE SINK conc_snk_2
  IN CLUSTER ${arg.single-replica-cluster}
  FROM conc_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_conc', TABLE = 't2')
  KEY (a) NOT ENFORCED

> CREATE SINK conc_snk_3
  IN CLUSTER ${arg.single-replica-cluster}
  FROM conc_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_conc', TABLE = 't3')
  KEY (a) NOT ENFORCED

> CREATE SINK conc_snk_4
  IN CLUSTER ${arg.single-replica-cluster}
  FROM conc_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_conc', TABLE = 't4')
  KEY (a) NOT ENFORCED

> CREATE SINK conc_snk_5
  IN CLUSTER ${arg.single-replica-cluster}
  FROM conc_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_conc', TABLE = 't5')
  KEY (a) NOT ENFORCED

> CREATE SINK conc_snk_6
  IN CLUSTER ${arg.single-replica-cluster}
  FROM conc_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_conc', TABLE = 't6')
  KEY (a) NOT ENFORCED

> CREATE SINK conc_snk_7
  IN CLUSTER ${arg.single-replica-cluster}
  FROM conc_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_conc', TABLE = 't7')
  KEY (a) NOT ENFORCED

> CREATE SINK conc_snk_8
  IN CLUSTER ${arg.single-replica-cluster}
  FROM conc_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_conc', TABLE = 't8')
  KEY (a) NOT ENFORCED

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 1, count(*) FROM pgsink_conc.t1 UNION ALL SELECT 2, count(*) FROM pgsink_conc.t2 UNION ALL SELECT 3, count(*) FROM pgsink_conc.t3 UNION ALL SELECT 4, count(*) FROM pgsink_conc.t4 UNION ALL SELECT 5, count(*) FROM pgsink_conc.t5 UNION ALL SELECT 6, count(*) FROM pgsink_conc.t6 UNION ALL SELECT 7, count(*) FROM pgsink_conc.t7 UNION ALL SELECT 8, count(*) FROM pgsink_conc.t8
1 20000
2 20000
3 20000
4 20000
5 20000
6 20000
7 20000
8 20000

> INSERT INTO conc_t SELECT g, 'batch 1' FROM generate_series(100001, 120000) AS g

> INSERT INTO conc_t SELECT g, 'batch 2' FROM generate_series(200001, 220000) AS g

> INSERT INTO conc_t SELECT g, 'batch 3' FROM generate_series(300001, 320000) AS g

> INSERT INTO conc_t SELECT g, 'batch 4' FROM generate_series(400001, 420000) AS g

> INSERT INTO conc_t SELECT g, 'batch 5' FROM generate_series(500001, 520000) AS g

> INSERT INTO conc_t SELECT g, 'batch 6' FROM generate_series(600001, 620000) AS g

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 1, count(*) FROM pgsink_conc.t1 UNION ALL SELECT 2, count(*) FROM pgsink_conc.t2 UNION ALL SELECT 3, count(*) FROM pgsink_conc.t3 UNION ALL SELECT 4, count(*) FROM pgsink_conc.t4 UNION ALL SELECT 5, count(*) FROM pgsink_conc.t5 UNION ALL SELECT 6, count(*) FROM pgsink_conc.t6 UNION ALL SELECT 7, count(*) FROM pgsink_conc.t7 UNION ALL SELECT 8, count(*) FROM pgsink_conc.t8
1 140000
2 140000
3 140000
4 140000
5 140000
6 140000
7 140000
8 140000

# No sink halted on the way.

> SELECT s.name, h.error, count(*) FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id WHERE s.name LIKE 'conc_%' AND h.status = 'stalled' GROUP BY s.name, h.error
