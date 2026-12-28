# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

#
# A definite error ends ingestion of a table, so its shard is sealed. A dataflow
# restart leaves a sealed table out. Resuming it from its last upper would miss
# the changes made upstream in between.
#

> CREATE CLUSTER storage SIZE '${arg.default-replica-size}', REPLICATION FACTOR 1

> CREATE SECRET mysqlpass AS '${arg.mysql-root-password}'
> CREATE CONNECTION mysql_conn TO MYSQL (
    HOST mysql,
    USER root,
    PASSWORD SECRET mysqlpass
  )

$ mysql-connect name=mysql url=mysql://root@mysql password=${arg.mysql-root-password}

$ mysql-execute name=mysql
DROP DATABASE IF EXISTS public;
CREATE DATABASE public;
USE public;
CREATE TABLE t_truncated (f1 INTEGER);
INSERT INTO t_truncated VALUES (1);
CREATE TABLE t_dropped (f1 INTEGER);
INSERT INTO t_dropped VALUES (1);
CREATE TABLE t_altered (f1 INTEGER, f2 INTEGER);
INSERT INTO t_altered VALUES (1, 1);
CREATE TABLE t_metadata (f1 INTEGER);
INSERT INTO t_metadata VALUES (1);
CREATE TABLE t_snapshot (f1 INTEGER, f2 INTEGER);
INSERT INTO t_snapshot VALUES (1, 1);
CREATE TABLE t_rewound (f1 INTEGER);
INSERT INTO t_rewound VALUES (1);
CREATE TABLE t_live (f1 INTEGER);
INSERT INTO t_live VALUES (1);

> BEGIN
> CREATE SOURCE mz_source IN CLUSTER storage FROM MYSQL CONNECTION mysql_conn;
> CREATE TABLE t_truncated FROM SOURCE mz_source (REFERENCE public.t_truncated);
> CREATE TABLE t_dropped FROM SOURCE mz_source (REFERENCE public.t_dropped);
> CREATE TABLE t_altered FROM SOURCE mz_source (REFERENCE public.t_altered);
> CREATE TABLE t_metadata FROM SOURCE mz_source (REFERENCE public.t_metadata);
> CREATE TABLE t_live FROM SOURCE mz_source (REFERENCE public.t_live);
> COMMIT

> SELECT * FROM t_truncated;
1
> SELECT * FROM t_dropped;
1
> SELECT * FROM t_altered;
1 1
> SELECT * FROM t_metadata;
1
> SELECT * FROM t_live;
1

# The first change of `t_metadata` without full metadata is an update, whose
# two sides must not cancel out the error.
$ mysql-execute name=mysql
TRUNCATE TABLE t_truncated;
INSERT INTO t_truncated VALUES (2);
DROP TABLE t_dropped;
ALTER TABLE t_altered DROP COLUMN f2;
INSERT INTO t_altered VALUES (2);
SET GLOBAL binlog_row_metadata = MINIMAL;
UPDATE t_metadata SET f1 = 2;
SET GLOBAL binlog_row_metadata = FULL;
INSERT INTO t_live VALUES (2);

! SELECT * FROM t_truncated;
contains:table was truncated
! SELECT * FROM t_dropped;
contains:table was dropped
! SELECT * FROM t_altered;
contains:incompatible schema change
! SELECT * FROM t_metadata;
contains:binlog_row_metadata has since been set to a different value

> SELECT * FROM t_live;
1
2

> SELECT name, write_frontier IS NULL
  FROM mz_internal.mz_frontiers
  JOIN mz_tables ON id = object_id
  WHERE name LIKE 't\_%'
t_truncated true
t_dropped true
t_altered true
t_metadata true
t_live false

> ALTER CLUSTER storage SET (REPLICATION FACTOR 0)

# These tables capture the upstream before the changes below. The snapshot of
# `t_snapshot` finds an incompatible schema and copies nothing. The snapshot of
# `t_rewound` no longer holds the row that the truncate removed.
> CREATE TABLE t_snapshot FROM SOURCE mz_source (REFERENCE public.t_snapshot);
> CREATE TABLE t_rewound FROM SOURCE mz_source (REFERENCE public.t_rewound);

$ mysql-execute name=mysql
DELETE FROM t_truncated;
DELETE FROM t_altered;
DELETE FROM t_metadata;
ALTER TABLE t_snapshot DROP COLUMN f2;
TRUNCATE TABLE t_rewound;
INSERT INTO t_rewound VALUES (2);
TRUNCATE TABLE t_truncated;
INSERT INTO t_truncated VALUES (3);
INSERT INTO t_live VALUES (3);

# The replay of the truncate above precedes this table, so it has no effect.
> CREATE TABLE t_after FROM SOURCE mz_source (REFERENCE public.t_truncated);

> ALTER CLUSTER storage SET (REPLICATION FACTOR 1)

> SELECT * FROM t_live;
1
2
3
> SELECT * FROM t_after;
3

! SELECT * FROM t_truncated;
contains:table was truncated
! SELECT * FROM t_dropped;
contains:table was dropped
! SELECT * FROM t_altered;
contains:incompatible schema change
! SELECT * FROM t_metadata;
contains:binlog_row_metadata has since been set to a different value
! SELECT * FROM t_snapshot;
contains:incompatible schema change
! SELECT * FROM t_rewound;
contains:table was truncated

> SELECT name, write_frontier IS NULL
  FROM mz_internal.mz_frontiers
  JOIN mz_tables ON id = object_id
  WHERE name LIKE 't\_%'
t_truncated true
t_dropped true
t_altered true
t_metadata true
t_snapshot true
t_rewound true
t_live false
t_after false

$ mysql-execute name=mysql
INSERT INTO t_truncated VALUES (4);

> SELECT * FROM t_after;
3
4

> DROP SOURCE mz_source CASCADE;
> DROP CLUSTER storage;
