# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Test that a MySQL source snapshots, replicates and resumes when the
# server's GTID set has tagged GTIDs.

> CREATE SECRET mysqlpass AS '${arg.mysql-root-password}'

> CREATE CONNECTION mysql_conn TO MYSQL (
    HOST mysql,
    USER root,
    PASSWORD SECRET mysqlpass
  )

$ mysql-connect name=mysql url=mysql://root@mysql password=${arg.mysql-root-password}

# A tag used before the source exists is part of the source's initial GTID set.
# So is the untagged version 5 UUID, which looks like the partition of a tag.
$ mysql-execute name=mysql
DROP DATABASE IF EXISTS public;
CREATE DATABASE public;
USE public;
CREATE TABLE t1 (f1 INTEGER PRIMARY KEY);
INSERT INTO t1 VALUES (1);
SET gtid_next = '11111111-1111-5111-8111-111111111111:1';
BEGIN;
COMMIT;
SET gtid_next = 'AUTOMATIC:before_source';
INSERT INTO t1 VALUES (2);

> CREATE CLUSTER tagged_cluster SIZE '${arg.default-replica-size}';

> BEGIN
> CREATE SOURCE mz_source IN CLUSTER tagged_cluster FROM MYSQL CONNECTION mysql_conn;
> CREATE TABLE t1 FROM SOURCE mz_source (REFERENCE public.t1);
> COMMIT

> SELECT * FROM t1;
1
2

# Replicate a known tag, a new tag and no tag. The DDL has no commit event
# and its tag is never used again.
$ mysql-execute name=mysql
INSERT INTO t1 VALUES (3);
SET gtid_next = 'AUTOMATIC:after_source';
INSERT INTO t1 VALUES (4);
SET gtid_next = 'AUTOMATIC:ddl_only';
CREATE DATABASE IF NOT EXISTS tagged_ddl;
SET gtid_next = 'AUTOMATIC';
INSERT INTO t1 VALUES (5);

> SELECT * FROM t1;
1
2
3
4
5

# Restart the replication reader, which then resumes from the tagged GTIDs.
# Wait for the replica to drop, or the controller coalesces the two changes.
> ALTER CLUSTER tagged_cluster SET (REPLICATION FACTOR 0)
> SELECT count(*) FROM mz_cluster_replicas cr JOIN mz_clusters c ON c.id = cr.cluster_id WHERE c.name = 'tagged_cluster'
0

$ mysql-execute name=mysql
SET gtid_next = 'AUTOMATIC:after_source';
INSERT INTO t1 VALUES (6);
SET gtid_next = 'AUTOMATIC:while_down';
INSERT INTO t1 VALUES (7);
SET gtid_next = 'AUTOMATIC';

> ALTER CLUSTER tagged_cluster SET (REPLICATION FACTOR 1)

> SELECT * FROM t1;
1
2
3
4
5
6
7

> SELECT status FROM mz_internal.mz_source_statuses WHERE name = 'mz_source';
running

> DROP CLUSTER tagged_cluster CASCADE;
