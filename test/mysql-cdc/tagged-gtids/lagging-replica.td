# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Test that a source waits when it resumes from a server that has yet to
# execute any GTID of a tag the source has ingested, like a lagging replica.

> CREATE SECRET mysqlpass AS '${arg.mysql-root-password}'

> CREATE CONNECTION mysql_conn TO MYSQL (
    HOST mysql,
    USER root,
    PASSWORD SECRET mysqlpass
  )

$ mysql-connect name=mysql url=mysql://root@mysql password=${arg.mysql-root-password}

$ mysql-connect name=mysql-replica url=mysql://root@mysql-replica password=${arg.mysql-root-password}

# The second server stands in for a replica. Both get the same table outside of
# the binlog and the same tagged transactions by hand, the replica later.
$ mysql-execute name=mysql
SET sql_log_bin = 0;
DROP DATABASE IF EXISTS public; ${arg.reset-binlog};
CREATE DATABASE public;
CREATE TABLE public.t1 (f1 INTEGER PRIMARY KEY);
SET sql_log_bin = 1;
SET gtid_next = '11111111-1111-1111-1111-111111111111:lagging:1';
INSERT INTO public.t1 VALUES (1);
SET gtid_next = 'AUTOMATIC';

$ mysql-execute name=mysql-replica
SET sql_log_bin = 0;
DROP DATABASE IF EXISTS public; ${arg.reset-binlog};
CREATE DATABASE public;
CREATE TABLE public.t1 (f1 INTEGER PRIMARY KEY);
SET sql_log_bin = 1;

> BEGIN
> CREATE SOURCE mz_source FROM MYSQL CONNECTION mysql_conn;
> CREATE TABLE t1 FROM SOURCE mz_source (REFERENCE public.t1);
> COMMIT

> SELECT * FROM t1;
1

> ALTER CONNECTION mysql_conn SET (HOST 'mysql-replica');

> SELECT count(*) FROM mz_internal.mz_source_statuses WHERE name = 'mz_source' AND error LIKE '%has yet to execute a GTID of tagged partition%';
1

$ mysql-execute name=mysql-replica
SET gtid_next = '11111111-1111-1111-1111-111111111111:lagging:1';
INSERT INTO public.t1 VALUES (1);
SET gtid_next = '11111111-1111-1111-1111-111111111111:lagging:2';
INSERT INTO public.t1 VALUES (2);
SET gtid_next = 'AUTOMATIC';

> SELECT * FROM t1;
1
2

> SELECT status FROM mz_internal.mz_source_statuses WHERE name = 'mz_source';
running
