# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# MySQL sources reject tagged GTIDs (MySQL 8.3+) with an error.

$ set-sql-timeout duration=60s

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
CREATE TABLE t (f1 INT PRIMARY KEY);
INSERT INTO t VALUES (1);

> CREATE CLUSTER tagged_cluster SIZE '${arg.default-replica-size}';

> CREATE SOURCE mz_source IN CLUSTER tagged_cluster FROM MYSQL CONNECTION mysql_conn;
> CREATE TABLE t FROM SOURCE mz_source (REFERENCE public.t);

> SELECT * FROM t;
1

# A tagged transaction during replication errors the source.
$ mysql-execute name=mysql
SET gtid_next = 'AUTOMATIC:my_tag';
INSERT INTO t VALUES (2);
SET gtid_next = 'AUTOMATIC';

> SELECT name, status FROM mz_internal.mz_source_statuses WHERE error ILIKE '%tagged GTIDs are not supported%' ORDER BY name;
mz_source stalled
t stalled

# The tag stays in @@gtid_executed, so no new source can be created.
! CREATE SOURCE mz_source2 IN CLUSTER tagged_cluster FROM MYSQL CONNECTION mysql_conn;
contains:the MySQL server's GTID history contains tagged GTIDs, which Materialize does not support

> DROP CLUSTER tagged_cluster CASCADE;
