# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

$ set-sql-timeout duration=60s

#
# Test that ALTER TABLE and TRUNCATE TABLE statements in the binlog are matched
# to the right table when the table name contains a backtick or a period, or
# when the statement starts with a comment.
#
# The schema check for an ALTER TABLE can run before the change is visible
# upstream (SS-451). Every incompatible ALTER TABLE below is therefore followed
# by a second ALTER TABLE of the same table. MySQL runs and logs the second
# statement only after the first has finished, so the check for the second
# statement sees the first change.
#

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
DROP DATABASE IF EXISTS other;
CREATE DATABASE other;
USE public;

CREATE TABLE `quo``ted.tbl` (f1 INTEGER, f2 VARCHAR(8));
INSERT INTO `quo``ted.tbl` VALUES (1, 'one');

# `public`.`other.tbl` and `other`.`tbl` are two different tables.
CREATE TABLE `other.tbl` (f1 INTEGER, f2 VARCHAR(8));
INSERT INTO `other.tbl` VALUES (1, 'one');
CREATE TABLE other.tbl (f1 INTEGER, f2 VARCHAR(8));
INSERT INTO other.tbl VALUES (100, 'hundred');

CREATE TABLE commented (f1 INTEGER, f2 VARCHAR(8));
INSERT INTO commented VALUES (1, 'one');

CREATE TABLE trunc_commented (f1 INTEGER, f2 VARCHAR(8));
INSERT INTO trunc_commented VALUES (1, 'one');

> CREATE SOURCE mz_source FROM MYSQL CONNECTION mysql_conn;

> CREATE TABLE t_quoted FROM SOURCE mz_source (REFERENCE public."quo`ted.tbl");
> CREATE TABLE t_other_dotted FROM SOURCE mz_source (REFERENCE public."other.tbl");
> CREATE TABLE t_other_qualified FROM SOURCE mz_source (REFERENCE other.tbl);
> CREATE TABLE t_commented FROM SOURCE mz_source (REFERENCE public.commented);
> CREATE TABLE t_trunc_commented FROM SOURCE mz_source (REFERENCE public.trunc_commented);

> SELECT * FROM t_quoted;
1 one

> SELECT * FROM t_other_dotted;
1 one

> SELECT * FROM t_other_qualified;
100 hundred

> SELECT * FROM t_commented;
1 one

> SELECT * FROM t_trunc_commented;
1 one

#
# ALTER TABLE of a table whose name contains an escaped backtick and a period
#

$ mysql-execute name=mysql
ALTER TABLE `quo``ted.tbl` DROP COLUMN f2;
ALTER TABLE `quo``ted.tbl` COMMENT = 'second ALTER TABLE';

! SELECT * FROM t_quoted;
contains:incompatible schema change

#
# TRUNCATE of `public`.`other.tbl` must not be attributed to `other`.`tbl`
#

$ mysql-execute name=mysql
TRUNCATE TABLE `other.tbl`;
INSERT INTO other.tbl VALUES (200, 'two');

! SELECT * FROM t_other_dotted;
contains:table was truncated

> SELECT * FROM t_other_qualified;
100 hundred
200 two

#
# ALTER TABLE behind a leading comment
#

$ mysql-execute name=mysql
/* annotation */ALTER TABLE commented DROP COLUMN f2;
/* annotation */ALTER TABLE commented COMMENT = 'second ALTER TABLE';

! SELECT * FROM t_commented;
contains:incompatible schema change

#
# TRUNCATE behind a leading comment, as the last statement upstream
#

$ mysql-execute name=mysql
/* annotation */TRUNCATE trunc_commented;

! SELECT * FROM t_trunc_commented;
contains:table was truncated

> DROP SOURCE mz_source CASCADE;
