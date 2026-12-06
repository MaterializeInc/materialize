# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.


# Many tables in one source, tables added to a running source, and writes to
# tables the source does not ingest.

$ spanner-connect name=spanner project=test-project instance=test-instance database=test-db recreate=true

$ spanner-ddl name=spanner
CREATE TABLE T01 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE TABLE T02 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE TABLE T03 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE TABLE T04 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE TABLE T05 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE TABLE T06 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE TABLE T07 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE TABLE T08 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE TABLE T09 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE TABLE T10 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE TABLE T11 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE TABLE T12 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE TABLE T13 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE TABLE T14 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE TABLE T15 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE TABLE T16 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE TABLE T17 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE TABLE T18 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE TABLE T19 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE TABLE T20 (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE SCHEMA sch
CREATE TABLE sch.Named (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE CHANGE STREAM mz_stream FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')

# One row in every table, in one transaction.
$ spanner-execute name=spanner
INSERT INTO T01 (id, v) VALUES (1, 1)
INSERT INTO T02 (id, v) VALUES (1, 1)
INSERT INTO T03 (id, v) VALUES (1, 1)
INSERT INTO T04 (id, v) VALUES (1, 1)
INSERT INTO T05 (id, v) VALUES (1, 1)
INSERT INTO T06 (id, v) VALUES (1, 1)
INSERT INTO T07 (id, v) VALUES (1, 1)
INSERT INTO T08 (id, v) VALUES (1, 1)
INSERT INTO T09 (id, v) VALUES (1, 1)
INSERT INTO T10 (id, v) VALUES (1, 1)
INSERT INTO T11 (id, v) VALUES (1, 1)
INSERT INTO T12 (id, v) VALUES (1, 1)
INSERT INTO T13 (id, v) VALUES (1, 1)
INSERT INTO T14 (id, v) VALUES (1, 1)
INSERT INTO T15 (id, v) VALUES (1, 1)
INSERT INTO T16 (id, v) VALUES (1, 1)
INSERT INTO T17 (id, v) VALUES (1, 1)
INSERT INTO T18 (id, v) VALUES (1, 1)
INSERT INTO T19 (id, v) VALUES (1, 1)
INSERT INTO T20 (id, v) VALUES (1, 1)
INSERT INTO sch.Named (id, v) VALUES (1, 1)

> CREATE CONNECTION spanner_conn TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', DATABASE = 'test-db', EMULATOR HOST = '${testdrive.spanner-emulator-host}')

> CREATE SOURCE spanner_src FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'mz_stream')

# Ingest the first half of the tables.
> CREATE TABLE t01 FROM SOURCE spanner_src (REFERENCE "T01")
> CREATE TABLE t02 FROM SOURCE spanner_src (REFERENCE "T02")
> CREATE TABLE t03 FROM SOURCE spanner_src (REFERENCE "T03")
> CREATE TABLE t04 FROM SOURCE spanner_src (REFERENCE "T04")
> CREATE TABLE t05 FROM SOURCE spanner_src (REFERENCE "T05")
> CREATE TABLE t06 FROM SOURCE spanner_src (REFERENCE "T06")
> CREATE TABLE t07 FROM SOURCE spanner_src (REFERENCE "T07")
> CREATE TABLE t08 FROM SOURCE spanner_src (REFERENCE "T08")
> CREATE TABLE t09 FROM SOURCE spanner_src (REFERENCE "T09")
> CREATE TABLE t10 FROM SOURCE spanner_src (REFERENCE "T10")

> CREATE VIEW first_half AS
    SELECT 't01' AS t, id, v FROM t01
    UNION ALL SELECT 't02' AS t, id, v FROM t02
    UNION ALL SELECT 't03' AS t, id, v FROM t03
    UNION ALL SELECT 't04' AS t, id, v FROM t04
    UNION ALL SELECT 't05' AS t, id, v FROM t05
    UNION ALL SELECT 't06' AS t, id, v FROM t06
    UNION ALL SELECT 't07' AS t, id, v FROM t07
    UNION ALL SELECT 't08' AS t, id, v FROM t08
    UNION ALL SELECT 't09' AS t, id, v FROM t09
    UNION ALL SELECT 't10' AS t, id, v FROM t10

> SELECT count(*), sum(v) FROM first_half
10 10

# A transaction over all tables. The source must skip the records of the
# tables it does not ingest and still see the transaction as complete.
$ spanner-execute name=spanner
UPDATE T01 SET v = v + 1 WHERE id = 1
INSERT INTO T01 (id, v) VALUES (2, 2)
UPDATE T02 SET v = v + 1 WHERE id = 1
INSERT INTO T02 (id, v) VALUES (2, 2)
UPDATE T03 SET v = v + 1 WHERE id = 1
INSERT INTO T03 (id, v) VALUES (2, 2)
UPDATE T04 SET v = v + 1 WHERE id = 1
INSERT INTO T04 (id, v) VALUES (2, 2)
UPDATE T05 SET v = v + 1 WHERE id = 1
INSERT INTO T05 (id, v) VALUES (2, 2)
UPDATE T06 SET v = v + 1 WHERE id = 1
INSERT INTO T06 (id, v) VALUES (2, 2)
UPDATE T07 SET v = v + 1 WHERE id = 1
INSERT INTO T07 (id, v) VALUES (2, 2)
UPDATE T08 SET v = v + 1 WHERE id = 1
INSERT INTO T08 (id, v) VALUES (2, 2)
UPDATE T09 SET v = v + 1 WHERE id = 1
INSERT INTO T09 (id, v) VALUES (2, 2)
UPDATE T10 SET v = v + 1 WHERE id = 1
INSERT INTO T10 (id, v) VALUES (2, 2)
UPDATE T11 SET v = v + 1 WHERE id = 1
INSERT INTO T11 (id, v) VALUES (2, 2)
UPDATE T12 SET v = v + 1 WHERE id = 1
INSERT INTO T12 (id, v) VALUES (2, 2)
UPDATE T13 SET v = v + 1 WHERE id = 1
INSERT INTO T13 (id, v) VALUES (2, 2)
UPDATE T14 SET v = v + 1 WHERE id = 1
INSERT INTO T14 (id, v) VALUES (2, 2)
UPDATE T15 SET v = v + 1 WHERE id = 1
INSERT INTO T15 (id, v) VALUES (2, 2)
UPDATE T16 SET v = v + 1 WHERE id = 1
INSERT INTO T16 (id, v) VALUES (2, 2)
UPDATE T17 SET v = v + 1 WHERE id = 1
INSERT INTO T17 (id, v) VALUES (2, 2)
UPDATE T18 SET v = v + 1 WHERE id = 1
INSERT INTO T18 (id, v) VALUES (2, 2)
UPDATE T19 SET v = v + 1 WHERE id = 1
INSERT INTO T19 (id, v) VALUES (2, 2)
UPDATE T20 SET v = v + 1 WHERE id = 1
INSERT INTO T20 (id, v) VALUES (2, 2)
UPDATE sch.Named SET v = v + 1 WHERE id = 1

> SELECT count(*), sum(v) FROM first_half
20 40

# Add the other tables to the running source. Each snapshots the rows
# written so far, then streams.
> CREATE TABLE t11 FROM SOURCE spanner_src (REFERENCE "T11")
> CREATE TABLE t12 FROM SOURCE spanner_src (REFERENCE "T12")
> CREATE TABLE t13 FROM SOURCE spanner_src (REFERENCE "T13")
> CREATE TABLE t14 FROM SOURCE spanner_src (REFERENCE "T14")
> CREATE TABLE t15 FROM SOURCE spanner_src (REFERENCE "T15")
> CREATE TABLE t16 FROM SOURCE spanner_src (REFERENCE "T16")
> CREATE TABLE t17 FROM SOURCE spanner_src (REFERENCE "T17")
> CREATE TABLE t18 FROM SOURCE spanner_src (REFERENCE "T18")
> CREATE TABLE t19 FROM SOURCE spanner_src (REFERENCE "T19")
> CREATE TABLE t20 FROM SOURCE spanner_src (REFERENCE "T20")

> CREATE TABLE named FROM SOURCE spanner_src (REFERENCE "sch"."Named")

> CREATE VIEW all_tables AS
    SELECT 't01' AS t, id, v FROM t01
    UNION ALL SELECT 't02' AS t, id, v FROM t02
    UNION ALL SELECT 't03' AS t, id, v FROM t03
    UNION ALL SELECT 't04' AS t, id, v FROM t04
    UNION ALL SELECT 't05' AS t, id, v FROM t05
    UNION ALL SELECT 't06' AS t, id, v FROM t06
    UNION ALL SELECT 't07' AS t, id, v FROM t07
    UNION ALL SELECT 't08' AS t, id, v FROM t08
    UNION ALL SELECT 't09' AS t, id, v FROM t09
    UNION ALL SELECT 't10' AS t, id, v FROM t10
    UNION ALL SELECT 't11' AS t, id, v FROM t11
    UNION ALL SELECT 't12' AS t, id, v FROM t12
    UNION ALL SELECT 't13' AS t, id, v FROM t13
    UNION ALL SELECT 't14' AS t, id, v FROM t14
    UNION ALL SELECT 't15' AS t, id, v FROM t15
    UNION ALL SELECT 't16' AS t, id, v FROM t16
    UNION ALL SELECT 't17' AS t, id, v FROM t17
    UNION ALL SELECT 't18' AS t, id, v FROM t18
    UNION ALL SELECT 't19' AS t, id, v FROM t19
    UNION ALL SELECT 't20' AS t, id, v FROM t20

> SELECT count(*), sum(v) FROM all_tables
40 80

> SELECT * FROM named
1 2

$ spanner-execute name=spanner
DELETE FROM T01 WHERE id = 2
DELETE FROM T02 WHERE id = 2
DELETE FROM T03 WHERE id = 2
DELETE FROM T04 WHERE id = 2
DELETE FROM T05 WHERE id = 2
DELETE FROM T06 WHERE id = 2
DELETE FROM T07 WHERE id = 2
DELETE FROM T08 WHERE id = 2
DELETE FROM T09 WHERE id = 2
DELETE FROM T10 WHERE id = 2
DELETE FROM T11 WHERE id = 2
DELETE FROM T12 WHERE id = 2
DELETE FROM T13 WHERE id = 2
DELETE FROM T14 WHERE id = 2
DELETE FROM T15 WHERE id = 2
DELETE FROM T16 WHERE id = 2
DELETE FROM T17 WHERE id = 2
DELETE FROM T18 WHERE id = 2
DELETE FROM T19 WHERE id = 2
DELETE FROM T20 WHERE id = 2
INSERT INTO sch.Named (id, v) VALUES (2, 2)

> SELECT count(*), sum(v) FROM all_tables
20 40

> SELECT t, count(*) FROM all_tables GROUP BY t HAVING count(*) <> 1

> SELECT * FROM named
1 2
2 2

# A table created upstream after the source. The stream watches all tables, so
# it carries the new table's changes from the start.
$ spanner-ddl name=spanner
CREATE TABLE Late (id INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (id)

$ spanner-execute name=spanner
INSERT INTO Late (id, v) VALUES (1, 'before')

> CREATE TABLE late FROM SOURCE spanner_src (REFERENCE "Late")

$ spanner-execute name=spanner
INSERT INTO Late (id, v) VALUES (2, 'after')
UPDATE T01 SET v = 100 WHERE id = 1

> SELECT * FROM late
1 before
2 after

> SELECT v FROM t01
100

# Dropping an ingested table and adding the same upstream table again
# snapshots its current contents.
> DROP TABLE t01 CASCADE

$ spanner-execute name=spanner
UPDATE T01 SET v = 101 WHERE id = 1

> CREATE TABLE t01_again FROM SOURCE spanner_src (REFERENCE "T01")

> SELECT * FROM t01_again
1 101

> SELECT * FROM t02
1 2
