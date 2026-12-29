# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

#
# Test that a table ingests only its own rows, not the rows of tables that
# inherit from it. The replication stream attributes a child's rows to the
# child, so the snapshot has to do the same.
#
# A leaf partition is covered too. It is an ordinary table to the snapshot, and
# it has to keep ingesting the rows routed to it through the partitioned table.
#

> CREATE SECRET pgpass AS 'postgres'
> CREATE CONNECTION pg TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgpass
  )

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER USER postgres WITH replication;
DROP SCHEMA IF EXISTS public CASCADE;
DROP PUBLICATION IF EXISTS mz_source;

CREATE SCHEMA public;

CREATE TABLE parent (id int, stage text);
ALTER TABLE parent REPLICA IDENTITY FULL;
CREATE TABLE child () INHERITS (parent);
ALTER TABLE child REPLICA IDENTITY FULL;
CREATE TABLE grandchild () INHERITS (child);
ALTER TABLE grandchild REPLICA IDENTITY FULL;
CREATE TABLE wide_child (extra text) INHERITS (parent);
ALTER TABLE wide_child REPLICA IDENTITY FULL;

INSERT INTO parent SELECT i, 'P' FROM generate_series(1, 10) AS i;
INSERT INTO child SELECT i, 'C' FROM generate_series(100, 104) AS i;
INSERT INTO grandchild SELECT i, 'G' FROM generate_series(200, 202) AS i;
INSERT INTO wide_child SELECT i, 'W', 'X' FROM generate_series(300, 301) AS i;

CREATE TABLE pt (id int, stage text) PARTITION BY RANGE (id);
CREATE TABLE pt1 PARTITION OF pt FOR VALUES FROM (0) TO (100);
ALTER TABLE pt1 REPLICA IDENTITY FULL;

INSERT INTO pt SELECT i, 'PT' FROM generate_series(1, 7) AS i;

CREATE PUBLICATION mz_source FOR TABLE parent, pt;

> CREATE SOURCE mz_source FROM POSTGRES CONNECTION pg (PUBLICATION 'mz_source');
> CREATE TABLE parent FROM SOURCE mz_source (REFERENCE parent);
> CREATE TABLE child FROM SOURCE mz_source (REFERENCE child);
> CREATE TABLE grandchild FROM SOURCE mz_source (REFERENCE grandchild);
> CREATE TABLE wide_child FROM SOURCE mz_source (REFERENCE wide_child);
> CREATE TABLE pt1 FROM SOURCE mz_source (REFERENCE pt1);

> SELECT count(*), max(id) FROM parent
10 10

> SELECT count(*), min(id), max(id) FROM child
5 100 104

> SELECT count(*), min(id), max(id) FROM grandchild
3 200 202

> SELECT count(*), min(id), max(id), min(extra) FROM wide_child
2 300 301 X

# The strict count behind the known record count must exclude the children too,
# or it would never match the staged count.
> SELECT DISTINCT u.snapshot_records_known, u.snapshot_records_staged
  FROM mz_tables t
  JOIN mz_internal.mz_source_statistics u ON t.id = u.id
  WHERE t.name = 'parent'
10 10

> SELECT count(*) FROM pt1
7

$ postgres-execute connection=postgres://postgres:postgres@postgres
UPDATE child SET stage = 'CHANGED' WHERE id = 100;
DELETE FROM child WHERE id = 101;
# Make sure the insert we query for below is committed strictly after the
# update/delete to the child.
INSERT INTO parent VALUES (11, 'P');
INSERT INTO pt VALUES (8, 'PT');

> SELECT count(*), max(id) FROM parent
11 11

> SELECT * FROM child WHERE id IN (100, 101)
100 CHANGED

> SELECT * FROM parent WHERE id >= 100

> SELECT count(*), max(id) FROM pt1
8 8
