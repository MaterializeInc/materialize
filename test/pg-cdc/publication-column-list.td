# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

#
# A publication column list (Postgres 15+) keeps the columns it leaves out off
# the replication stream. A table that ingests such a column ends with an error
# once a row arrives. Tables whose ingested columns are all published keep
# ingesting.
#

> CREATE CLUSTER storage SIZE '${arg.default-replica-size}', REPLICATION FACTOR 1

> CREATE SECRET pgpass AS 'postgres'
> CREATE CONNECTION pg TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgpass
  )

# Postgres rejects UPDATE and DELETE on a table whose column list does not
# cover its replica identity, so the publication publishes inserts only.
$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER USER postgres WITH replication;
DROP SCHEMA IF EXISTS public CASCADE;
DROP PUBLICATION IF EXISTS mz_source;
CREATE SCHEMA public;

CREATE TABLE t_listed (id int PRIMARY KEY, a text, b text, c text);
ALTER TABLE t_listed REPLICA IDENTITY FULL;
INSERT INTO t_listed VALUES (1, 'a1', 'b1', 'c1');

CREATE TABLE t_altered (id int PRIMARY KEY, a text, b text);
ALTER TABLE t_altered REPLICA IDENTITY FULL;
INSERT INTO t_altered VALUES (1, 'a1', 'b1');

CREATE TABLE t_replayed (id int PRIMARY KEY, a text, b text);
ALTER TABLE t_replayed REPLICA IDENTITY FULL;
INSERT INTO t_replayed VALUES (1, 'a1', 'b1');

CREATE TABLE t_delisted (id int PRIMARY KEY, a text, b text);
ALTER TABLE t_delisted REPLICA IDENTITY FULL;
INSERT INTO t_delisted VALUES (1, 'a1', 'b1');

CREATE TABLE t_stale (id int PRIMARY KEY, a text, b text);
ALTER TABLE t_stale REPLICA IDENTITY FULL;
INSERT INTO t_stale VALUES (1, 'a1', 'b1');

CREATE TABLE t_unlisted (id int PRIMARY KEY, a text, b text);
ALTER TABLE t_unlisted REPLICA IDENTITY FULL;
INSERT INTO t_unlisted VALUES (1, 'a1', 'b1');

CREATE PUBLICATION mz_source FOR TABLE t_listed (id, a), t_altered, t_replayed (id, a), t_delisted (id, a), t_stale, t_unlisted WITH (publish = 'insert');

> CREATE SOURCE mz_source
  IN CLUSTER storage
  FROM POSTGRES CONNECTION pg (PUBLICATION 'mz_source')

> CREATE TABLE t_listed FROM SOURCE mz_source (REFERENCE t_listed)
> CREATE TABLE t_listed_covered FROM SOURCE mz_source (REFERENCE t_listed) WITH (EXCLUDE COLUMNS (b, c))
> CREATE TABLE t_altered FROM SOURCE mz_source (REFERENCE t_altered)
> CREATE TABLE t_unlisted FROM SOURCE mz_source (REFERENCE t_unlisted)

# The snapshot reads the table itself, so it includes the unpublished columns.
> SELECT * FROM t_listed
1 a1 b1 c1

> SELECT * FROM t_listed_covered
1 a1

> SELECT * FROM t_altered
1 a1 b1

> SELECT * FROM t_unlisted
1 a1 b1

# A column list that is in place when the table is created.
$ postgres-execute connection=postgres://postgres:postgres@postgres
INSERT INTO t_listed VALUES (2, 'a2', 'b2', 'c2');
INSERT INTO t_altered VALUES (2, 'a2', 'b2');
INSERT INTO t_unlisted VALUES (2, 'a2', 'b2');

! SELECT * FROM t_listed
contains:columns "b", "c" of table public.t_listed are missing from the replication stream
hint:WITH (EXCLUDE COLUMNS ("b", "c"))

# The same error and hint are surfaced in the table's status.
> SELECT status, error ~~ '%columns "b", "c" of table public.t_listed are missing from the replication stream', details->'hints'->>0 = E'Either a publication column list leaves out columns that the table ingests, or a column was renamed upstream and back again while the source was behind. If the publication has a column list for the upstream table, remove it or add the missing columns to it. Then recreate the table in a new versioned schema, with the options of the original table, and swap your views to the new table:\n  CREATE SCHEMA v2;\n  CREATE TABLE v2."t_listed"\n  FROM SOURCE <source> (REFERENCE "public"."t_listed");\nTo keep a column list that leaves columns out, add WITH (EXCLUDE COLUMNS ("b", "c")) to the statement, and list there too any columns that the original table excludes.'
  FROM mz_internal.mz_source_statuses
  WHERE name = 't_listed'
stalled true true

> SELECT * FROM t_listed_covered
1 a1
2 a2

> SELECT * FROM t_altered
1 a1 b1
2 a2 b2

> SELECT * FROM t_unlisted
1 a1 b1
2 a2 b2

# A column list that is added after the table was created.
$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER PUBLICATION mz_source SET TABLE t_listed (id, a), t_altered (id, b), t_replayed (id, a), t_delisted (id, a), t_stale, t_unlisted;
INSERT INTO t_listed VALUES (3, 'a3', 'b3', 'c3');
INSERT INTO t_altered VALUES (3, 'a3', 'b3');
INSERT INTO t_unlisted VALUES (3, 'a3', 'b3');

! SELECT * FROM t_altered
contains:column "a" of table public.t_altered is missing from the replication stream

> SELECT * FROM t_listed_covered
1 a1
2 a2
3 a3

> SELECT * FROM t_unlisted
1 a1 b1
2 a2 b2
3 a3 b3

# A table whose shard is not sealed yet resumes when a replica comes back, and
# nothing below writes to these two again.
> SELECT name, write_frontier IS NULL
  FROM mz_internal.mz_frontiers
  JOIN mz_tables ON id = object_id
  WHERE name IN ('t_listed', 't_altered')
t_altered true
t_listed true

# Tables that are created while the slot is parked before a row of theirs. The
# replay sends the Relation message with that row, which the table ignores.
#
# The publication drops the column list of t_delisted before the table is
# created, so the next row comes with a Relation message that has every column.
#
# The column list of t_replayed stays, so the next row comes with no Relation
# message. Changing the publication between the two rows of t_replayed would
# make Postgres send one.
#
# t_stale has two rows that the table ignores. The first comes with a Relation
# message that has every column, the second with one that lacks a column the
# table ingests. The next row comes with no Relation message, so reading it
# with the projection of the first message would take "b" for "a".
> ALTER CLUSTER storage SET (REPLICATION FACTOR 0)

$ postgres-execute connection=postgres://postgres:postgres@postgres
INSERT INTO t_delisted VALUES (2, 'a2', 'b2');
INSERT INTO t_stale VALUES (2, 'a2', 'b2');
ALTER PUBLICATION mz_source SET TABLE t_listed (id, a), t_altered (id, b), t_replayed (id, a), t_delisted, t_stale (id, b), t_unlisted;
INSERT INTO t_stale VALUES (3, 'a3', 'b3');
INSERT INTO t_replayed VALUES (2, 'a2', 'b2');

> CREATE TABLE t_delisted FROM SOURCE mz_source (REFERENCE t_delisted)
> CREATE TABLE t_replayed FROM SOURCE mz_source (REFERENCE t_replayed)
> CREATE TABLE t_stale FROM SOURCE mz_source (REFERENCE t_stale) WITH (EXCLUDE COLUMNS (b))

$ postgres-execute connection=postgres://postgres:postgres@postgres
INSERT INTO t_delisted VALUES (3, 'a3', 'b3');
INSERT INTO t_replayed VALUES (3, 'a3', 'b3');
INSERT INTO t_stale VALUES (4, 'a4', 'b4');
INSERT INTO t_unlisted VALUES (4, 'a4', 'b4');

> ALTER CLUSTER storage SET (REPLICATION FACTOR 1)

! SELECT * FROM t_replayed
contains:column "b" of table public.t_replayed is missing from the replication stream

! SELECT * FROM t_stale
contains:column "a" of table public.t_stale is missing from the replication stream

> SELECT * FROM t_delisted
1 a1 b1
2 a2 b2
3 a3 b3

> SELECT * FROM t_listed_covered
1 a1
2 a2
3 a3

> SELECT * FROM t_unlisted
1 a1 b1
2 a2 b2
3 a3 b3
4 a4 b4

> SELECT name, write_frontier IS NULL
  FROM mz_internal.mz_frontiers
  JOIN mz_tables ON id = object_id
  WHERE name IN ('t_listed', 't_listed_covered', 't_altered', 't_replayed', 't_delisted', 't_stale', 't_unlisted')
t_altered true
t_delisted false
t_listed true
t_listed_covered false
t_replayed true
t_stale true
t_unlisted false

> DROP SOURCE mz_source CASCADE
> DROP CLUSTER storage
