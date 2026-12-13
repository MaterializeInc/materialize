# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Schema, table and column names that need quoting, and names that
# PostgreSQL cannot hold. Every statement the sink generates has to quote
# the names it is given, for a sink with a key and for one without.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS "Pg Sink ""Ids""" CASCADE;
DROP SCHEMA IF EXISTS pgsink_ids CASCADE;
DROP SCHEMA IF EXISTS pgsink_ids_late CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
DROP TABLE IF EXISTS public.pgsink_ids_default_schema;
CREATE SCHEMA "Pg Sink ""Ids""";
CREATE SCHEMA pgsink_ids;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

# Mixed case, spaces, quotes, dots, a keyword and non-ASCII letters, in the
# schema, the table and the columns.

> CREATE TABLE "Ids Source" (
    "Col One" int NOT NULL,
    "select" text,
    "a.b" text,
    "q""uote" text,
    "ünï cödé" text,
    "user" text
  )

> INSERT INTO "Ids Source" VALUES (1, 's1', 'd1', 'q1', 'u1', 'r1'), (2, 's2', 'd2', 'q2', 'u2', 'r2'), (3, NULL, NULL, NULL, NULL, NULL)

> CREATE SINK ids_keyed_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM "Ids Source"
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'Pg Sink "Ids"', TABLE = 'Tar.get "Keyed"')
  KEY ("Col One") NOT ENFORCED

> CREATE SINK ids_nullable_key_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM "Ids Source"
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'Pg Sink "Ids"', TABLE = 'Tar.get "Nullable Key"')
  KEY ("Col One", "select") NOT ENFORCED

> CREATE SINK ids_keyless_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM "Ids Source"
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'Pg Sink "Ids"', TABLE = 'Tar.get "Keyless"')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT tablename::text FROM pg_tables WHERE schemaname = 'Pg Sink "Ids"'
"Tar.get \"Keyed\""
"Tar.get \"Nullable Key\""
"Tar.get \"Keyless\""

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a.attname::text FROM pg_attribute a WHERE a.attrelid = '"Pg Sink ""Ids"""."Tar.get ""Keyed"""'::regclass AND a.attnum > 0 ORDER BY a.attnum
"Col One"
select
a.b
"q\"uote"
"ünï cödé"
user

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT ic.relname::text FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid WHERE i.indrelid = '"Pg Sink ""Ids"""."Tar.get ""Nullable Key"""'::regclass
"Tar.get \"Nullable Key\"_mz_key_idx"

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT "Col One", "select", "a.b", "q""uote", "ünï cödé", "user" FROM "Pg Sink ""Ids"""."Tar.get ""Keyed"""
1 s1 d1 q1 u1 r1
2 s2 d2 q2 u2 r2
3 <null> <null> <null> <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT "Col One", "select", "a.b", "q""uote", "ünï cödé", "user" FROM "Pg Sink ""Ids"""."Tar.get ""Nullable Key"""
1 s1 d1 q1 u1 r1
2 s2 d2 q2 u2 r2
3 <null> <null> <null> <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT "Col One", "select", "a.b", "q""uote", "ünï cödé", "user" FROM "Pg Sink ""Ids"""."Tar.get ""Keyless"""
1 s1 d1 q1 u1 r1
2 s2 d2 q2 u2 r2
3 <null> <null> <null> <null> <null>

# Updates and deletes go through the statements that name every column.

> UPDATE "Ids Source" SET "a.b" = 'changed', "user" = NULL WHERE "Col One" = 1

> UPDATE "Ids Source" SET "q""uote" = 'filled' WHERE "Col One" = 3

> DELETE FROM "Ids Source" WHERE "Col One" = 2

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT "Col One", "select", "a.b", "q""uote", "ünï cödé", "user" FROM "Pg Sink ""Ids"""."Tar.get ""Keyed"""
1 s1 changed q1 u1 <null>
3 <null> <null> filled <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT "Col One", "select", "a.b", "q""uote", "ünï cödé", "user" FROM "Pg Sink ""Ids"""."Tar.get ""Nullable Key"""
1 s1 changed q1 u1 <null>
3 <null> <null> filled <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT "Col One", "select", "a.b", "q""uote", "ünï cödé", "user" FROM "Pg Sink ""Ids"""."Tar.get ""Keyless"""
1 s1 changed q1 u1 <null>
3 <null> <null> filled <null> <null>

# The progress row records the names as given.

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT sink_schema, sink_table FROM materialize.sink_progress
"Pg Sink \"Ids\"" "Tar.get \"Keyed\""
"Pg Sink \"Ids\"" "Tar.get \"Nullable Key\""
"Pg Sink \"Ids\"" "Tar.get \"Keyless\""

> SELECT s.name, h.error FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id WHERE s.name LIKE 'ids_%' AND h.status = 'stalled'

# Without SCHEMA, the target is created in `public`.

> CREATE TABLE ids_plain (a int NOT NULL, b text)

> INSERT INTO ids_plain VALUES (1, 'one')

> CREATE SINK ids_default_schema_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM ids_plain
  INTO POSTGRES CONNECTION pgsink_conn (TABLE = 'pgsink_ids_default_schema')
  KEY (a) NOT ENFORCED

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM public.pgsink_ids_default_schema
1 one

# The sink creates its target table, but not the schema to put it in. A
# schema that does not exist is reported, and the sink starts once somebody
# creates it.

> CREATE SINK ids_late_schema_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM ids_plain
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_ids_late', TABLE = 'target')
  KEY (a) NOT ENFORCED

> SELECT DISTINCT h.error ~ 'schema "pgsink_ids_late" does not exist'
  FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id
  WHERE s.name = 'ids_late_schema_snk' AND h.status = 'stalled'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
CREATE SCHEMA pgsink_ids_late;

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_ids_late.target
1 one

> SELECT status, error FROM mz_internal.mz_sink_statuses WHERE name = 'ids_late_schema_snk'
running <null>

# The sink adds two columns of its own to the rows it stages, and a relation
# may not have columns of the same names.

> CREATE TABLE ids_reserved_ts (a int NOT NULL, mz_timestamp int)

> CREATE TABLE ids_reserved_diff (a int NOT NULL, mz_diff int)

> CREATE SINK ids_reserved_ts_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM ids_reserved_ts
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_ids', TABLE = 'reserved_ts')

> CREATE SINK ids_reserved_diff_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM ids_reserved_diff
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_ids', TABLE = 'reserved_diff')

> SELECT DISTINCT s.name, h.error
  FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id
  WHERE s.name LIKE 'ids_reserved_%' AND h.status = 'stalled'
ids_reserved_ts_snk "postgres: column name mz_timestamp is reserved by Postgres sinks"
ids_reserved_diff_snk "postgres: column name mz_diff is reserved by Postgres sinks"

# PostgreSQL gives every table system columns, and refuses a user column of
# the same name. The sink reports PostgreSQL's error.

> CREATE TABLE ids_system (a int NOT NULL, ctid int, xmin int, tableoid int)

> CREATE SINK ids_system_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM ids_system
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_ids', TABLE = 'system_columns')

> SELECT DISTINCT h.error ~ 'column name "ctid" conflicts with a system column name'
  FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id
  WHERE s.name = 'ids_system_snk' AND h.status = 'stalled'
true

# None of the three got as far as creating a table.

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT count(*) FROM pg_tables WHERE schemaname = 'pgsink_ids'
0

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP TABLE IF EXISTS public.pgsink_ids_default_schema;
