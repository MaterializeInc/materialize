# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

#
# Test ALTER TABLE -- source will error out for tables which existed when the source was created
#

$ set-sql-timeout duration=60s

$ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
ALTER SYSTEM SET pg_schema_validation_interval = '2s';

# The validator stamps a schema error at the source's current LSN frontier,
# which only moves once the upstream writes more WAL. Idle, the upstream wrote
# its next record up to 15s later (the background writer's standby snapshot).
# So each assertion of such an error below first waits for the table to report
# stalled, then writes a WAL record.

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

CREATE TABLE add_columns (f1 INTEGER);
ALTER TABLE add_columns REPLICA IDENTITY FULL;
INSERT INTO add_columns VALUES (1);

CREATE TABLE remove_column (f1 INTEGER, f2 VARCHAR(2));
ALTER TABLE remove_column REPLICA IDENTITY FULL;
INSERT INTO remove_column VALUES (2, 'ab');

CREATE TABLE alter_column (f1 INTEGER, f2 VARCHAR(2));
ALTER TABLE alter_column REPLICA IDENTITY FULL;
INSERT INTO alter_column VALUES (2, 'ab');

CREATE TABLE alter_drop_nullability (f1 INTEGER NOT NULL);
ALTER TABLE alter_drop_nullability REPLICA IDENTITY FULL;
INSERT INTO alter_drop_nullability VALUES (1);

CREATE TABLE alter_add_nullability (f1 INTEGER);
ALTER TABLE alter_add_nullability REPLICA IDENTITY FULL;
INSERT INTO alter_add_nullability VALUES (1);

CREATE TABLE alter_drop_pk (f1 INTEGER PRIMARY KEY);
ALTER TABLE alter_drop_pk REPLICA IDENTITY FULL;
INSERT INTO alter_drop_pk VALUES (1);

CREATE TABLE alter_add_pk (f1 INTEGER);
ALTER TABLE alter_add_pk REPLICA IDENTITY FULL;
INSERT INTO alter_add_pk VALUES (1);

CREATE TABLE alter_cycle_pk (f1 INTEGER PRIMARY KEY);
ALTER TABLE alter_cycle_pk REPLICA IDENTITY FULL;
INSERT INTO alter_cycle_pk VALUES (1);

CREATE TABLE alter_cycle_pk_off (f1 INTEGER);
ALTER TABLE alter_cycle_pk_off REPLICA IDENTITY FULL;
INSERT INTO alter_cycle_pk_off VALUES (1);

CREATE TABLE alter_drop_unique (f1 INTEGER UNIQUE);
ALTER TABLE alter_drop_unique REPLICA IDENTITY FULL;
INSERT INTO alter_drop_unique VALUES (1);

CREATE TABLE alter_add_unique (f1 INTEGER);
ALTER TABLE alter_add_unique REPLICA IDENTITY FULL;
INSERT INTO alter_add_unique VALUES (1);

CREATE TABLE alter_rename_unique (f1 INTEGER UNIQUE);
ALTER TABLE alter_rename_unique REPLICA IDENTITY FULL;
INSERT INTO alter_rename_unique VALUES (1);

CREATE TABLE alter_extend_column (f1 VARCHAR(2));
ALTER TABLE alter_extend_column REPLICA IDENTITY FULL;
INSERT INTO alter_extend_column VALUES ('ab');

CREATE TABLE alter_decimal (f1 DECIMAL(5,2));
ALTER TABLE alter_decimal REPLICA IDENTITY FULL;
INSERT INTO alter_decimal VALUES (123.45);

CREATE TABLE alter_table_rename (f1 INTEGER);
ALTER TABLE alter_table_rename REPLICA IDENTITY FULL;
INSERT INTO alter_table_rename VALUES (1);

CREATE TABLE alter_table_rename_column (f1 VARCHAR(10), f2 VARCHAR(10));
ALTER TABLE alter_table_rename_column REPLICA IDENTITY FULL;
INSERT INTO alter_table_rename_column (f1, f2) VALUES ('f1_orig','f2_orig');

CREATE TABLE alter_table_change_attnum (f1 VARCHAR(10), f2 VARCHAR(10));
ALTER TABLE alter_table_change_attnum REPLICA IDENTITY FULL;
INSERT INTO alter_table_change_attnum (f1, f2) VALUES ('f1_orig','f2_orig');

CREATE TABLE alter_table_supported (f1 int, f2 int);
ALTER TABLE alter_table_supported REPLICA IDENTITY FULL;
INSERT INTO alter_table_supported (f1, f2) VALUES (1, 1);

CREATE TABLE truncate_table (f1 int, f2 int);
ALTER TABLE truncate_table REPLICA IDENTITY FULL;
INSERT INTO truncate_table (f1, f2) VALUES (1, 1);

CREATE TABLE drop_table (f1 int, f2 int);
ALTER TABLE drop_table REPLICA IDENTITY FULL;
INSERT INTO drop_table (f1, f2) VALUES (1, 1);

ANALYZE;

CREATE PUBLICATION mz_source FOR ALL TABLES;


> BEGIN
> CREATE SOURCE mz_source FROM POSTGRES CONNECTION pg (PUBLICATION 'mz_source');

> CREATE TABLE add_columns FROM SOURCE mz_source (REFERENCE add_columns);
> CREATE TABLE remove_column FROM SOURCE mz_source (REFERENCE remove_column);
> CREATE TABLE alter_column FROM SOURCE mz_source (REFERENCE alter_column);
> CREATE TABLE alter_drop_nullability FROM SOURCE mz_source (REFERENCE alter_drop_nullability);
> CREATE TABLE alter_add_nullability FROM SOURCE mz_source (REFERENCE alter_add_nullability);
> CREATE TABLE alter_drop_pk FROM SOURCE mz_source (REFERENCE alter_drop_pk);
> CREATE TABLE alter_add_pk FROM SOURCE mz_source (REFERENCE alter_add_pk);
> CREATE TABLE alter_cycle_pk FROM SOURCE mz_source (REFERENCE alter_cycle_pk);
> CREATE TABLE alter_cycle_pk_off FROM SOURCE mz_source (REFERENCE alter_cycle_pk_off);
> CREATE TABLE alter_drop_unique FROM SOURCE mz_source (REFERENCE alter_drop_unique);
> CREATE TABLE alter_add_unique FROM SOURCE mz_source (REFERENCE alter_add_unique);
> CREATE TABLE alter_rename_unique FROM SOURCE mz_source (REFERENCE alter_rename_unique);
> CREATE TABLE alter_extend_column FROM SOURCE mz_source (REFERENCE alter_extend_column);
> CREATE TABLE alter_decimal FROM SOURCE mz_source (REFERENCE alter_decimal);
> CREATE TABLE alter_table_rename FROM SOURCE mz_source (REFERENCE alter_table_rename);
> CREATE TABLE alter_table_rename_column FROM SOURCE mz_source (REFERENCE alter_table_rename_column);
> CREATE TABLE alter_table_change_attnum FROM SOURCE mz_source (REFERENCE alter_table_change_attnum);
> CREATE TABLE alter_table_supported FROM SOURCE mz_source (REFERENCE alter_table_supported);
> CREATE TABLE truncate_table FROM SOURCE mz_source (REFERENCE truncate_table);
> CREATE TABLE drop_table FROM SOURCE mz_source (REFERENCE drop_table);
> COMMIT

#
# Add column

> SELECT * FROM add_columns;
1

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER TABLE add_columns ADD COLUMN f2 varchar(2);
INSERT INTO add_columns VALUES (2, 'ab');

> SELECT * from add_columns;
1
2


#
# Remove column

> SELECT * from remove_column;
2 ab

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER TABLE remove_column DROP COLUMN f2;

> SELECT count(*) > 0 FROM mz_internal.mz_source_status_history h JOIN mz_tables t ON h.source_id = t.id WHERE t.name = 'remove_column' AND h.status = 'stalled'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
SELECT pg_logical_emit_message(false, 'mz', '');

# TODO: Back to contains:altered when https://linear.app/materializeinc/issue/SS-295 is fixed
! SELECT * from remove_column;
regex:(altered|incompatible schema change)


#
# Alter column type

> SELECT * from alter_column;
2 ab

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER TABLE alter_column ALTER COLUMN f2 TYPE CHAR(2);

> SELECT count(*) > 0 FROM mz_internal.mz_source_status_history h JOIN mz_tables t ON h.source_id = t.id WHERE t.name = 'alter_column' AND h.status = 'stalled'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
SELECT pg_logical_emit_message(false, 'mz', '');

! SELECT * from alter_column;
regex:incompatible schema change on public\.alter_column \(oid \d+\): the type of column "f2" changed upstream


#
# Drop NOT NULL

> SELECT * from alter_drop_nullability
1

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER TABLE alter_drop_nullability ALTER COLUMN f1 DROP NOT NULL;

> SELECT count(*) > 0 FROM mz_internal.mz_source_status_history h JOIN mz_tables t ON h.source_id = t.id WHERE t.name = 'alter_drop_nullability' AND h.status = 'stalled'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
SELECT pg_logical_emit_message(false, 'mz', '');

! SELECT * FROM alter_drop_nullability WHERE f1 IS NOT NULL;
regex:incompatible schema change on public\.alter_drop_nullability \(oid \d+\): the NOT NULL constraint on column "f1" was dropped upstream
hint:WITH (EXCLUDE ALL CONSTRAINTS)

# We have guaranteed that this column is not null so the optimizer eagerly
# returns the empty set.
> SELECT * FROM alter_drop_nullability WHERE f1 IS NULL;


#
# Add NOT NULL

> SELECT * from alter_add_nullability
1

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER TABLE alter_add_nullability ALTER COLUMN f1 SET NOT NULL;
INSERT INTO alter_add_nullability VALUES (1);

> SELECT * FROM alter_add_nullability;
1
1


#
# Drop PK

> SELECT * from alter_drop_pk
1

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER TABLE alter_drop_pk DROP CONSTRAINT alter_drop_pk_pkey;

> SELECT count(*) > 0 FROM mz_internal.mz_source_status_history h JOIN mz_tables t ON h.source_id = t.id WHERE t.name = 'alter_drop_pk' AND h.status = 'stalled'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
SELECT pg_logical_emit_message(false, 'mz', '');

! SELECT f1 FROM alter_drop_pk;
regex:incompatible schema change on public\.alter_drop_pk \(oid \d+\): PRIMARY KEY constraint "alter_drop_pk_pkey" \(f1\) was dropped upstream
hint:WITH (EXCLUDE CONSTRAINTS ('alter_drop_pk_pkey')) before the upstream drop


#
# Add PK

> SELECT * from alter_add_pk
1

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER TABLE alter_add_pk ADD PRIMARY KEY(f1);
INSERT INTO alter_add_pk VALUES (2);

> SELECT * FROM alter_add_pk;
1
2


#
# Cycle PK

> SELECT * from alter_cycle_pk
1

# The source's periodic schema validator reports "dropped" instead of
# "recreated" if it observes the schema between the two statements, so
# commit both atomically.
$ postgres-execute connection=postgres://postgres:postgres@postgres
BEGIN;
ALTER TABLE alter_cycle_pk DROP CONSTRAINT alter_cycle_pk_pkey;
ALTER TABLE alter_cycle_pk ADD PRIMARY KEY(f1);
COMMIT;

> SELECT count(*) > 0 FROM mz_internal.mz_source_status_history h JOIN mz_tables t ON h.source_id = t.id WHERE t.name = 'alter_cycle_pk' AND h.status = 'stalled'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
SELECT pg_logical_emit_message(false, 'mz', '');

! SELECT * FROM alter_cycle_pk;
regex:incompatible schema change on public\.alter_cycle_pk \(oid \d+\): PRIMARY KEY constraint "alter_cycle_pk_pkey" \(f1\) was renamed or recreated upstream
hint:EXCLUDE CONSTRAINTS ('alter_cycle_pk_pkey')


#
# Cycle PK off (no pk, pk, no pk)


> SELECT * from alter_cycle_pk_off
1

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER TABLE alter_cycle_pk_off ADD PRIMARY KEY(f1);
ALTER TABLE alter_cycle_pk_off DROP CONSTRAINT alter_cycle_pk_off_pkey;
INSERT INTO alter_cycle_pk_off VALUES (1);

> SELECT * FROM alter_cycle_pk_off;
1
1


#
# Drop unique

> SELECT * from alter_drop_unique
1

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER TABLE alter_drop_unique DROP CONSTRAINT alter_drop_unique_f1_key;

> SELECT count(*) > 0 FROM mz_internal.mz_source_status_history h JOIN mz_tables t ON h.source_id = t.id WHERE t.name = 'alter_drop_unique' AND h.status = 'stalled'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
SELECT pg_logical_emit_message(false, 'mz', '');

! SELECT f1 FROM alter_drop_unique;
regex:incompatible schema change on public\.alter_drop_unique \(oid \d+\): UNIQUE constraint "alter_drop_unique_f1_key" \(f1\) was dropped upstream
hint:WITH (EXCLUDE CONSTRAINTS ('alter_drop_unique_f1_key')) before the upstream drop

# The same hint is surfaced in the table's status.
> SELECT details->'hints'->>0 = E'To keep ingesting without this constraint, recreate the table in a new versioned schema, then swap your views to the new table:\n  CREATE SCHEMA v2;\n  CREATE TABLE v2."alter_drop_unique"\n  FROM SOURCE <source> (REFERENCE "public"."alter_drop_unique");\nTo make a planned constraint drop a non-event, create the table with WITH (EXCLUDE CONSTRAINTS (''alter_drop_unique_f1_key'')) before the upstream drop.'
  FROM mz_internal.mz_source_statuses WHERE name = 'alter_drop_unique'
true


#
# Rename unique

> SELECT * from alter_rename_unique
1

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER TABLE alter_rename_unique RENAME CONSTRAINT alter_rename_unique_f1_key TO alter_rename_unique_f1_key_v2;

> SELECT count(*) > 0 FROM mz_internal.mz_source_status_history h JOIN mz_tables t ON h.source_id = t.id WHERE t.name = 'alter_rename_unique' AND h.status = 'stalled'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
SELECT pg_logical_emit_message(false, 'mz', '');

! SELECT f1 FROM alter_rename_unique;
regex:incompatible schema change on public\.alter_rename_unique \(oid \d+\): UNIQUE constraint "alter_rename_unique_f1_key" \(f1\) was renamed or recreated upstream
hint:WITH (EXCLUDE CONSTRAINTS ('alter_rename_unique_f1_key')) before the upstream drop


#
# Add unique
> SELECT * from alter_add_unique
1

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER TABLE alter_add_unique ADD UNIQUE(f1);
INSERT INTO alter_add_unique VALUES (2);

> SELECT * FROM alter_add_unique;
1
2


#
# Extend column


> SELECT * from alter_extend_column
ab

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER TABLE alter_extend_column ALTER COLUMN f1 TYPE VARCHAR(20);

> SELECT count(*) > 0 FROM mz_internal.mz_source_status_history h JOIN mz_tables t ON h.source_id = t.id WHERE t.name = 'alter_extend_column' AND h.status = 'stalled'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
SELECT pg_logical_emit_message(false, 'mz', '');

! SELECT * FROM alter_extend_column;
regex:incompatible schema change on public\.alter_extend_column \(oid \d+\): the type of column "f1" changed upstream


#
# Alter decimal
> SELECT * from alter_decimal
123.45

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER TABLE alter_decimal ALTER COLUMN f1 TYPE DECIMAL(6,1);

> SELECT count(*) > 0 FROM mz_internal.mz_source_status_history h JOIN mz_tables t ON h.source_id = t.id WHERE t.name = 'alter_decimal' AND h.status = 'stalled'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
SELECT pg_logical_emit_message(false, 'mz', '');

! SELECT * FROM alter_decimal;
regex:incompatible schema change on public\.alter_decimal \(oid \d+\): the type of column "f1" changed upstream
