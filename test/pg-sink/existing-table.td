# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# A sink only creates its target table if there is none. A table that is
# already there is used as it is, so a user can shape the target: add
# columns, choose wider types, declare constraints. A table the relation
# cannot be written to has to surface PostgreSQL's error on the sink.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_existing CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_existing;
CREATE TABLE pgsink_existing.with_pk (a int PRIMARY KEY, b text);
CREATE TABLE pgsink_existing.without_pk (a int NOT NULL, b text);
CREATE TABLE pgsink_existing.extra (a int PRIMARY KEY, b text, note text, c2 int DEFAULT 7, created timestamptz NOT NULL DEFAULT now());
CREATE TABLE pgsink_existing.extra_keyless (note text, b text, a int, c2 int DEFAULT 7);
CREATE TABLE pgsink_existing.reordered (b text, a int PRIMARY KEY);
CREATE TABLE pgsink_existing.wider (a bigint PRIMARY KEY, b varchar(100));
CREATE TABLE pgsink_existing.missing_column (a int PRIMARY KEY);
CREATE TABLE pgsink_existing.required_column (a int PRIMARY KEY, b text, must text NOT NULL);
CREATE TABLE pgsink_existing.narrower (a int PRIMARY KEY, b varchar(2));
CREATE TABLE pgsink_existing.other_type (a int PRIMARY KEY, b int);
CREATE TABLE pgsink_existing.checked (a int PRIMARY KEY, b text CONSTRAINT no_two CHECK (b <> 'two'));
CREATE TABLE pgsink_existing.parent (a int PRIMARY KEY);
INSERT INTO pgsink_existing.parent VALUES (1);
CREATE TABLE pgsink_existing.child (a int PRIMARY KEY REFERENCES pgsink_existing.parent (a), b text);

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

> CREATE TABLE existing_t (a int NOT NULL, b text)

> INSERT INTO existing_t VALUES (1, 'one'), (2, 'two')

# Tables the relation fits into.

> CREATE SINK existing_with_pk_snk IN CLUSTER ${arg.single-replica-cluster} FROM existing_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_existing', TABLE = 'with_pk') KEY (a) NOT ENFORCED
> CREATE SINK existing_without_pk_snk IN CLUSTER ${arg.single-replica-cluster} FROM existing_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_existing', TABLE = 'without_pk') KEY (a) NOT ENFORCED
> CREATE SINK existing_extra_snk IN CLUSTER ${arg.single-replica-cluster} FROM existing_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_existing', TABLE = 'extra') KEY (a) NOT ENFORCED
> CREATE SINK existing_extra_keyless_snk IN CLUSTER ${arg.single-replica-cluster} FROM existing_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_existing', TABLE = 'extra_keyless')
> CREATE SINK existing_reordered_snk IN CLUSTER ${arg.single-replica-cluster} FROM existing_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_existing', TABLE = 'reordered') KEY (a) NOT ENFORCED
> CREATE SINK existing_wider_snk IN CLUSTER ${arg.single-replica-cluster} FROM existing_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_existing', TABLE = 'wider') KEY (a) NOT ENFORCED

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_existing.with_pk
1 one
2 two

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_existing.without_pk
1 one
2 two

# Columns the sink does not know about take their defaults.

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b, note, c2, created IS NOT NULL FROM pgsink_existing.extra
1 one <null> 7 true
2 two <null> 7 true

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b, note, c2 FROM pgsink_existing.extra_keyless
1 one <null> 7
2 two <null> 7

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_existing.reordered
1 one
2 two

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b, pg_typeof(a)::text, pg_typeof(b)::text FROM pgsink_existing.wider
1 one bigint "character varying"
2 two bigint "character varying"

# The sink did not add an index or a primary key to a table it did not
# create.

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT t.relname::text, count(i.indexrelid) FROM pg_class t LEFT JOIN pg_index i ON i.indrelid = t.oid WHERE t.oid IN ('pgsink_existing.with_pk'::regclass, 'pgsink_existing.without_pk'::regclass, 'pgsink_existing.extra_keyless'::regclass) GROUP BY t.relname
with_pk 1
without_pk 0
extra_keyless 0

# The user fills in a column of their own. An update from Materialize changes
# the row in place and leaves that column alone, and a delete removes the row
# whatever it holds.

$ postgres-execute connection=postgres://postgres:postgres@postgres
UPDATE pgsink_existing.extra SET note = 'mine', c2 = 8;
UPDATE pgsink_existing.extra_keyless SET note = 'mine', c2 = 8;

> UPDATE existing_t SET b = 'uno' WHERE a = 1

> DELETE FROM existing_t WHERE a = 2

> INSERT INTO existing_t VALUES (3, 'three')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b, note, c2 FROM pgsink_existing.extra
1 uno mine 8
3 three <null> 7

# Without a key an update is a delete and an insert, so the new row starts
# from the defaults.

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b, note, c2 FROM pgsink_existing.extra_keyless
1 uno <null> 7
3 three <null> 7

# A keyed sink keeps one row per key in a table that has no primary key to
# enforce it.

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_existing.without_pk
1 uno
3 three

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT (SELECT count(*) FROM pgsink_existing.with_pk), (SELECT count(*) FROM pgsink_existing.reordered), (SELECT count(*) FROM pgsink_existing.wider)
2 2 2

> SELECT s.name, h.error FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id WHERE s.name LIKE 'existing_%' AND h.status = 'stalled'

# Tables the relation does not fit into. Each sink reports what PostgreSQL
# said.

> CREATE SINK unfit_missing_column_snk IN CLUSTER ${arg.single-replica-cluster} FROM existing_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_existing', TABLE = 'missing_column') KEY (a) NOT ENFORCED
> CREATE SINK unfit_required_column_snk IN CLUSTER ${arg.single-replica-cluster} FROM existing_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_existing', TABLE = 'required_column') KEY (a) NOT ENFORCED
> CREATE SINK unfit_narrower_snk IN CLUSTER ${arg.single-replica-cluster} FROM existing_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_existing', TABLE = 'narrower') KEY (a) NOT ENFORCED
> CREATE SINK unfit_other_type_snk IN CLUSTER ${arg.single-replica-cluster} FROM existing_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_existing', TABLE = 'other_type') KEY (a) NOT ENFORCED

> SELECT s.name,
    bool_or(h.error ~ 'column "?b"? (of relation "missing_column" )?does not exist'),
    bool_or(h.error ~ 'null value in column "must"'),
    bool_or(h.error ~ 'value too long for type character varying\(2\)'),
    bool_or(h.error ~ 'column "b" is of type integer but expression is of type text')
  FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id
  WHERE s.name LIKE 'unfit_%' AND h.status = 'stalled'
  GROUP BY s.name
unfit_missing_column_snk true false false false
unfit_required_column_snk false true false false
unfit_narrower_snk false false true false
unfit_other_type_snk false false false true

# Nothing of a failed window stays behind.

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT (SELECT count(*) FROM pgsink_existing.missing_column), (SELECT count(*) FROM pgsink_existing.required_column), (SELECT count(*) FROM pgsink_existing.narrower), (SELECT count(*) FROM pgsink_existing.other_type)
0 0 0 0

# Once the table is changed to fit, the sink starts by itself.

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER TABLE pgsink_existing.missing_column ADD COLUMN b text;
ALTER TABLE pgsink_existing.required_column ALTER COLUMN must DROP NOT NULL;
ALTER TABLE pgsink_existing.narrower ALTER COLUMN b TYPE text;
ALTER TABLE pgsink_existing.other_type ALTER COLUMN b TYPE text;

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'missing_column', a, b FROM pgsink_existing.missing_column UNION ALL SELECT 'required_column', a, b FROM pgsink_existing.required_column UNION ALL SELECT 'narrower', a, b FROM pgsink_existing.narrower UNION ALL SELECT 'other_type', a, b FROM pgsink_existing.other_type
missing_column 1 uno
missing_column 3 three
required_column 1 uno
required_column 3 three
narrower 1 uno
narrower 3 three
other_type 1 uno
other_type 3 three

> SELECT s.name, st.status FROM mz_sinks s JOIN mz_internal.mz_sink_statuses st ON st.id = s.id WHERE s.name LIKE 'unfit_%'
unfit_missing_column_snk running
unfit_required_column_snk running
unfit_narrower_snk running
unfit_other_type_snk running

# Constraints the user declared are enforced against the sink's writes. A row
# that violates one halts the sink, and it resumes when the constraint is
# dropped or satisfied.

> INSERT INTO existing_t VALUES (2, 'two')

> CREATE SINK constrained_checked_snk IN CLUSTER ${arg.single-replica-cluster} FROM existing_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_existing', TABLE = 'checked') KEY (a) NOT ENFORCED
> CREATE SINK constrained_child_snk IN CLUSTER ${arg.single-replica-cluster} FROM existing_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_existing', TABLE = 'child') KEY (a) NOT ENFORCED

> SELECT s.name,
    bool_or(h.error ~ 'violates check constraint "no_two"'),
    bool_or(h.error ~ 'violates foreign key constraint')
  FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id
  WHERE s.name LIKE 'constrained_%' AND h.status = 'stalled'
  GROUP BY s.name
constrained_checked_snk true false
constrained_child_snk false true

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER TABLE pgsink_existing.checked DROP CONSTRAINT no_two;
INSERT INTO pgsink_existing.parent VALUES (2), (3);

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'checked', a, b FROM pgsink_existing.checked UNION ALL SELECT 'child', a, b FROM pgsink_existing.child
checked 1 uno
checked 2 two
checked 3 three
child 1 uno
child 2 two
child 3 three

> SELECT s.name, st.status FROM mz_sinks s JOIN mz_internal.mz_sink_statuses st ON st.id = s.id WHERE s.name LIKE 'constrained_%'
constrained_checked_snk running
constrained_child_snk running
