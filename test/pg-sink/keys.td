# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# How a Postgres sink identifies rows: the shapes a key can take, what each
# becomes in the target table, and that every key moves from one state to the
# next with a single row operation.
#
# `pgsink_keys.indexes` lists the indexes of each target table. Row operations
# are recorded by a trigger into `pgsink_keys.ops`, which is only read after a
# single statement's change has arrived, because how several statements are
# split over the sink's transactions is not deterministic.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_keys CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_keys;
CREATE VIEW pgsink_keys.indexes AS SELECT t.relname::text AS tbl, ic.relname::text AS idx, i.indisprimary AS is_primary, i.indisunique AS is_unique, (SELECT string_agg(a.attname, ',' ORDER BY k.ord) FROM unnest(i.indkey) WITH ORDINALITY k(attnum, ord) JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum) AS cols FROM pg_index i JOIN pg_class t ON t.oid = i.indrelid JOIN pg_class ic ON ic.oid = i.indexrelid JOIN pg_namespace n ON n.oid = t.relnamespace WHERE n.nspname = 'pgsink_keys';
CREATE VIEW pgsink_keys.cols AS SELECT c.relname::text AS tbl, a.attnum AS pos, a.attname::text AS col, format_type(a.atttypid, a.atttypmod) AS typ, a.attnotnull AS not_null FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'pgsink_keys' AND a.attnum > 0 AND NOT a.attisdropped;
CREATE TABLE pgsink_keys.ops (seq bigserial, tbl text, op text, r text);
CREATE FUNCTION pgsink_keys.log_op() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF TG_OP = 'DELETE' THEN INSERT INTO pgsink_keys.ops (tbl, op, r) VALUES (TG_TABLE_NAME, TG_OP, OLD::text); ELSE INSERT INTO pgsink_keys.ops (tbl, op, r) VALUES (TG_TABLE_NAME, TG_OP, NEW::text); END IF; RETURN NULL; END $$;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

# A key has to name columns of the relation, once each, and has to be a
# unique key of it unless the user says NOT ENFORCED.

> CREATE TABLE keys_single (k int NOT NULL, v text)

! CREATE SINK keys_bad
  IN CLUSTER ${arg.single-replica-cluster}
  FROM keys_single
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_keys', TABLE = 'bad')
  KEY (missing) NOT ENFORCED
contains:column referenced in KEY does not exist: missing

! CREATE SINK keys_bad
  IN CLUSTER ${arg.single-replica-cluster}
  FROM keys_single
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_keys', TABLE = 'bad')
  KEY (k, k) NOT ENFORCED
contains:duplicate column referenced in KEY: k

! CREATE SINK keys_bad
  IN CLUSTER ${arg.single-replica-cluster}
  FROM keys_single
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_keys', TABLE = 'bad')
  KEY (k)
contains:upsert key could not be validated as unique

# A key of one non-nullable column becomes the primary key.

> INSERT INTO keys_single VALUES (1, 'one'), (2, 'two'), (3, 'three')

> CREATE SINK keys_single_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM keys_single
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_keys', TABLE = 'single')
  KEY (k) NOT ENFORCED

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT k, v FROM pgsink_keys.single
1 one
2 two
3 three

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT idx, is_primary, is_unique, cols FROM pgsink_keys.indexes WHERE tbl = 'single'
single_pkey true true k

$ postgres-execute connection=postgres://postgres:postgres@postgres
CREATE TRIGGER log_op AFTER INSERT OR UPDATE OR DELETE ON pgsink_keys.single FOR EACH ROW EXECUTE FUNCTION pgsink_keys.log_op();

# An update is one UPDATE of the row, not a delete and an insert.

> UPDATE keys_single SET v = 'uno' WHERE k = 1

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT k, v FROM pgsink_keys.single
1 uno
2 two
3 three

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT op, r FROM pgsink_keys.ops WHERE tbl = 'single'
UPDATE (1,uno)

# An update of the key column is a delete of the old key and an insert of the
# new one.

$ postgres-execute connection=postgres://postgres:postgres@postgres
DELETE FROM pgsink_keys.ops;

> UPDATE keys_single SET k = 30 WHERE k = 3

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT k, v FROM pgsink_keys.single
1 uno
2 two
30 three

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT op, r FROM pgsink_keys.ops WHERE tbl = 'single'
DELETE (3,three)
INSERT (30,three)

# Two rows swap keys in one statement. Each key exists before and after, so
# each row is updated in place. Deleting and reinserting them would depend on
# the order PostgreSQL ran the two in, and fail the primary key in one of the
# orders.

$ postgres-execute connection=postgres://postgres:postgres@postgres
DELETE FROM pgsink_keys.ops;

> UPDATE keys_single SET k = 3 - k WHERE k IN (1, 2)

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT k, v FROM pgsink_keys.single
1 two
2 uno
30 three

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT op, r FROM pgsink_keys.ops WHERE tbl = 'single'
UPDATE (1,two)
UPDATE (2,uno)

# A key deleted and later inserted again, over several statements.

> DELETE FROM keys_single WHERE k = 30

> INSERT INTO keys_single VALUES (30, 'thirty')

> UPDATE keys_single SET v = 'thirty again' WHERE k = 30

> DELETE FROM keys_single WHERE k = 1

> INSERT INTO keys_single VALUES (4, 'four')

> DELETE FROM keys_single WHERE k = 4

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT k, v FROM pgsink_keys.single
2 uno
30 "thirty again"

# A key of several columns, named in an order other than the relation's.

> CREATE TABLE keys_composite (v text, b int NOT NULL, a int NOT NULL)

> INSERT INTO keys_composite VALUES ('x', 1, 1), ('y', 2, 1), ('z', 1, 2)

> CREATE SINK keys_composite_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM keys_composite
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_keys', TABLE = 'composite')
  KEY (a, b) NOT ENFORCED

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b, v FROM pgsink_keys.composite
1 1 x
1 2 y
2 1 z

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT idx, is_primary, is_unique, cols FROM pgsink_keys.indexes WHERE tbl = 'composite'
composite_pkey true true a,b

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT col FROM pgsink_keys.cols WHERE tbl = 'composite' ORDER BY pos
v
b
a

> UPDATE keys_composite SET v = 'y2' WHERE a = 1 AND b = 2

> DELETE FROM keys_composite WHERE a = 1 AND b = 1

> INSERT INTO keys_composite VALUES ('w', 2, 2)

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b, v FROM pgsink_keys.composite
1 2 y2
2 1 z
2 2 w

# A key that is the whole row. Any change to a row makes it a different key,
# so rows are only ever inserted and deleted.

> CREATE TABLE keys_whole (a int NOT NULL, b int NOT NULL)

> INSERT INTO keys_whole VALUES (1, 1), (1, 2), (2, 1)

> CREATE SINK keys_whole_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM keys_whole
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_keys', TABLE = 'whole')
  KEY (a, b) NOT ENFORCED

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_keys.whole
1 1
1 2
2 1

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT idx, is_primary, is_unique, cols FROM pgsink_keys.indexes WHERE tbl = 'whole'
whole_pkey true true a,b

$ postgres-execute connection=postgres://postgres:postgres@postgres
CREATE TRIGGER log_op AFTER INSERT OR UPDATE OR DELETE ON pgsink_keys.whole FOR EACH ROW EXECUTE FUNCTION pgsink_keys.log_op();

> UPDATE keys_whole SET b = 3 WHERE a = 2

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_keys.whole
1 1
1 2
2 3

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT op, r FROM pgsink_keys.ops WHERE tbl = 'whole'
DELETE (2,1)
INSERT (2,3)

> DELETE FROM keys_whole WHERE a = 1

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_keys.whole
2 3

# Keys of types other than integers. One relation feeds five sinks, each
# keyed on a different column.

> CREATE TABLE keys_typed (
    kt text NOT NULL,
    ku uuid NOT NULL,
    kn numeric NOT NULL,
    kz timestamptz NOT NULL,
    kb bytea NOT NULL,
    v int
  )

> INSERT INTO keys_typed VALUES
  ('a', '00000000-0000-0000-0000-000000000001', 1.5, '2024-01-01 00:00:00+00', '\x01', 1),
  ('A', '00000000-0000-0000-0000-000000000002', 2.5, '2024-01-02 00:00:00+00', '\x02', 2),
  ('', '00000000-0000-0000-0000-000000000003', -1, '1970-01-01 00:00:00+00', '\x', 3)

> CREATE SINK keys_typed_kt
  IN CLUSTER ${arg.single-replica-cluster}
  FROM keys_typed
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_keys', TABLE = 'typed_kt')
  KEY (kt) NOT ENFORCED

> CREATE SINK keys_typed_ku
  IN CLUSTER ${arg.single-replica-cluster}
  FROM keys_typed
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_keys', TABLE = 'typed_ku')
  KEY (ku) NOT ENFORCED

> CREATE SINK keys_typed_kn
  IN CLUSTER ${arg.single-replica-cluster}
  FROM keys_typed
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_keys', TABLE = 'typed_kn')
  KEY (kn) NOT ENFORCED

> CREATE SINK keys_typed_kz
  IN CLUSTER ${arg.single-replica-cluster}
  FROM keys_typed
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_keys', TABLE = 'typed_kz')
  KEY (kz) NOT ENFORCED

> CREATE SINK keys_typed_kb
  IN CLUSTER ${arg.single-replica-cluster}
  FROM keys_typed
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_keys', TABLE = 'typed_kb')
  KEY (kb) NOT ENFORCED

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT tbl, cols FROM pgsink_keys.indexes WHERE tbl LIKE 'typed_%' AND is_primary
typed_kt kt
typed_ku ku
typed_kn kn
typed_kz kz
typed_kb kb

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT (SELECT count(*) FROM pgsink_keys.typed_kt), (SELECT count(*) FROM pgsink_keys.typed_ku), (SELECT count(*) FROM pgsink_keys.typed_kn), (SELECT count(*) FROM pgsink_keys.typed_kz), (SELECT count(*) FROM pgsink_keys.typed_kb)
3 3 3 3 3

> UPDATE keys_typed SET v = v + 10 WHERE kt = 'a'

> DELETE FROM keys_typed WHERE kt = 'A'

> UPDATE keys_typed SET v = NULL WHERE kt = ''

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT kt, v FROM pgsink_keys.typed_kt
"" <null>
a 11

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT ku, v FROM pgsink_keys.typed_ku
00000000-0000-0000-0000-000000000001 11
00000000-0000-0000-0000-000000000003 <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT kn::text, v FROM pgsink_keys.typed_kn
-1 <null>
1.5 11

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT (kz AT TIME ZONE 'UTC')::text, v FROM pgsink_keys.typed_kz
"1970-01-01 00:00:00" <null>
"2024-01-01 00:00:00" 11

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT encode(kb, 'hex'), v FROM pgsink_keys.typed_kb
"" <null>
01 11

# A key on a nullable column. A primary key cannot hold NULL, and a unique
# index would let any number of NULL keys in, so the target gets a plain
# index on the key and the column stays nullable.

> CREATE TABLE keys_nullable (k int, v text)

> INSERT INTO keys_nullable VALUES (NULL, 'null key'), (1, 'one'), (2, 'two')

> CREATE SINK keys_nullable_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM keys_nullable
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_keys', TABLE = 'nullable')
  KEY (k) NOT ENFORCED

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT k, v FROM pgsink_keys.nullable
<null> "null key"
1 one
2 two

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT idx, is_primary, is_unique, cols FROM pgsink_keys.indexes WHERE tbl = 'nullable'
nullable_mz_key_idx false false k

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT col, typ, not_null FROM pgsink_keys.cols WHERE tbl = 'nullable'
k integer false
v text false

$ postgres-execute connection=postgres://postgres:postgres@postgres
CREATE TRIGGER log_op AFTER INSERT OR UPDATE OR DELETE ON pgsink_keys.nullable FOR EACH ROW EXECUTE FUNCTION pgsink_keys.log_op();

# NULL is one key. Its row is found and updated in place, and no other row is
# touched.

> UPDATE keys_nullable SET v = 'null key, updated' WHERE k IS NULL

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT k, v FROM pgsink_keys.nullable
<null> "null key, updated"
1 one
2 two

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT op, r FROM pgsink_keys.ops WHERE tbl = 'nullable'
UPDATE "(,\"null key, updated\")"

# A key that is not NULL is matched as before, next to the NULL one.

$ postgres-execute connection=postgres://postgres:postgres@postgres
DELETE FROM pgsink_keys.ops;

> UPDATE keys_nullable SET v = 'uno' WHERE k = 1

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT k, v FROM pgsink_keys.nullable
<null> "null key, updated"
1 uno
2 two

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT op, r FROM pgsink_keys.ops WHERE tbl = 'nullable'
UPDATE (1,uno)

# The NULL key is deleted, and only it.

$ postgres-execute connection=postgres://postgres:postgres@postgres
DELETE FROM pgsink_keys.ops;

> DELETE FROM keys_nullable WHERE k IS NULL

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT k, v FROM pgsink_keys.nullable
1 uno
2 two

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT op, r FROM pgsink_keys.ops WHERE tbl = 'nullable'
DELETE "(,\"null key, updated\")"

# It is inserted again.

> INSERT INTO keys_nullable VALUES (NULL, 'null key again')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT k, v FROM pgsink_keys.nullable
<null> "null key again"
1 uno
2 two

# The key moves from NULL to a value, which deletes the NULL key and inserts
# the new one, and then back.

$ postgres-execute connection=postgres://postgres:postgres@postgres
DELETE FROM pgsink_keys.ops;

> UPDATE keys_nullable SET k = 5 WHERE k IS NULL

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT k, v FROM pgsink_keys.nullable
1 uno
2 two
5 "null key again"

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT op, r FROM pgsink_keys.ops WHERE tbl = 'nullable'
DELETE "(,\"null key again\")"
INSERT "(5,\"null key again\")"

> UPDATE keys_nullable SET k = NULL WHERE k = 5

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT k, v FROM pgsink_keys.nullable
<null> "null key again"
1 uno
2 two

# A key of two columns, one of them nullable. (1, NULL) and (1, 2) are
# different keys, and a NULL in one must not match the other.

> CREATE TABLE keys_part_nullable (a int NOT NULL, b int, v text)

> INSERT INTO keys_part_nullable VALUES (1, NULL, 'x'), (1, 2, 'y'), (2, NULL, 'z')

> CREATE SINK keys_part_nullable_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM keys_part_nullable
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_keys', TABLE = 'part_nullable')
  KEY (a, b) NOT ENFORCED

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b, v FROM pgsink_keys.part_nullable
1 <null> x
1 2 y
2 <null> z

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT idx, is_primary, is_unique, cols FROM pgsink_keys.indexes WHERE tbl = 'part_nullable'
part_nullable_mz_key_idx false false a,b

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT col, typ, not_null FROM pgsink_keys.cols WHERE tbl = 'part_nullable'
a integer true
b integer false
v text false

> UPDATE keys_part_nullable SET v = 'x2' WHERE a = 1 AND b IS NULL

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b, v FROM pgsink_keys.part_nullable
1 <null> x2
1 2 y
2 <null> z

> UPDATE keys_part_nullable SET v = 'y2' WHERE a = 1 AND b = 2

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b, v FROM pgsink_keys.part_nullable
1 <null> x2
1 2 y2
2 <null> z

> DELETE FROM keys_part_nullable WHERE a = 1 AND b IS NULL

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b, v FROM pgsink_keys.part_nullable
1 2 y2
2 <null> z

> DELETE FROM keys_part_nullable WHERE a = 1 AND b = 2

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b, v FROM pgsink_keys.part_nullable
2 <null> z

# A relation with a unique key of its own is keyed on it when the sink names
# no key.

> CREATE MATERIALIZED VIEW keys_grouped AS
  SELECT k % 2 AS parity, count(*) AS n FROM keys_single GROUP BY k % 2

> CREATE SINK keys_grouped_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM keys_grouped
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_keys', TABLE = 'grouped')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT parity, n FROM pgsink_keys.grouped
0 2

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT idx, is_primary, is_unique, cols FROM pgsink_keys.indexes WHERE tbl = 'grouped'
grouped_pkey true true parity

> INSERT INTO keys_single VALUES (7, 'seven'), (8, 'eight')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT parity, n FROM pgsink_keys.grouped
0 3
1 1

> CREATE MATERIALIZED VIEW keys_distinct AS SELECT DISTINCT k % 2 AS parity FROM keys_single

> CREATE SINK keys_distinct_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM keys_distinct
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_keys', TABLE = 'distinct_parity')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT parity FROM pgsink_keys.distinct_parity
0
1

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT idx, is_primary, is_unique, cols FROM pgsink_keys.indexes WHERE tbl = 'distinct_parity'
distinct_parity_pkey true true parity

# A relation with no key, sunk without one, gets no index at all.

> CREATE SINK keys_none_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM keys_single
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_keys', TABLE = 'no_key')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT k, v FROM pgsink_keys.no_key
2 uno
7 seven
8 eight
30 "thirty again"

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT count(*) FROM pgsink_keys.indexes WHERE tbl = 'no_key'
0

# No sink in this file may have stalled along the way.

> SELECT s.name, h.status, h.error FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id WHERE s.name LIKE 'keys_%' AND h.status = 'stalled'
