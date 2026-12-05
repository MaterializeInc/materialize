# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Every column type a Postgres sink supports, written through the sink and
# read back from PostgreSQL.
#
# Each group of types has one table and two sinks. The keyed sink's target is
# checked value by value, as PostgreSQL renders it. The keyless sink goes
# through different apply statements, so its target is then checked to hold
# exactly the same rows with `pgsink_types.diff`, which compares the text of
# whole rows and returns the number that differ.

$ set-arg-default single-replica-cluster=quickstart

# The sink's own sessions run in a time zone far from UTC, which must not
# shift any timestamp.

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_types CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_types;
ALTER ROLE postgres SET TimeZone = 'Pacific/Auckland';
CREATE VIEW pgsink_types.cols AS SELECT c.relname::text AS tbl, a.attnum AS pos, a.attname::text AS col, format_type(a.atttypid, a.atttypmod) AS typ, a.attnotnull AS not_null FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'pgsink_types' AND a.attnum > 0 AND NOT a.attisdropped;
CREATE FUNCTION pgsink_types.diff(a regclass, b regclass) RETURNS bigint LANGUAGE plpgsql AS $$ DECLARE n bigint; BEGIN EXECUTE format('SELECT count(*) FROM ((SELECT t::text FROM %s t EXCEPT ALL SELECT t::text FROM %s t) UNION ALL (SELECT t::text FROM %s t EXCEPT ALL SELECT t::text FROM %s t)) d', a, b, b, a) INTO n; RETURN n; END $$;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

# Integers and booleans, at both ends of their ranges.

> CREATE TABLE types_int (id int NOT NULL, i2 int2, i4 int4, i8 int8, b bool)

> INSERT INTO types_int VALUES
  (1, -32768, -2147483648, -9223372036854775808, true),
  (2, 32767, 2147483647, 9223372036854775807, false),
  (3, 0, 0, 0, NULL),
  (4, NULL, NULL, NULL, NULL)

> CREATE SINK types_int_keyed
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_int
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'int_keyed')
  KEY (id) NOT ENFORCED

> CREATE SINK types_int_keyless
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_int
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'int_keyless')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT col, typ, not_null FROM pgsink_types.cols WHERE tbl = 'int_keyed'
id integer true
i2 smallint false
i4 integer false
i8 bigint false
b boolean false

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, i2, i4, i8, b FROM pgsink_types.int_keyed
1 -32768 -2147483648 -9223372036854775808 true
2 32767 2147483647 9223372036854775807 false
3 0 0 0 <null>
4 <null> <null> <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.int_keyed', 'pgsink_types.int_keyless')
0

> UPDATE types_int SET i8 = NULL, b = false WHERE id = 1

> DELETE FROM types_int WHERE id = 2

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, i2, i4, i8, b FROM pgsink_types.int_keyed
1 -32768 -2147483648 <null> false
3 0 0 0 <null>
4 <null> <null> <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.int_keyed', 'pgsink_types.int_keyless')
0

# Floats, including the values that have no decimal form.

> CREATE TABLE types_float (id int NOT NULL, f4 float4, f8 float8)

> INSERT INTO types_float VALUES
  (1, 'NaN', 'NaN'),
  (2, 'Infinity', 'Infinity'),
  (3, '-Infinity', '-Infinity'),
  (4, '-0', '-0'),
  (5, '1e-45', '5e-324'),
  (6, '3.4028235e38', '1.7976931348623157e308'),
  (7, 1.5, -2.25),
  (8, NULL, NULL)

> CREATE SINK types_float_keyed
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_float
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'float_keyed')
  KEY (id) NOT ENFORCED

> CREATE SINK types_float_keyless
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_float
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'float_keyless')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT col, typ, not_null FROM pgsink_types.cols WHERE tbl = 'float_keyed'
id integer true
f4 real false
f8 "double precision" false

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, f4::text, f8::text FROM pgsink_types.float_keyed
1 NaN NaN
2 Infinity Infinity
3 -Infinity -Infinity
4 -0 -0
5 1e-45 5e-324
6 3.4028235e+38 1.7976931348623157e+308
7 1.5 -2.25
8 <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.float_keyed', 'pgsink_types.float_keyless')
0

> UPDATE types_float SET f8 = 'NaN' WHERE id = 7

> DELETE FROM types_float WHERE id IN (1, 4)

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, f4::text, f8::text FROM pgsink_types.float_keyed
2 Infinity Infinity
3 -Infinity -Infinity
5 1e-45 5e-324
6 3.4028235e+38 1.7976931348623157e+308
7 1.5 NaN
8 <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.float_keyed', 'pgsink_types.float_keyless')
0

# Numerics, with and without a scale, up to the 39 digits Materialize holds.

> CREATE TABLE types_numeric (id int NOT NULL, nu numeric, ns numeric(38, 10))

> INSERT INTO types_numeric VALUES
  (1, 0, 0),
  (2, 1.5, 1.5),
  (3, -12345678901234567890.123456789, -1234567890123456789012345678.0123456789),
  (4, 999999999999999999999999999999999999999, 9999999999999999999999999999.9999999999),
  (5, 0.000000000000000000000000000000000000001, 0.0000000001),
  (6, 'NaN', 'NaN'),
  (7, NULL, NULL)

> CREATE SINK types_numeric_keyed
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_numeric
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'numeric_keyed')
  KEY (id) NOT ENFORCED

> CREATE SINK types_numeric_keyless
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_numeric
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'numeric_keyless')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT col, typ, not_null FROM pgsink_types.cols WHERE tbl = 'numeric_keyed'
id integer true
nu numeric false
ns numeric(39,10) false

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, nu::text, ns::text FROM pgsink_types.numeric_keyed
1 0 0.0000000000
2 1.5 1.5000000000
3 -12345678901234567890.123456789 -1234567890123456789012345678.0123456789
4 999999999999999999999999999999999999999 9999999999999999999999999999.9999999999
5 0.000000000000000000000000000000000000001 0.0000000001
6 NaN NaN
7 <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.numeric_keyed', 'pgsink_types.numeric_keyless')
0

> UPDATE types_numeric SET nu = -0.5 WHERE id = 6

> DELETE FROM types_numeric WHERE id = 4

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, nu::text, ns::text FROM pgsink_types.numeric_keyed
1 0 0.0000000000
2 1.5 1.5000000000
3 -12345678901234567890.123456789 -1234567890123456789012345678.0123456789
5 0.000000000000000000000000000000000000001 0.0000000001
6 -0.5 NaN
7 <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.numeric_keyed', 'pgsink_types.numeric_keyless')
0

# Text. The empty string is not NULL, and nothing is escaped or cut short.
# The last value is larger than the chunks the sink hands to COPY.

> CREATE TABLE types_text (id int NOT NULL, t text)

> INSERT INTO types_text VALUES
  (1, ''),
  (2, NULL),
  (3, 'héllo wörld ✓ 日本語 🎉'),
  (4, 'tab' || chr(9) || 'nl' || chr(10) || 'cr' || chr(13) || 'bs\ quote'' dq"'),
  (5, '\N'),
  (6, ' leading and trailing '),
  (7, repeat('x', 5000000))

> CREATE SINK types_text_keyed
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_text
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'text_keyed')
  KEY (id) NOT ENFORCED

> CREATE SINK types_text_keyless
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_text
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'text_keyless')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT col, typ, not_null FROM pgsink_types.cols WHERE tbl = 'text_keyed'
id integer true
t text false

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, t FROM pgsink_types.text_keyed WHERE id < 7
1 ""
2 <null>
3 "héllo wörld ✓ 日本語 🎉"
4 "tab\tnl\ncr\rbs\\ quote' dq\""
5 "\\N"
6 " leading and trailing "

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, length(t), md5(t) FROM pgsink_types.text_keyed WHERE id = 7
7 5000000 9dff3479548c346bbeeeab2c23af22fd

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.text_keyed', 'pgsink_types.text_keyless')
0

> UPDATE types_text SET t = '' WHERE id = 2

> UPDATE types_text SET t = NULL WHERE id = 1

> DELETE FROM types_text WHERE id IN (4, 7)

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, t FROM pgsink_types.text_keyed
1 <null>
2 ""
3 "héllo wörld ✓ 日本語 🎉"
5 "\\N"
6 " leading and trailing "

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.text_keyed', 'pgsink_types.text_keyless')
0

# The other character types. `octet_length` shows the padding of `char(n)`,
# which PostgreSQL drops when it converts the value to text.

> CREATE TABLE types_char (id int NOT NULL, vc varchar(5), vu varchar, c char(5), lc "char", nm name)

> INSERT INTO types_char VALUES
  (1, 'abcde', 'unbounded varchar', 'ab', 'x', 'a_name'),
  (2, '', '', '', 'y', ''),
  (3, 'é', 'é', 'é', 'z', 'é'),
  (4, NULL, NULL, NULL, NULL, NULL)

> CREATE SINK types_char_keyed
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_char
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'char_keyed')
  KEY (id) NOT ENFORCED

> CREATE SINK types_char_keyless
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_char
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'char_keyless')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT col, typ, not_null FROM pgsink_types.cols WHERE tbl = 'char_keyed'
id integer true
vc "character varying(5)" false
vu "character varying" false
c character(5) false
lc "\"char\"" false
nm name false

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, vc, vu, c::text, octet_length(c), lc::text, nm::text FROM pgsink_types.char_keyed
1 abcde "unbounded varchar" ab 5 x a_name
2 "" "" "" 5 y ""
3 é é é 6 z é
4 <null> <null> <null> <null> <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.char_keyed', 'pgsink_types.char_keyless')
0

> UPDATE types_char SET c = 'abcde', vc = NULL WHERE id = 1

> DELETE FROM types_char WHERE id = 3

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, vc, vu, c::text, octet_length(c), lc::text, nm::text FROM pgsink_types.char_keyed
1 <null> "unbounded varchar" abcde 5 x a_name
2 "" "" "" 5 y ""
4 <null> <null> <null> <null> <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.char_keyed', 'pgsink_types.char_keyless')
0

# Bytes. Row 2 holds every byte value once.

> CREATE TABLE types_bytea (id int NOT NULL, b bytea)

> INSERT INTO types_bytea VALUES
  (1, '\x'),
  (2, '\x000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f606162636465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9fa0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebfc0c1c2c3c4c5c6c7c8c9cacbcccdcecfd0d1d2d3d4d5d6d7d8d9dadbdcdddedfe0e1e2e3e4e5e6e7e8e9eaebecedeeeff0f1f2f3f4f5f6f7f8f9fafbfcfdfeff'),
  (3, NULL)

> CREATE SINK types_bytea_keyed
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_bytea
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'bytea_keyed')
  KEY (id) NOT ENFORCED

> CREATE SINK types_bytea_keyless
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_bytea
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'bytea_keyless')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT col, typ, not_null FROM pgsink_types.cols WHERE tbl = 'bytea_keyed'
id integer true
b bytea false

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, length(b), md5(b) FROM pgsink_types.bytea_keyed
1 0 d41d8cd98f00b204e9800998ecf8427e
2 256 e2c865db4162bed963bfaa9ef6ac18f0
3 <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.bytea_keyed', 'pgsink_types.bytea_keyless')
0

> UPDATE types_bytea SET b = '\x00' WHERE id = 3

> DELETE FROM types_bytea WHERE id = 2

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, encode(b, 'hex') FROM pgsink_types.bytea_keyed
1 ""
3 00

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.bytea_keyed', 'pgsink_types.bytea_keyless')
0

# Dates and times. `tz` is compared in UTC, whatever the session's time zone.
# Timestamps with a declared precision are in types-timestamp-precision.td.

> CREATE TABLE types_time (id int NOT NULL, d date, t time, ts timestamp, tz timestamptz)

> INSERT INTO types_time VALUES
  (1, '2024-02-29', '12:34:56.123456', '2024-02-29 12:34:56.123456', '2024-02-29 12:34:56.123456+13'),
  (2, '1970-01-01', '00:00:00', '1970-01-01 00:00:00', '1970-01-01 00:00:00+00'),
  (3, '0001-01-01', '23:59:59.999999', '0001-01-01 00:00:00', '1969-12-31 23:59:59.999999+00'),
  (4, '0044-03-15 BC', NULL, '0044-03-15 12:00:00 BC', '0044-03-15 12:00:00+00 BC'),
  (5, '9999-12-31', NULL, '9999-12-31 23:59:59.999999', '9999-12-31 23:59:59.999999+00'),
  (6, NULL, NULL, NULL, NULL)

> CREATE SINK types_time_keyed
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_time
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'time_keyed')
  KEY (id) NOT ENFORCED

> CREATE SINK types_time_keyless
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_time
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'time_keyless')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT col, typ, not_null FROM pgsink_types.cols WHERE tbl = 'time_keyed'
id integer true
d date false
t "time without time zone" false
ts "timestamp without time zone" false
tz "timestamp with time zone" false

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, d::text, t::text, ts::text, (tz AT TIME ZONE 'UTC')::text FROM pgsink_types.time_keyed
1 2024-02-29 12:34:56.123456 "2024-02-29 12:34:56.123456" "2024-02-28 23:34:56.123456"
2 1970-01-01 00:00:00 "1970-01-01 00:00:00" "1970-01-01 00:00:00"
3 0001-01-01 23:59:59.999999 "0001-01-01 00:00:00" "1969-12-31 23:59:59.999999"
4 "0044-03-15 BC" <null> "0044-03-15 12:00:00 BC" "0044-03-15 12:00:00 BC"
5 9999-12-31 <null> "9999-12-31 23:59:59.999999" "9999-12-31 23:59:59.999999"
6 <null> <null> <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.time_keyed', 'pgsink_types.time_keyless')
0

> UPDATE types_time SET d = '2000-01-01', tz = '2000-01-01 00:00:00+00' WHERE id = 6

> DELETE FROM types_time WHERE id IN (4, 5)

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, d::text, (tz AT TIME ZONE 'UTC')::text FROM pgsink_types.time_keyed
1 2024-02-29 "2024-02-28 23:34:56.123456"
2 1970-01-01 "1970-01-01 00:00:00"
3 0001-01-01 "1969-12-31 23:59:59.999999"
6 2000-01-01 "2000-01-01 00:00:00"

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.time_keyed', 'pgsink_types.time_keyless')
0

# Intervals keep their months, days and microseconds apart.

> CREATE TABLE types_interval (id int NOT NULL, i interval)

> INSERT INTO types_interval VALUES
  (1, '0'),
  (2, '1 year 2 months 3 days 04:05:06.789'),
  (3, '-1 month 2 days -03:00:00'),
  (4, '30 days'),
  (5, '1 month'),
  (6, '720:00:00'),
  (7, '-00:00:00.000001'),
  (8, NULL)

> CREATE SINK types_interval_keyed
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_interval
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'interval_keyed')
  KEY (id) NOT ENFORCED

> CREATE SINK types_interval_keyless
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_interval
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'interval_keyless')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT col, typ, not_null FROM pgsink_types.cols WHERE tbl = 'interval_keyed'
id integer true
i interval false

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, i::text FROM pgsink_types.interval_keyed
1 00:00:00
2 "1 year 2 mons 3 days 04:05:06.789"
3 "-1 mons +2 days -03:00:00"
4 "30 days"
5 "1 mon"
6 720:00:00
7 -00:00:00.000001
8 <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.interval_keyed', 'pgsink_types.interval_keyless')
0

> UPDATE types_interval SET i = '1 day' WHERE id = 8

> DELETE FROM types_interval WHERE id = 2

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, i::text FROM pgsink_types.interval_keyed
1 00:00:00
3 "-1 mons +2 days -03:00:00"
4 "30 days"
5 "1 mon"
6 720:00:00
7 -00:00:00.000001
8 "1 day"

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.interval_keyed', 'pgsink_types.interval_keyless')
0

# UUIDs and JSON. A JSON null is a value, and is not SQL NULL.

> CREATE TABLE types_json (id int NOT NULL, u uuid, j jsonb)

> INSERT INTO types_json VALUES
  (1, '00000000-0000-0000-0000-000000000000', '{"a": [1, 2, {"b": null}], "c": "ü", "long key": true}'),
  (2, 'ffffffff-ffff-ffff-ffff-ffffffffffff', 'null'),
  (3, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '"a \"quoted\" string"'),
  (4, NULL, '[]'),
  (5, NULL, '{}'),
  (6, NULL, '-1.5e10'),
  (7, NULL, '123456789012345678901234567890'),
  (8, NULL, NULL)

> CREATE SINK types_json_keyed
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_json
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'json_keyed')
  KEY (id) NOT ENFORCED

> CREATE SINK types_json_keyless
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_json
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'json_keyless')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT col, typ, not_null FROM pgsink_types.cols WHERE tbl = 'json_keyed'
id integer true
u uuid false
j jsonb false

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, u, j::text, j IS NULL, jsonb_typeof(j) FROM pgsink_types.json_keyed
1 00000000-0000-0000-0000-000000000000 "{\"a\": [1, 2, {\"b\": null}], \"c\": \"ü\", \"long key\": true}" false object
2 ffffffff-ffff-ffff-ffff-ffffffffffff null false null
3 a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11 "\"a \\\"quoted\\\" string\"" false string
4 <null> [] false array
5 <null> {} false object
6 <null> -15000000000 false number
7 <null> 123456789012345678901234567890 false number
8 <null> <null> true <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.json_keyed', 'pgsink_types.json_keyless')
0

> UPDATE types_json SET j = NULL WHERE id = 2

> UPDATE types_json SET j = 'null' WHERE id = 8

> DELETE FROM types_json WHERE id = 1

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, j::text, j IS NULL FROM pgsink_types.json_keyed WHERE id IN (1, 2, 8)
2 <null> true
8 null false

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.json_keyed', 'pgsink_types.json_keyless')
0

# Arrays: NULL elements, no elements, two dimensions, and elements that need
# quoting in PostgreSQL's text form.

> CREATE TABLE types_array (
    id int NOT NULL,
    ai int[],
    at text[],
    an numeric[],
    ab bool[],
    af float8[],
    ats timestamp[],
    au uuid[],
    aj jsonb[]
  )

> INSERT INTO types_array VALUES
  (1, '{1,NULL,3}', ARRAY['a b', 'c,d', 'e"f', NULL, ''], '{1.5,-2.25,NULL}', '{true,false,NULL}', '{1.5,NaN,-Infinity}', ARRAY['2024-01-01 00:00:00'::timestamp], ARRAY['a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid], ARRAY['{"k": 1}'::jsonb, 'null'::jsonb]),
  (2, '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}'),
  (3, '{{1,2},{3,4}}', '{{a,b},{c,d}}', NULL, NULL, NULL, NULL, NULL, NULL),
  (4, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)

> CREATE SINK types_array_keyed
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_array
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'array_keyed')
  KEY (id) NOT ENFORCED

> CREATE SINK types_array_keyless
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_array
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'array_keyless')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT col, typ, not_null FROM pgsink_types.cols WHERE tbl = 'array_keyed'
id integer true
ai integer[] false
at text[] false
an numeric[] false
ab boolean[] false
af "double precision[]" false
ats "timestamp without time zone[]" false
au uuid[] false
aj jsonb[] false

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, ai::text, at::text, an::text, ab::text, af::text FROM pgsink_types.array_keyed
1 {1,NULL,3} "{\"a b\",\"c,d\",\"e\\\"f\",NULL,\"\"}" {1.5,-2.25,NULL} {t,f,NULL} {1.5,NaN,-Infinity}
2 {} {} {} {} {}
3 {{1,2},{3,4}} {{a,b},{c,d}} <null> <null> <null>
4 <null> <null> <null> <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, ats::text, au::text, aj::text, array_ndims(ai) FROM pgsink_types.array_keyed
1 "{\"2024-01-01 00:00:00\"}" {a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11} "{\"{\\\"k\\\": 1}\",\"null\"}" 1
2 {} {} {} <null>
3 <null> <null> <null> 2
4 <null> <null> <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.array_keyed', 'pgsink_types.array_keyless')
0

> UPDATE types_array SET ai = '{9}', at = NULL WHERE id = 1

> DELETE FROM types_array WHERE id = 3

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, ai::text, at::text FROM pgsink_types.array_keyed
1 {9} <null>
2 {} {}
4 <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.array_keyed', 'pgsink_types.array_keyless')
0

# Ranges: each kind of bound, no bound, and the empty range.

> CREATE TABLE types_range (
    id int NOT NULL,
    r4 int4range,
    r8 int8range,
    rn numrange,
    rd daterange,
    rts tsrange,
    rtz tstzrange
  )

> INSERT INTO types_range VALUES
  (1, '[1,5)', '[1,5)', '[1.5,2.5]', '[2024-01-01,2024-02-01)', '[2024-01-01 00:00:00,2024-01-02 00:00:00)', '[2024-01-01 00:00:00+00,2024-01-02 00:00:00+00)'),
  (2, 'empty', 'empty', 'empty', 'empty', 'empty', 'empty'),
  (3, '(,5)', '[1,)', '(,)', '(,2024-01-01)', '(2024-01-01 00:00:00,)', '(,)'),
  (4, '(1,5]', '(1,5]', '(1.5,2.5)', '(2024-01-01,2024-02-01]', '(2024-01-01 00:00:00,2024-01-02 00:00:00]', '(2024-01-01 00:00:00+00,2024-01-02 00:00:00+00]'),
  (5, NULL, NULL, NULL, NULL, NULL, NULL)

> CREATE SINK types_range_keyed
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_range
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'range_keyed')
  KEY (id) NOT ENFORCED

> CREATE SINK types_range_keyless
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_range
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'range_keyless')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT col, typ, not_null FROM pgsink_types.cols WHERE tbl = 'range_keyed'
id integer true
r4 int4range false
r8 int8range false
rn numrange false
rd daterange false
rts tsrange false
rtz tstzrange false

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, r4::text, r8::text, rn::text, rd::text, rts::text FROM pgsink_types.range_keyed
1 [1,5) [1,5) [1.5,2.5] [2024-01-01,2024-02-01) "[\"2024-01-01 00:00:00\",\"2024-01-02 00:00:00\")"
2 empty empty empty empty empty
3 (,5) [1,) (,) (,2024-01-01) "(\"2024-01-01 00:00:00\",)"
4 [2,6) [2,6) (1.5,2.5) [2024-01-02,2024-02-02) "(\"2024-01-01 00:00:00\",\"2024-01-02 00:00:00\"]"
5 <null> <null> <null> <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, isempty(rtz), (lower(rtz) AT TIME ZONE 'UTC')::text, (upper(rtz) AT TIME ZONE 'UTC')::text, lower_inc(rtz), upper_inc(rtz) FROM pgsink_types.range_keyed
1 false "2024-01-01 00:00:00" "2024-01-02 00:00:00" true false
2 true <null> <null> false false
3 false <null> <null> false false
4 false "2024-01-01 00:00:00" "2024-01-02 00:00:00" false true
5 <null> <null> <null> <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.range_keyed', 'pgsink_types.range_keyless')
0

> UPDATE types_range SET r4 = 'empty', rn = NULL WHERE id = 1

> DELETE FROM types_range WHERE id = 3

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, r4::text, rn::text FROM pgsink_types.range_keyed
1 empty <null>
2 empty empty
4 [2,6) (1.5,2.5)
5 <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.range_keyed', 'pgsink_types.range_keyless')
0

# Object identifiers are sunk as their numbers. Materialize and PostgreSQL
# number their catalogs differently, so a `reg*` value names whatever object
# has that number in the target database, if any.

> CREATE TABLE types_oid (id int NOT NULL, o oid, rc regclass, rp regproc, rt regtype)

> INSERT INTO types_oid VALUES
  (1, 1234, 1259::oid::regclass, 1299::oid::regproc, 23::oid::regtype),
  (2, 4294967295, 99999::oid::regclass, 99999::oid::regproc, 99999::oid::regtype),
  (3, NULL, NULL, NULL, NULL)

> CREATE SINK types_oid_keyed
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_oid
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'oid_keyed')
  KEY (id) NOT ENFORCED

> CREATE SINK types_oid_keyless
  IN CLUSTER ${arg.single-replica-cluster}
  FROM types_oid
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_types', TABLE = 'oid_keyless')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT col, typ, not_null FROM pgsink_types.cols WHERE tbl = 'oid_keyed'
id integer true
o oid false
rc regclass false
rp regproc false
rt regtype false

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, o, rc::oid, rp::oid, rt::oid, rc::text, rt::text FROM pgsink_types.oid_keyed
1 1234 1259 1299 23 pg_class integer
2 4294967295 99999 99999 99999 99999 99999
3 <null> <null> <null> <null> <null> <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.oid_keyed', 'pgsink_types.oid_keyless')
0

> UPDATE types_oid SET o = 1 WHERE id = 3

> DELETE FROM types_oid WHERE id = 2

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, o, rc::oid FROM pgsink_types.oid_keyed
1 1234 1259
3 1 <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT pgsink_types.diff('pgsink_types.oid_keyed', 'pgsink_types.oid_keyless')
0

# No sink in this file may have stalled along the way.

> SELECT name, status, error FROM mz_internal.mz_sink_statuses WHERE name LIKE 'types_%' AND status != 'running'

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER ROLE postgres RESET TimeZone;
