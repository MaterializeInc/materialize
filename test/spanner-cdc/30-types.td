# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Every supported GoogleSQL column type, through the snapshot and through the
# change stream. Rows 1 to 4 are in the snapshot, rows 101 to 104 are the same
# values copied after the source starts, so each value is expected twice.
#
# NOTE: Values the emulator cannot round-trip through a change stream, and that
# real Spanner must cover instead: NaN and infinities in FLOAT32 and FLOAT64
# (the emulator sends null), NULL elements in arrays (a NULL INT64 element
# becomes the string "NULL", and a NULL STRING element crashes the emulator),
# and commit-timestamp columns (the emulator sends a 9999-12-31 sentinel on
# insert).

$ spanner-connect name=spanner project=test-project instance=test-instance database=test-db recreate=true

$ spanner-ddl name=spanner
CREATE TABLE Types (id INT64 NOT NULL, b BOOL, i INT64, f32 FLOAT32, f64 FLOAT64, n NUMERIC, s STRING(MAX), s10 STRING(10), byt BYTES(MAX), d DATE, ts TIMESTAMP, j JSON, u UUID, arr_i ARRAY<INT64>, arr_s ARRAY<STRING(MAX)>, arr_b ARRAY<BOOL>, arr_f ARRAY<FLOAT64>, arr_d ARRAY<DATE>, gen INT64 AS (id * 2) STORED) PRIMARY KEY (id)
CREATE TABLE NumericArrays (id INT64 NOT NULL, arr_n ARRAY<NUMERIC>) PRIMARY KEY (id)
CREATE CHANGE STREAM mz_stream FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')

$ spanner-execute name=spanner
INSERT INTO Types (id, b, i, f32, f64, n, s, s10, byt, d, ts, j, u, arr_i, arr_s, arr_b, arr_f, arr_d) VALUES (1, true, 9223372036854775807, CAST(1.5 AS FLOAT32), -0.25, NUMERIC '99999999999999999999999999999.999999999', 'héllo', 'short', b'\x00\xffabc', DATE '2024-02-29', TIMESTAMP '2024-01-01T00:00:00.123456789Z', JSON '{"b":1,"a":[1,2.5,null]}', CAST('123e4567-e89b-12d3-a456-426614174000' AS UUID), [1, 2, 3], ['a', 'b'], [true, false], [1.5, -2.25], [DATE '2024-02-29'])
INSERT INTO Types (id) VALUES (2)
INSERT INTO Types (id, b, i, f32, f64, n, s, s10, byt, d, ts, j, u, arr_i, arr_s, arr_b, arr_f, arr_d) VALUES (3, false, -9223372036854775808, CAST(0 AS FLOAT32), 1024.5, NUMERIC '-0.000000001', '', '0123456789', b'', DATE '0001-01-01', TIMESTAMP '0001-01-01T00:00:00Z', JSON 'null', CAST('00000000-0000-0000-0000-000000000000' AS UUID), [], [], [], [], [])
INSERT INTO Types (id, b, i, f32, f64, n, s, s10, byt, d, ts, j, u, arr_i, arr_s, arr_b, arr_f, arr_d) VALUES (4, true, 0, CAST(-3.25 AS FLOAT32), 0, NUMERIC '-99999999999999999999999999999.999999999', 'a "quoted" word', 'ü', b'x', DATE '9999-12-31', TIMESTAMP '9999-12-31T23:59:59.999999999Z', JSON '"just a string"', CAST('ffffffff-ffff-ffff-ffff-ffffffffffff' AS UUID), [-1], [''], [false], [0.0], [DATE '0001-01-01', DATE '9999-12-31'])
INSERT INTO NumericArrays (id, arr_n) VALUES (1, [NUMERIC '1.5', NUMERIC '-0.000000001', NUMERIC '99999999999999999999999999999.999999999']), (2, [])

> CREATE CONNECTION spanner_conn TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', DATABASE = 'test-db', EMULATOR HOST = '${testdrive.spanner-emulator-host}')

> CREATE SOURCE spanner_src FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'mz_stream')

> CREATE TABLE types FROM SOURCE spanner_src (REFERENCE "Types")

> CREATE TABLE numeric_arrays FROM SOURCE spanner_src (REFERENCE "NumericArrays")

> SELECT count(*) FROM types
4

$ spanner-execute name=spanner
INSERT INTO Types (id, b, i, f32, f64, n, s, s10, byt, d, ts, j, u, arr_i, arr_s, arr_b, arr_f, arr_d) SELECT id + 100, b, i, f32, f64, n, s, s10, byt, d, ts, j, u, arr_i, arr_s, arr_b, arr_f, arr_d FROM Types WHERE id < 100

> SELECT count(*) FROM types
8

# Generated columns never appear in change records, so the table leaves them
# out.
> SELECT name, type FROM mz_columns WHERE id = (SELECT id FROM mz_tables WHERE name = 'types') ORDER BY position
id bigint
b boolean
i bigint
f32 real
f64 "double precision"
n numeric
s text
s10 text
byt bytea
d date
ts "timestamp with time zone"
j jsonb
u uuid
arr_i bigint[]
arr_s text[]
arr_b boolean[]
arr_f "double precision[]"
arr_d date[]

> SELECT id % 100, b, i, f32, f64, n FROM types
1 true 9223372036854775807 1.5 -0.25 99999999999999999999999999999.999999999
1 true 9223372036854775807 1.5 -0.25 99999999999999999999999999999.999999999
2 <null> <null> <null> <null> <null>
2 <null> <null> <null> <null> <null>
3 false -9223372036854775808 0 1024.5 -0.000000001
3 false -9223372036854775808 0 1024.5 -0.000000001
4 true 0 -3.25 0 -99999999999999999999999999999.999999999
4 true 0 -3.25 0 -99999999999999999999999999999.999999999

> SELECT id % 100, s, s10, byt, d FROM types
1 héllo short "\\x00\\xffabc" 2024-02-29
1 héllo short "\\x00\\xffabc" 2024-02-29
2 <null> <null> <null> <null>
2 <null> <null> <null> <null>
3 "" 0123456789 "" 0001-01-01
3 "" 0123456789 "" 0001-01-01
4 "a \"quoted\" word" ü x 9999-12-31
4 "a \"quoted\" word" ü x 9999-12-31

# Spanner timestamps have nanoseconds, Materialize keeps microseconds and
# rounds to the nearest one, as the SDK's `Timestamp` documents and PostgreSQL
# does. So Spanner's maximum timestamp becomes the first instant of year 10000.
> SELECT id % 100, ts FROM types
1 "2024-01-01 00:00:00.123457 UTC"
1 "2024-01-01 00:00:00.123457 UTC"
2 <null>
2 <null>
3 "0001-01-01 00:00:00 UTC"
3 "0001-01-01 00:00:00 UTC"
4 "+10000-01-01 00:00:00 UTC"
4 "+10000-01-01 00:00:00 UTC"

# JSON null is a value, unlike SQL NULL.
> SELECT id % 100, j, j IS NULL, u FROM types
1 "{\"a\":[1,2.5,null],\"b\":1}" false 123e4567-e89b-12d3-a456-426614174000
1 "{\"a\":[1,2.5,null],\"b\":1}" false 123e4567-e89b-12d3-a456-426614174000
2 <null> true <null>
2 <null> true <null>
3 null false 00000000-0000-0000-0000-000000000000
3 null false 00000000-0000-0000-0000-000000000000
4 "\"just a string\"" false ffffffff-ffff-ffff-ffff-ffffffffffff
4 "\"just a string\"" false ffffffff-ffff-ffff-ffff-ffffffffffff

# testdrive prints text[] without quoting elements, so [""] and [] would both
# show as {}. The text cast shows Materialize's own array output.
> SELECT id % 100, arr_i, arr_s::text, arr_b, arr_f, arr_d FROM types
1 {1,2,3} {a,b} {true,false} {1.5,-2.25} {2024-02-29}
1 {1,2,3} {a,b} {true,false} {1.5,-2.25} {2024-02-29}
2 <null> <null> <null> <null> <null>
2 <null> <null> <null> <null> <null>
3 {} {} {} {} {}
3 {} {} {} {} {}
4 {-1} "{\"\"}" {false} {0} {0001-01-01,9999-12-31}
4 {-1} "{\"\"}" {false} {0} {0001-01-01,9999-12-31}

# Values change in place, including to and from NULL.
$ spanner-execute name=spanner
UPDATE Types SET b = NULL, i = 7, j = JSON '{"k":"v"}', arr_i = [7, 8], ts = NULL WHERE id = 101
UPDATE Types SET b = true, s = 'was null', arr_s = ['x', 'y z'] WHERE id = 102
DELETE FROM Types WHERE id = 103

> SELECT id, b, i, s, ts, j, arr_i, arr_s::text FROM types WHERE id > 100
101 <null> 7 héllo <null> "{\"k\":\"v\"}" {7,8} {a,b}
102 true <null> "was null" <null> <null> <null> "{x,\"y z\"}"
104 true 0 "a \"quoted\" word" "+10000-01-01 00:00:00 UTC" "\"just a string\"" {-1} "{\"\"}"

# An array of numerics is numeric[], since array types take no type modifiers.
# Rows 1 and 2 are in the snapshot, row 3 comes through the change stream.
$ spanner-execute name=spanner
INSERT INTO NumericArrays (id, arr_n) VALUES (3, [NUMERIC '0'])

> SELECT id, arr_n FROM numeric_arrays
1 {1.5,-0.000000001,99999999999999999999999999999.999999999}
2 {}
3 {0}

> SELECT name, type FROM mz_columns WHERE id = (SELECT id FROM mz_tables WHERE name = 'numeric_arrays') ORDER BY position
id bigint
arr_n numeric[]
