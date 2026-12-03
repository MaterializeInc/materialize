# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# A PostgreSQL-dialect database: lower-case names in the public schema,
# PostgreSQL types, WITH instead of OPTIONS, and an unbounded numeric.

$ spanner-connect name=spanner project=test-project instance=test-instance database=test-pg-db dialect=postgresql recreate=true

$ spanner-ddl name=spanner
CREATE TABLE items (id bigint NOT NULL, name character varying, price numeric, tags character varying[], active boolean, created timestamptz, data jsonb, raw bytea, d date, f float8, PRIMARY KEY (id))
CREATE TABLE stock (item_id bigint NOT NULL, qty bigint NOT NULL, PRIMARY KEY (item_id))
CREATE CHANGE STREAM mz_stream FOR ALL WITH (value_capture_type = 'NEW_ROW')

$ spanner-execute name=spanner
INSERT INTO items (id, name, price, tags, active, created, data, raw, d, f) VALUES (1, 'widget', 12.50, ARRAY['a', 'b'], true, '2024-01-01T00:00:00.123456789Z'::timestamptz, '{"k": [1, null]}'::jsonb, '\x00ff'::bytea, '2024-02-29'::date, -0.5)
INSERT INTO items (id) VALUES (2)
INSERT INTO stock (item_id, qty) VALUES (1, 10), (2, 0)

> CREATE CONNECTION spanner_pg TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', DATABASE = 'test-pg-db', EMULATOR HOST = '${testdrive.spanner-emulator-host}')

> CREATE SOURCE spanner_pg_src FROM SPANNER CONNECTION spanner_pg (CHANGE STREAM = 'mz_stream')

> CREATE TABLE items FROM SOURCE spanner_pg_src (REFERENCE "items")

# References leave out the default schema, which is public in this dialect.
! CREATE TABLE stock FROM SOURCE spanner_pg_src (REFERENCE "public"."stock")
contains:reference to public.stock not found in source

> CREATE TABLE stock FROM SOURCE spanner_pg_src (REFERENCE "stock")

> SELECT name, nullable, type FROM mz_columns WHERE id = (SELECT id FROM mz_tables WHERE name = 'items') ORDER BY position
id false bigint
name true text
price true numeric
tags true text[]
active true boolean
created true "timestamp with time zone"
data true jsonb
raw true bytea
d true date
f true "double precision"

# Timestamps round to the microsecond, as in 30-types.td. testdrive prints
# bytea one escape per byte.
> SELECT * FROM items
1 widget 12.5 {a,b} true "2024-01-01 00:00:00.123457 UTC" "{\"k\":[1,null]}" "\\x00\\xff" 2024-02-29 -0.5
2 <null> <null> <null> <null> <null> <null> <null> <null> <null>

> SELECT * FROM stock
1 10
2 0

# A transaction across both tables.
$ spanner-execute name=spanner
UPDATE stock SET qty = qty - 3 WHERE item_id = 1
INSERT INTO items (id, name, price) VALUES (3, 'gadget', 0.000000001)
INSERT INTO stock (item_id, qty) VALUES (3, 3)
DELETE FROM items WHERE id = 2
DELETE FROM stock WHERE item_id = 2

> SELECT i.id, i.name, i.price, s.qty FROM items i JOIN stock s ON i.id = s.item_id
1 widget 12.5 7
3 gadget 0.000000001 3

> SELECT sum(qty) FROM stock
10

# The PostgreSQL dialect's numeric is unbounded, but Materialize's holds 39
# digits. A wider value is an error for its row only, and deleting the row
# retracts the error.
$ spanner-execute name=spanner
INSERT INTO items (id, price) VALUES (4, 123456789012345678901234567890123456789012345)

! SELECT * FROM items
contains:exceeds maximum precision

> SELECT * FROM stock
1 7
3 3

$ spanner-execute name=spanner
DELETE FROM items WHERE id = 4

> SELECT id FROM items
1
3
