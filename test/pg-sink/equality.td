# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Values that Materialize tells apart and PostgreSQL's `=` does not.
#
# Materialize identifies a row by its exact contents, so `interval '1 month'`
# and `interval '30 days'` are two rows, as are the floats `0` and `-0`.
# PostgreSQL compares both pairs as equal, in `=`, in `GROUP BY`, and in a
# primary key. The sink's statements match rows inside PostgreSQL, and must
# still add and remove the row Materialize means.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_eq CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_eq;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

# Without a key. The rows are inserted one at a time, each awaited, so that
# they sit in the target in a known order. PostgreSQL removes the first match
# it finds, and the row retracted below is the last one inserted, so removing
# any row that merely compares equal is caught.

> CREATE TABLE eq_interval_src (id int, v interval)
> CREATE TABLE eq_float_src (id int, v float8)

> CREATE MATERIALIZED VIEW eq_interval AS SELECT v FROM eq_interval_src
> CREATE MATERIALIZED VIEW eq_float AS SELECT v FROM eq_float_src

> CREATE SINK eq_interval_keyless_snk IN CLUSTER ${arg.single-replica-cluster} FROM eq_interval
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_eq', TABLE = 'interval_keyless')
> CREATE SINK eq_float_keyless_snk IN CLUSTER ${arg.single-replica-cluster} FROM eq_float
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_eq', TABLE = 'float_keyless')

> INSERT INTO eq_interval_src VALUES (1, '1 month')
> INSERT INTO eq_float_src VALUES (1, '0')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'interval', v::text FROM pgsink_eq.interval_keyless UNION ALL SELECT 'float', v::text FROM pgsink_eq.float_keyless
interval "1 mon"
float 0

> INSERT INTO eq_interval_src VALUES (2, '30 days')
> INSERT INTO eq_float_src VALUES (2, '-0')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'interval', v::text FROM pgsink_eq.interval_keyless UNION ALL SELECT 'float', v::text FROM pgsink_eq.float_keyless
interval "1 mon"
interval "30 days"
float 0
float -0

> INSERT INTO eq_interval_src VALUES (3, '720:00:00')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'interval', v::text FROM pgsink_eq.interval_keyless UNION ALL SELECT 'float', v::text FROM pgsink_eq.float_keyless
interval "1 mon"
interval "30 days"
interval 720:00:00
float 0
float -0

# With the value as the key. Each pair is two keys in Materialize, so the key
# is unique there.

> CREATE TABLE eq_interval_key (v interval NOT NULL, tag text)
> CREATE TABLE eq_float_key (v float8 NOT NULL, tag text)

> INSERT INTO eq_interval_key VALUES ('1 month', 'a')
> INSERT INTO eq_float_key VALUES ('0', 'a')

> CREATE SINK eq_interval_keyed_snk IN CLUSTER ${arg.single-replica-cluster} FROM eq_interval_key
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_eq', TABLE = 'interval_keyed')
  KEY (v) NOT ENFORCED
> CREATE SINK eq_float_keyed_snk IN CLUSTER ${arg.single-replica-cluster} FROM eq_float_key
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_eq', TABLE = 'float_keyed')
  KEY (v) NOT ENFORCED

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'interval', v::text, tag FROM pgsink_eq.interval_keyed UNION ALL SELECT 'float', v::text, tag FROM pgsink_eq.float_keyed
interval "1 mon" a
float 0 a

# The changes under test: retract the last row inserted into each keyless
# relation, and add the second key of each pair to the keyed ones.

> DELETE FROM eq_interval_src WHERE id = 3
> DELETE FROM eq_float_src WHERE id = 2
> INSERT INTO eq_interval_key VALUES ('30 days', 'b')
> INSERT INTO eq_float_key VALUES ('-0', 'b')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'interval keyless', v::text, NULL FROM pgsink_eq.interval_keyless UNION ALL SELECT 'float keyless', v::text, NULL FROM pgsink_eq.float_keyless UNION ALL SELECT 'interval keyed', v::text, tag FROM pgsink_eq.interval_keyed UNION ALL SELECT 'float keyed', v::text, tag FROM pgsink_eq.float_keyed
"interval keyless" "1 mon" <null>
"interval keyless" "30 days" <null>
"float keyless" 0 <null>
"interval keyed" "1 mon" a
"interval keyed" "30 days" b
"float keyed" 0 a
"float keyed" -0 b

> SELECT s.name, h.error FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id WHERE s.name LIKE 'eq_%' AND h.status = 'stalled'
