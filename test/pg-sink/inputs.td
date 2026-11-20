# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# The kinds of relation a sink can read, beyond the tables and simple views
# the other files use: a source, a view whose rows expire by themselves, and
# a target that is read back into Materialize to compare with what was sunk.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP PUBLICATION IF EXISTS pgsink_inputs_pub;
DROP SCHEMA IF EXISTS pgsink_inputs CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_inputs;
CREATE TABLE pgsink_inputs.ops (seq bigserial, tbl text, op text, r text);
CREATE FUNCTION pgsink_inputs.log_op() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF TG_OP = 'DELETE' THEN INSERT INTO pgsink_inputs.ops (tbl, op, r) VALUES (TG_TABLE_NAME, TG_OP, OLD::text); ELSE INSERT INTO pgsink_inputs.ops (tbl, op, r) VALUES (TG_TABLE_NAME, TG_OP, NEW::text); END IF; RETURN NULL; END $$;
CREATE TABLE pgsink_inputs.expiring (a int PRIMARY KEY, b text);
CREATE TRIGGER log_op AFTER INSERT OR UPDATE OR DELETE ON pgsink_inputs.expiring FOR EACH ROW EXECUTE FUNCTION pgsink_inputs.log_op();

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

# A table fed by a source. The counter adds a row every tick and, once it holds ten,
# retracts the oldest for each new one. The retractions arrive with no
# statement behind them, and every window leaves the target holding ten.

> CREATE SOURCE inputs_counter
  IN CLUSTER ${arg.single-replica-cluster}
  FROM LOAD GENERATOR COUNTER (TICK INTERVAL '50ms', MAX CARDINALITY 10)

> CREATE TABLE inputs_counter_t FROM SOURCE inputs_counter (REFERENCE counter)

> CREATE SINK inputs_counter_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM inputs_counter_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_inputs', TABLE = 'counter')
  KEY (counter) NOT ENFORCED

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT count(*), max(counter) - min(counter), max(counter) > 60 FROM pgsink_inputs.counter
10 9 true

# A view with a temporal filter. Row 1 expires fifteen seconds after it is
# inserted, and leaves the view, and so the target, with nobody deleting it.
# The target was created up front with a trigger that records each row
# operation, to show the row was there and was then removed.

> CREATE TABLE inputs_ttl (a int NOT NULL, b text, expires_at numeric NOT NULL)

> CREATE MATERIALIZED VIEW inputs_live AS
  SELECT a, b FROM inputs_ttl WHERE mz_now() < expires_at

> INSERT INTO inputs_ttl
  SELECT 1, 'short lived', extract(epoch FROM now()) * 1000 + 15000
  UNION ALL
  SELECT 2, 'long lived', extract(epoch FROM now()) * 1000 + 315360000000

> CREATE SINK inputs_live_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM inputs_live
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_inputs', TABLE = 'expiring')
  KEY (a) NOT ENFORCED

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_inputs.expiring
1 "short lived"
2 "long lived"

$ set-sql-timeout duration=60s

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_inputs.expiring
2 "long lived"

$ set-sql-timeout duration=default

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT op, r FROM pgsink_inputs.ops WHERE tbl = 'expiring'
INSERT "(1,\"short lived\")"
INSERT "(2,\"long lived\")"
DELETE "(1,\"short lived\")"

# The round trip. A table is sunk into PostgreSQL, the target is replicated
# back into Materialize by a PostgreSQL source, and the two ends are compared
# inside Materialize after a run of inserts, updates and deletes.

> CREATE TABLE inputs_rt (a int NOT NULL, b text, c numeric, d timestamptz)

> INSERT INTO inputs_rt SELECT g, 'row ' || g, g * 1.5, '2024-01-01 00:00:00+00'::timestamptz + (g || ' minutes')::interval FROM generate_series(1, 500) AS g

> CREATE SINK inputs_rt_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM inputs_rt
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_inputs', TABLE = 'roundtrip')
  KEY (a) NOT ENFORCED

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT count(*) FROM pgsink_inputs.roundtrip
500

# The PostgreSQL source requires the full row as replica identity.

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER TABLE pgsink_inputs.roundtrip REPLICA IDENTITY FULL;
CREATE PUBLICATION pgsink_inputs_pub FOR TABLE pgsink_inputs.roundtrip;

> CREATE SOURCE inputs_back
  IN CLUSTER ${arg.single-replica-cluster}
  FROM POSTGRES CONNECTION pgsink_conn (PUBLICATION 'pgsink_inputs_pub')

> CREATE TABLE inputs_back_t FROM SOURCE inputs_back (REFERENCE pgsink_inputs.roundtrip)

> SELECT count(*) FROM inputs_back_t
500

> UPDATE inputs_rt SET b = 'even ' || a, c = NULL WHERE a % 2 = 0

> DELETE FROM inputs_rt WHERE a % 5 = 0

> INSERT INTO inputs_rt SELECT g, 'late ' || g, NULL::numeric, NULL::timestamptz FROM generate_series(501, 700) AS g

> UPDATE inputs_rt SET a = a + 1000 WHERE a % 7 = 0

> DELETE FROM inputs_rt WHERE a BETWEEN 600 AND 650

> INSERT INTO inputs_rt VALUES (5, 'back again', 5.5, '2030-01-01 00:00:00+00')

> SELECT count(*), count(DISTINCT a) FROM inputs_rt
557 557

# Rows in one end and not the other, in either direction.

> SELECT count(*) FROM (
    (SELECT * FROM inputs_rt EXCEPT ALL SELECT * FROM inputs_back_t)
    UNION ALL
    (SELECT * FROM inputs_back_t EXCEPT ALL SELECT * FROM inputs_rt)
  ) AS d
0

> SELECT count(*), count(DISTINCT a) FROM inputs_back_t
557 557

> SELECT s.name, h.error FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id WHERE s.name LIKE 'inputs_%' AND h.status = 'stalled'

> DROP SOURCE inputs_back CASCADE

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP PUBLICATION IF EXISTS pgsink_inputs_pub;
