# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# The sink shares its database with other sessions. They can hold locks it
# needs, change rows under its serializable transaction, and end its session.
# In each case the window in flight either waits or is rolled back and tried
# again, and the target ends up holding every change exactly once. The sink
# without a key shows a window applied twice as an extra row.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_cont CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_cont;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

> CREATE TABLE cont_t (a int NOT NULL, b text)

> INSERT INTO cont_t VALUES (1, 'one'), (2, 'two')

> CREATE SINK cont_keyed_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM cont_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_cont', TABLE = 'keyed')
  KEY (a) NOT ENFORCED

> CREATE SINK cont_keyless_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM cont_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_cont', TABLE = 'keyless')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'keyed', a, b FROM pgsink_cont.keyed UNION ALL SELECT 'keyless', a, b FROM pgsink_cont.keyless
keyed 1 one
keyed 2 two
keyless 1 one
keyless 2 two

# Another session locks both targets for a few seconds. The sink's window
# waits for the lock. It does not fail.

$ postgres-execute connection=postgres://postgres:postgres@postgres background=true
BEGIN; LOCK TABLE pgsink_cont.keyed, pgsink_cont.keyless IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(4); COMMIT;

> INSERT INTO cont_t VALUES (3, 'three')

> UPDATE cont_t SET b = 'uno' WHERE a = 1

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'keyed', a, b FROM pgsink_cont.keyed UNION ALL SELECT 'keyless', a, b FROM pgsink_cont.keyless
keyed 1 uno
keyed 2 two
keyed 3 three
keyless 1 uno
keyless 2 two
keyless 3 three

> SELECT s.name, h.error FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id WHERE s.name LIKE 'cont_%' AND h.status = 'stalled'

# Another session rewrites a row and commits while the sink's window, which
# changes the same row, is open. PostgreSQL fails the sink's transaction, as
# it must under SERIALIZABLE. The window is tried again and lands once.

$ postgres-execute connection=postgres://postgres:postgres@postgres background=true
BEGIN; UPDATE pgsink_cont.keyed SET b = b WHERE a = 2; UPDATE pgsink_cont.keyless SET b = b WHERE a = 2; SELECT pg_sleep(4); COMMIT;

> UPDATE cont_t SET b = 'dos' WHERE a = 2

> SELECT s.name, bool_or(h.error ~ 'could not serialize access due to concurrent')
  FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id
  WHERE s.name LIKE 'cont_%' AND h.status = 'stalled'
  GROUP BY s.name
cont_keyed_snk true
cont_keyless_snk true

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'keyed', a, b FROM pgsink_cont.keyed UNION ALL SELECT 'keyless', a, b FROM pgsink_cont.keyless
keyed 1 uno
keyed 2 dos
keyed 3 three
keyless 1 uno
keyless 2 dos
keyless 3 three

# The sink's sessions are ended by an administrator, three times, while
# changes of 20,000 rows are on their way through. A session can end before,
# during or after the window that carries a change. Whichever it is, each
# change arrives whole and once.

> INSERT INTO cont_t SELECT g, 'bulk 1' FROM generate_series(1001, 21000) AS g

$ postgres-execute connection=postgres://postgres:postgres@postgres
SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'materialize' AND pid <> pg_backend_pid();

> INSERT INTO cont_t SELECT g, 'bulk 2' FROM generate_series(21001, 41000) AS g

$ postgres-execute connection=postgres://postgres:postgres@postgres
SELECT pg_sleep(0.2);
SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'materialize' AND pid <> pg_backend_pid();

> UPDATE cont_t SET b = 'bulk 3' WHERE a BETWEEN 1001 AND 3000

$ postgres-execute connection=postgres://postgres:postgres@postgres
SELECT pg_sleep(0.5);
SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'materialize' AND pid <> pg_backend_pid();

> INSERT INTO cont_t VALUES (4, 'four')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'keyed', count(*), count(DISTINCT a), count(*) FILTER (WHERE b = 'bulk 1'), count(*) FILTER (WHERE b = 'bulk 2'), count(*) FILTER (WHERE b = 'bulk 3') FROM pgsink_cont.keyed UNION ALL SELECT 'keyless', count(*), count(DISTINCT a), count(*) FILTER (WHERE b = 'bulk 1'), count(*) FILTER (WHERE b = 'bulk 2'), count(*) FILTER (WHERE b = 'bulk 3') FROM pgsink_cont.keyless
keyed 40004 40004 18000 20000 2000
keyless 40004 40004 18000 20000 2000

> SELECT name, status FROM mz_internal.mz_sink_statuses WHERE name LIKE 'cont_%'
cont_keyed_snk running
cont_keyless_snk running
