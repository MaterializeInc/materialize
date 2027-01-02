# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# A full round trip. A relation is sinked into PostgreSQL, the target tables
# are ingested back through a Postgres source, and the ingested tables are
# compared with the relation inside Materialize. A value the sink writes
# differently from how the source reads it, a lost update and a duplicated one
# all show up as a difference.
#
# The keyed sink writes the relation as it is. The keyless sink writes a view
# without the id column, so that the relation holds identical rows and
# retracting one of them has to leave the others in place.

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER USER postgres WITH replication;
DROP PUBLICATION IF EXISTS pgsink_rt;
DROP SCHEMA IF EXISTS pgsink_rt CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_rt;
CREATE PROCEDURE pgsink_rt.wait_for(query text, expected text) LANGUAGE plpgsql AS $$ DECLARE actual text; BEGIN FOR i IN 1..600 LOOP BEGIN EXECUTE query INTO actual; EXCEPTION WHEN undefined_table THEN actual := NULL; END; IF actual IS NOT DISTINCT FROM expected THEN RETURN; END IF; COMMIT; PERFORM pg_sleep(0.1); END LOOP; RAISE EXCEPTION 'query % returned % but expected %', query, actual, expected; END $$;

> CREATE SECRET pgsink_rt_pass AS 'postgres'

> CREATE CONNECTION pgsink_rt_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_rt_pass
  )

> CREATE TABLE pgsink_rt_t (
    id int NOT NULL,
    b bool,
    i2 smallint,
    i8 bigint,
    f8 double precision,
    num numeric(38, 2),
    t text,
    by bytea,
    d date,
    ts timestamp,
    tstz timestamptz,
    j jsonb,
    u uuid,
    arr int[]
  )

# Rows 2 and 3 differ only in their id, and so do rows 4 and 5.
> INSERT INTO pgsink_rt_t VALUES
  (1, true, -32768, 9223372036854775807, 1.5, 12345678.91, 'one', '\x00ff', '2024-02-29', '2024-01-01 12:34:56.789012', '2024-01-01 00:00:00+00', '{"k": [1, "two", null]}', '00000000-0000-0000-0000-000000000001', ARRAY[1, 2, NULL]),
  (2, false, 0, 0, -0.25, -2.25, 'tab' || chr(9) || 'nl' || chr(10) || 'bs\ quote''s', '\x', '0001-01-01', '1970-01-01 00:00:00', '1999-12-31 23:59:59.999999+00', 'null', NULL, ARRAY[]::int[]),
  (3, false, 0, 0, -0.25, -2.25, 'tab' || chr(9) || 'nl' || chr(10) || 'bs\ quote''s', '\x', '0001-01-01', '1970-01-01 00:00:00', '1999-12-31 23:59:59.999999+00', 'null', NULL, ARRAY[]::int[]),
  (4, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
  (5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)

> CREATE MATERIALIZED VIEW pgsink_rt_v AS
  SELECT b, i2, i8, f8, num, t, by, d, ts, tstz, j, u, arr FROM pgsink_rt_t

> CREATE SINK pgsink_rt_keyed_snk
  FROM pgsink_rt_t
  INTO POSTGRES CONNECTION pgsink_rt_conn (SCHEMA = 'pgsink_rt', TABLE = 'keyed')
  KEY (id) NOT ENFORCED

> CREATE SINK pgsink_rt_keyless_snk
  FROM pgsink_rt_v
  INTO POSTGRES CONNECTION pgsink_rt_conn (SCHEMA = 'pgsink_rt', TABLE = 'keyless')

# The source can only be created once the sinks have created their tables.

$ postgres-execute connection=postgres://postgres:postgres@postgres
CALL pgsink_rt.wait_for('SELECT (to_regclass(''pgsink_rt.keyed'') IS NOT NULL AND to_regclass(''pgsink_rt.keyless'') IS NOT NULL)::text', 'true');

# A Postgres source only ingests tables with REPLICA IDENTITY FULL. The sink
# gives that to a keyless target and leaves a keyed one on its primary key, so
# the keyed target is altered here, behind the sink's back.

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER TABLE pgsink_rt.keyed REPLICA IDENTITY FULL;
CREATE PUBLICATION pgsink_rt FOR TABLE pgsink_rt.keyed, pgsink_rt.keyless;

> CREATE SOURCE pgsink_rt_src FROM POSTGRES CONNECTION pgsink_rt_conn (PUBLICATION 'pgsink_rt')

> CREATE TABLE pgsink_rt_keyed FROM SOURCE pgsink_rt_src (REFERENCE pgsink_rt.keyed)

> CREATE TABLE pgsink_rt_keyless FROM SOURCE pgsink_rt_src (REFERENCE pgsink_rt.keyless)

# The comparisons return the rows on one side only, so they are empty once the
# two sides agree. The counts next to them rule out two empty sides.

> CREATE VIEW pgsink_rt_keyed_diff AS
  (SELECT 'missing' AS side, * FROM pgsink_rt_t EXCEPT ALL SELECT 'missing', * FROM pgsink_rt_keyed)
  UNION ALL
  (SELECT 'extra', * FROM pgsink_rt_keyed EXCEPT ALL SELECT 'extra', * FROM pgsink_rt_t)

> CREATE VIEW pgsink_rt_keyless_diff AS
  (SELECT 'missing' AS side, * FROM pgsink_rt_v EXCEPT ALL SELECT 'missing', * FROM pgsink_rt_keyless)
  UNION ALL
  (SELECT 'extra', * FROM pgsink_rt_keyless EXCEPT ALL SELECT 'extra', * FROM pgsink_rt_v)

# The snapshot.

> SELECT count(*) FROM pgsink_rt_keyed
5

> SELECT count(*) FROM pgsink_rt_keyless
5

> SELECT side, id FROM pgsink_rt_keyed_diff

> SELECT side, t FROM pgsink_rt_keyless_diff

# Updates, deletes and inserts after the snapshot. Deleting row 3 retracts one
# of two identical rows from the keyless target, and so does updating row 5.

> UPDATE pgsink_rt_t SET t = 'uno', num = num + 1, arr = ARRAY[3] WHERE id = 1

> DELETE FROM pgsink_rt_t WHERE id = 3

> UPDATE pgsink_rt_t SET t = 'five', j = '{"five": 5}' WHERE id = 5

> INSERT INTO pgsink_rt_t (id, t) SELECT g, 'bulk' FROM generate_series(100, 199) AS g

> DELETE FROM pgsink_rt_t WHERE id BETWEEN 150 AND 199

# A row that leaves and comes back with the same key.

> DELETE FROM pgsink_rt_t WHERE id = 2

> INSERT INTO pgsink_rt_t (id, t) VALUES (2, 'two again')

# An update that changes the key. The keyed target has to drop the row under
# the old key and gain it under the new one.

> UPDATE pgsink_rt_t SET id = id + 1000 WHERE id % 7 = 0

> SELECT count(*) FROM pgsink_rt_keyed
54

> SELECT count(*) FROM pgsink_rt_keyless
54

> SELECT side, id FROM pgsink_rt_keyed_diff

> SELECT side, t FROM pgsink_rt_keyless_diff

> SELECT id, t, num, arr::text FROM pgsink_rt_keyed WHERE id < 100
1 uno 12345679.91 {3}
2 "two again" <null> <null>
4 <null> <null> <null>
5 five <null> <null>

> SELECT id FROM pgsink_rt_keyed WHERE id >= 1000
1105
1112
1119
1126
1133
1140
1147

> SELECT name, status FROM mz_internal.mz_sink_statuses WHERE name LIKE 'pgsink_rt_%'
pgsink_rt_keyed_snk running
pgsink_rt_keyless_snk running

> SELECT status FROM mz_internal.mz_source_statuses WHERE name = 'pgsink_rt_src'
running

> DROP SINK pgsink_rt_keyed_snk

> DROP SINK pgsink_rt_keyless_snk

> DROP SOURCE pgsink_rt_src CASCADE

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP PUBLICATION IF EXISTS pgsink_rt;
