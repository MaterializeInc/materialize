# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# The statements that apply a window name things of their own: table aliases,
# common table expressions, and computed columns. A relation whose columns
# have the same names must still be sunk correctly. Each name gets its own
# sink, so that the report says which ones do not work.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_names CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_names;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

# Names used by the statement for a sink with a key.

> CREATE TABLE names_present (k int NOT NULL, mz_present int)
> CREATE TABLE names_net (k int NOT NULL, mz_net int)
> CREATE TABLE names_rn (k int NOT NULL, mz_rn int)
> CREATE TABLE names_existed (k int NOT NULL, mz_existed int)
> CREATE TABLE names_aliases (k int NOT NULL, t int, l int, s int, w int, changes int, deleted int, updated int, inserted int, expected int)

> INSERT INTO names_present VALUES (1, 10), (2, 20)
> INSERT INTO names_net VALUES (1, 10), (2, 20)
> INSERT INTO names_rn VALUES (1, 10), (2, 20)
> INSERT INTO names_existed VALUES (1, 10), (2, 20)
> INSERT INTO names_aliases VALUES (1, 10, 10, 10, 10, 10, 10, 10, 10, 10), (2, 20, 20, 20, 20, 20, 20, 20, 20, 20)

> CREATE SINK names_present_snk IN CLUSTER ${arg.single-replica-cluster} FROM names_present
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_names', TABLE = 'present') KEY (k) NOT ENFORCED
> CREATE SINK names_net_snk IN CLUSTER ${arg.single-replica-cluster} FROM names_net
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_names', TABLE = 'net') KEY (k) NOT ENFORCED
> CREATE SINK names_rn_snk IN CLUSTER ${arg.single-replica-cluster} FROM names_rn
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_names', TABLE = 'rn') KEY (k) NOT ENFORCED
> CREATE SINK names_existed_snk IN CLUSTER ${arg.single-replica-cluster} FROM names_existed
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_names', TABLE = 'existed') KEY (k) NOT ENFORCED
> CREATE SINK names_aliases_snk IN CLUSTER ${arg.single-replica-cluster} FROM names_aliases
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_names', TABLE = 'aliases') KEY (k) NOT ENFORCED

# Names used by the statements for a sink without a key.

> CREATE TABLE names_n (n int, v int)
> CREATE TABLE names_keyless_aliases (v int, t int, c int, rn int, ctid_ int, counts int, ranked int, deleted int)

> INSERT INTO names_n VALUES (1, 10), (2, 20)
> INSERT INTO names_keyless_aliases VALUES (1, 10, 10, 10, 10, 10, 10, 10), (2, 20, 20, 20, 20, 20, 20, 20)

> CREATE SINK names_n_snk IN CLUSTER ${arg.single-replica-cluster} FROM names_n
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_names', TABLE = 'n')
> CREATE SINK names_keyless_aliases_snk IN CLUSTER ${arg.single-replica-cluster} FROM names_keyless_aliases
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_names', TABLE = 'keyless_aliases')

# Every sink either commits its snapshot or halts. This lists each one with
# the error it halted on, and fails if any did.

> SELECT s.name, coalesce((SELECT max(h.error) FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = s.id AND h.status = 'stalled'), 'ok')
  FROM mz_sinks s
  WHERE s.name LIKE 'names_%'
    AND (
      EXISTS (SELECT 1 FROM mz_internal.mz_sink_statistics st WHERE st.id = s.id AND st.messages_committed > 0)
      OR EXISTS (SELECT 1 FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = s.id AND h.status = 'stalled')
    )
names_present_snk ok
names_net_snk ok
names_rn_snk ok
names_existed_snk ok
names_aliases_snk ok
names_n_snk ok
names_keyless_aliases_snk ok

# An update and a delete through each.

> UPDATE names_present SET mz_present = 11 WHERE k = 1
> DELETE FROM names_present WHERE k = 2
> UPDATE names_net SET mz_net = 11 WHERE k = 1
> DELETE FROM names_net WHERE k = 2
> UPDATE names_rn SET mz_rn = 11 WHERE k = 1
> DELETE FROM names_rn WHERE k = 2
> UPDATE names_existed SET mz_existed = 11 WHERE k = 1
> DELETE FROM names_existed WHERE k = 2
> UPDATE names_aliases SET t = 11, l = 11, s = 11, w = 11, changes = 11, deleted = 11, updated = 11, inserted = 11, expected = 11 WHERE k = 1
> DELETE FROM names_aliases WHERE k = 2
> UPDATE names_n SET v = 11 WHERE n = 1
> DELETE FROM names_n WHERE n = 2
> UPDATE names_keyless_aliases SET t = 11, c = 11, rn = 11, ctid_ = 11, counts = 11, ranked = 11, deleted = 11 WHERE v = 1
> DELETE FROM names_keyless_aliases WHERE v = 2

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT k, mz_present FROM pgsink_names.present
1 11

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT k, mz_net FROM pgsink_names.net
1 11

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT k, mz_rn FROM pgsink_names.rn
1 11

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT k, mz_existed FROM pgsink_names.existed
1 11

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT k, t, l, s, w, changes, deleted, updated, inserted, expected FROM pgsink_names.aliases
1 11 11 11 11 11 11 11 11 11

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT n, v FROM pgsink_names.n
1 11

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT v, t, c, rn, ctid_, counts, ranked, deleted FROM pgsink_names.keyless_aliases
1 11 11 11 11 11 11 11

> SELECT s.name, h.error FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id WHERE s.name LIKE 'names_%' AND h.status = 'stalled'
