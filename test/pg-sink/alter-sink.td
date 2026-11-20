# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# `ALTER SINK ... SET FROM` points a running sink at another relation. The
# sink carries on from where it was: it does not write the new relation's
# contents out again, only the changes from then on. So the new relation has
# to hold what the target holds at the moment of the switch.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_alter CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_alter;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

> CREATE TABLE alter_t (a int NOT NULL, b text)

> INSERT INTO alter_t VALUES (1, 'one'), (2, 'two'), (3, 'three')

# The same rows as the table, as a relation of its own.

> CREATE MATERIALIZED VIEW alter_same AS SELECT a, b FROM alter_t

> CREATE SINK alter_keyed_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM alter_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_alter', TABLE = 'keyed')
  KEY (a) NOT ENFORCED

> CREATE SINK alter_keyless_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM alter_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_alter', TABLE = 'keyless')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'keyed', a, b FROM pgsink_alter.keyed UNION ALL SELECT 'keyless', a, b FROM pgsink_alter.keyless
keyed 1 one
keyed 2 two
keyed 3 three
keyless 1 one
keyless 2 two
keyless 3 three

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT sink_table, sink_version FROM materialize.sink_progress
keyed 0
keyless 0

> ALTER SINK alter_keyed_snk SET FROM alter_same

> ALTER SINK alter_keyless_snk SET FROM alter_same

# The new version of each sink claims the progress row. Nothing is written
# twice: the sink without a key would show a second copy of every row.

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT sink_table, sink_version FROM materialize.sink_progress
keyed 1
keyless 1

> INSERT INTO alter_t VALUES (4, 'four')

> UPDATE alter_t SET b = 'uno' WHERE a = 1

> DELETE FROM alter_t WHERE a = 2

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'keyed', a, b FROM pgsink_alter.keyed UNION ALL SELECT 'keyless', a, b FROM pgsink_alter.keyless
keyed 1 uno
keyed 3 three
keyed 4 four
keyless 1 uno
keyless 3 three
keyless 4 four

> SELECT create_sql ~ 'FROM materialize.public.alter_same' FROM (SHOW CREATE SINK alter_keyed_snk)
true

# Altering back and forth keeps counting versions up.

> ALTER SINK alter_keyed_snk SET FROM alter_t

> ALTER SINK alter_keyless_snk SET FROM alter_t

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT sink_table, sink_version FROM materialize.sink_progress
keyed 2
keyless 2

> INSERT INTO alter_t VALUES (5, 'five')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'keyed', a, b FROM pgsink_alter.keyed UNION ALL SELECT 'keyless', a, b FROM pgsink_alter.keyless
keyed 1 uno
keyed 3 three
keyed 4 four
keyed 5 five
keyless 1 uno
keyless 3 three
keyless 4 four
keyless 5 five

# A restart after the alter resumes as the current version.

$ postgres-execute connection=mz_system
ALTER CLUSTER ${arg.single-replica-cluster} SET (REPLICATION FACTOR 0);
ALTER CLUSTER ${arg.single-replica-cluster} SET (REPLICATION FACTOR 1);

> INSERT INTO alter_t VALUES (6, 'six')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'keyed', count(*) FROM pgsink_alter.keyed UNION ALL SELECT 'keyless', count(*) FROM pgsink_alter.keyless
keyed 5
keyless 5

> SELECT s.name, h.error FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id WHERE s.name LIKE 'alter_%' AND h.status = 'stalled'

# The key is checked against the new relation as it was against the old one.

> CREATE MATERIALIZED VIEW alter_no_a AS SELECT b FROM alter_t

! ALTER SINK alter_keyed_snk SET FROM alter_no_a
contains:column referenced in KEY does not exist: a
