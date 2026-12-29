# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# A dropped replication slot cannot be recreated at the LSN a table resumes
# from, so the source errors and seals the table instead of recreating it.

$ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER USER postgres WITH replication;
DROP SCHEMA IF EXISTS public CASCADE;
DROP PUBLICATION IF EXISTS mz_source;

CREATE SCHEMA public;

CREATE TABLE t1 (pk SERIAL PRIMARY KEY, f2 text);
ALTER TABLE t1 REPLICA IDENTITY FULL;
INSERT INTO t1 (f2) VALUES ('before');

CREATE PUBLICATION mz_source FOR ALL TABLES;

> CREATE CLUSTER storage REPLICAS (r1 (SIZE 'scale=1,workers=2'))

> CREATE SECRET pgpass AS 'postgres'

> CREATE CONNECTION pg TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgpass
  )

> CREATE SOURCE mz_source
  IN CLUSTER storage
  FROM POSTGRES CONNECTION pg (PUBLICATION 'mz_source');

> CREATE TABLE t1 FROM SOURCE mz_source (REFERENCE t1);

$ postgres-execute connection=postgres://postgres:postgres@postgres
INSERT INTO t1 (f2) VALUES ('after');

> SELECT f2 FROM t1
before
after

> DROP CLUSTER REPLICA storage.r1;

$ postgres-verify-slot connection=postgres://postgres:postgres@postgres slot=materialize_% active=false

$ postgres-execute connection=postgres://postgres:postgres@postgres
SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'materialize_%';

> CREATE CLUSTER REPLICA storage.r1 SIZE = 'scale=1,workers=2';

! SELECT * FROM t1
regex:replication slot "materialize_\w+" does not exist

> SELECT error ~~ '%replication slot "materialize_%" does not exist%'
  FROM mz_internal.mz_source_statuses
  WHERE name = 't1'
true

> SELECT write_frontier IS NULL
  FROM mz_internal.mz_frontiers
  JOIN mz_tables ON id = object_id
  WHERE name = 't1'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
DO $$ BEGIN IF EXISTS (SELECT FROM pg_replication_slots WHERE slot_name LIKE 'materialize_%') THEN RAISE EXCEPTION 'the dropped slot was recreated'; END IF; END $$
