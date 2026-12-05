# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# What a sink's PostgreSQL role has to be allowed to do, and what the sink
# reports when it is not. The role starts with nothing. Each grant is added
# only after the sink has reported its absence, which shows that every one of
# them is needed, and the sink starts by itself once the last is in place.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_priv CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pgsink_role') THEN EXECUTE 'DROP OWNED BY pgsink_role'; EXECUTE 'DROP ROLE pgsink_role'; END IF; END $$;
CREATE ROLE pgsink_role LOGIN PASSWORD 'rolepass';
REVOKE TEMPORARY ON DATABASE postgres FROM PUBLIC;
CREATE SCHEMA pgsink_priv;
CREATE TABLE pgsink_priv.admin_keyed (a int PRIMARY KEY, b text);
CREATE TABLE pgsink_priv.admin_keyless (a int NOT NULL, b text);

> CREATE SECRET priv_pass AS 'rolepass'

> CREATE CONNECTION priv_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER pgsink_role,
    PASSWORD SECRET priv_pass
  )

> CREATE TABLE priv_t (a int NOT NULL, b text)

> INSERT INTO priv_t VALUES (1, 'one'), (2, 'two')

> CREATE SINK priv_own_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM priv_t
  INTO POSTGRES CONNECTION priv_conn (SCHEMA = 'pgsink_priv', TABLE = 'own')
  KEY (a) NOT ENFORCED

$ set-from-sql var=own-id
SELECT id FROM mz_sinks WHERE name = 'priv_own_snk'

# CREATE on the database, for the `materialize` schema that holds the
# progress table.

> SELECT bool_or(h.error ~ 'permission denied for database postgres')
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${own-id}' AND h.status = 'stalled'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
GRANT CREATE ON DATABASE postgres TO pgsink_role;

# USAGE and CREATE on the schema the target table goes into.

> SELECT bool_or(h.error ~ 'permission denied for schema pgsink_priv')
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${own-id}' AND h.status = 'stalled'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
GRANT USAGE, CREATE ON SCHEMA pgsink_priv TO pgsink_role;

# TEMPORARY on the database, for the table each window is staged in. Every
# role has it unless it has been taken away from PUBLIC, as it was above.

> SELECT bool_or(h.error ~ 'permission denied to create temporary tables in database "postgres"')
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${own-id}' AND h.status = 'stalled'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
GRANT TEMPORARY ON DATABASE postgres TO pgsink_role;

# That is all it needs for a table it creates itself.

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_priv.own
1 one
2 two

> SELECT status, error FROM mz_internal.mz_sink_statuses WHERE id = '${own-id}'
running <null>

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT c.relname::text, r.rolname::text FROM pg_class c JOIN pg_roles r ON r.oid = c.relowner WHERE c.oid IN ('pgsink_priv.own'::regclass, 'materialize.sink_progress'::regclass)
own pgsink_role
sink_progress pgsink_role

# A table somebody else owns needs to be readable and writable.

> CREATE SINK priv_admin_keyed_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM priv_t
  INTO POSTGRES CONNECTION priv_conn (SCHEMA = 'pgsink_priv', TABLE = 'admin_keyed')
  KEY (a) NOT ENFORCED

$ set-from-sql var=admin-keyed-id
SELECT id FROM mz_sinks WHERE name = 'priv_admin_keyed_snk'

> SELECT bool_or(h.error ~ 'permission denied for table admin_keyed')
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${admin-keyed-id}' AND h.status = 'stalled'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
GRANT SELECT, INSERT, UPDATE, DELETE ON pgsink_priv.admin_keyed TO pgsink_role;

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_priv.admin_keyed
1 one
2 two

# A privilege taken away while the sink runs halts it at the next window that
# needs it, and giving it back lets that window through, once.

$ postgres-execute connection=postgres://postgres:postgres@postgres
REVOKE UPDATE ON pgsink_priv.admin_keyed FROM pgsink_role;

> UPDATE priv_t SET b = 'uno' WHERE a = 1

> SELECT count(*) > 1
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${admin-keyed-id}' AND h.status = 'stalled' AND h.error ~ 'permission denied for table admin_keyed'
true

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_priv.own
1 uno
2 two

$ postgres-execute connection=postgres://postgres:postgres@postgres
GRANT UPDATE ON pgsink_priv.admin_keyed TO pgsink_role;

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_priv.admin_keyed
1 uno
2 two

# A table without a primary key needs a replica identity before rows can be
# deleted from it under a publication, and only its owner can set one. The
# sink says so, and starts once the owner has done it.

> CREATE SINK priv_admin_keyless_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM priv_t
  INTO POSTGRES CONNECTION priv_conn (SCHEMA = 'pgsink_priv', TABLE = 'admin_keyless')

$ set-from-sql var=admin-keyless-id
SELECT id FROM mz_sinks WHERE name = 'priv_admin_keyless_snk'

$ postgres-execute connection=postgres://postgres:postgres@postgres
GRANT SELECT, INSERT, UPDATE, DELETE ON pgsink_priv.admin_keyless TO pgsink_role;

> SELECT bool_or(h.error ~ 'must be owner of table admin_keyless')
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${admin-keyless-id}' AND h.status = 'stalled'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER TABLE pgsink_priv.admin_keyless REPLICA IDENTITY FULL;

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_priv.admin_keyless
1 uno
2 two

# A database that only allows reading.

$ postgres-execute connection=mz_system
ALTER CLUSTER ${arg.single-replica-cluster} SET (REPLICATION FACTOR 0);

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER ROLE pgsink_role SET default_transaction_read_only = on;

$ postgres-execute connection=mz_system
ALTER CLUSTER ${arg.single-replica-cluster} SET (REPLICATION FACTOR 1);

> SELECT bool_or(h.error ~ 'in a read-only transaction')
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${own-id}' AND h.status = 'stalled'
true

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER ROLE pgsink_role RESET default_transaction_read_only;

> INSERT INTO priv_t VALUES (3, 'three')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'own', count(*) FROM pgsink_priv.own UNION ALL SELECT 'admin_keyed', count(*) FROM pgsink_priv.admin_keyed UNION ALL SELECT 'admin_keyless', count(*) FROM pgsink_priv.admin_keyless
own 3
admin_keyed 3
admin_keyless 3

# A connection that cannot log in. Creating a sink does not try the
# connection, so the failure is the sink's to report, and the sink starts
# once the secret is corrected.

> CREATE SECRET priv_wrong_pass AS 'not the password'

> CREATE CONNECTION priv_wrong_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER pgsink_role,
    PASSWORD SECRET priv_wrong_pass
  ) WITH (VALIDATE = false)

> CREATE SINK priv_wrong_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM priv_t
  INTO POSTGRES CONNECTION priv_wrong_conn (SCHEMA = 'pgsink_priv', TABLE = 'wrong_pass')
  KEY (a) NOT ENFORCED

$ set-from-sql var=wrong-id
SELECT id FROM mz_sinks WHERE name = 'priv_wrong_snk'

> SELECT bool_or(h.error ~ 'password authentication failed for user "pgsink_role"')
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${wrong-id}' AND h.status = 'stalled'
true

> ALTER SECRET priv_wrong_pass AS 'rolepass'

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT count(*) FROM pgsink_priv.wrong_pass
3

# A database that does not exist, corrected by altering the connection.

> CREATE CONNECTION priv_nodb_conn TO POSTGRES (
    HOST postgres,
    DATABASE pgsink_no_such_database,
    USER pgsink_role,
    PASSWORD SECRET priv_pass
  ) WITH (VALIDATE = false)

> CREATE SINK priv_nodb_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM priv_t
  INTO POSTGRES CONNECTION priv_nodb_conn (SCHEMA = 'pgsink_priv', TABLE = 'no_db')
  KEY (a) NOT ENFORCED

$ set-from-sql var=nodb-id
SELECT id FROM mz_sinks WHERE name = 'priv_nodb_snk'

> SELECT bool_or(h.error ~ 'database "pgsink_no_such_database" does not exist')
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${nodb-id}' AND h.status = 'stalled'
true

> ALTER CONNECTION priv_nodb_conn SET (DATABASE = 'postgres')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT count(*) FROM pgsink_priv.no_db
3

# A host that does not resolve.

> CREATE CONNECTION priv_nohost_conn TO POSTGRES (
    HOST 'pgsink-no-such-host',
    DATABASE postgres,
    USER pgsink_role,
    PASSWORD SECRET priv_pass
  ) WITH (VALIDATE = false)

> CREATE SINK priv_nohost_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM priv_t
  INTO POSTGRES CONNECTION priv_nohost_conn (SCHEMA = 'pgsink_priv', TABLE = 'no_host')
  KEY (a) NOT ENFORCED

$ set-from-sql var=nohost-id
SELECT id FROM mz_sinks WHERE name = 'priv_nohost_snk'

> SELECT count(*) > 0
  FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = '${nohost-id}' AND h.status = 'stalled'
true

> ALTER CONNECTION priv_nohost_conn SET (HOST = 'postgres')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT count(*) FROM pgsink_priv.no_host
3

$ postgres-execute connection=postgres://postgres:postgres@postgres
GRANT TEMPORARY ON DATABASE postgres TO PUBLIC;
