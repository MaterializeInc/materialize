# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# The statements that create, show, alter and drop a Postgres sink, the
# errors they give, and how the sink appears in the catalog.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_ddl CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_ddl;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

> CREATE CONNECTION ddl_kafka TO KAFKA (BROKER 'nowhere:9092', SECURITY PROTOCOL PLAINTEXT) WITH (VALIDATE = false)

> CREATE TABLE ddl_t (a int NOT NULL, b text)

> INSERT INTO ddl_t VALUES (1, 'one')

> CREATE VIEW ddl_v AS SELECT * FROM ddl_t

> CREATE INDEX ddl_idx ON ddl_t (a)

# The options of the target. TABLE is required, and each option is a string
# given once.

! CREATE SINK ddl_bad FROM ddl_t INTO POSTGRES CONNECTION pgsink_conn
contains:Postgres sink must specify TABLE

! CREATE SINK ddl_bad FROM ddl_t INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_ddl')
contains:Postgres sink must specify TABLE

! CREATE SINK ddl_bad FROM ddl_t INTO POSTGRES CONNECTION pgsink_conn (TABLE = 'a', TABLE = 'b')
contains:TABLE specified more than once

! CREATE SINK ddl_bad FROM ddl_t INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'a', SCHEMA = 'b', TABLE = 't')
contains:SCHEMA specified more than once

! CREATE SINK ddl_bad FROM ddl_t INTO POSTGRES CONNECTION pgsink_conn (TABLE = 5)
contains:invalid TABLE: cannot use value as string

! CREATE SINK ddl_bad FROM ddl_t INTO POSTGRES CONNECTION pgsink_conn (TABLE)
contains:invalid TABLE: must provide a string value

! CREATE SINK ddl_bad FROM ddl_t INTO POSTGRES CONNECTION pgsink_conn (TABLE = 't', DATABASE = 'd')
contains:Expected one of SCHEMA or TABLE

# What other sinks take and this one does not.

! CREATE SINK ddl_bad FROM ddl_t INTO POSTGRES CONNECTION pgsink_conn (TABLE = 't') FORMAT JSON
contains:Expected end of statement, found FORMAT

! CREATE SINK ddl_bad FROM ddl_t INTO POSTGRES CONNECTION pgsink_conn (TABLE = 't') KEY (a) NOT ENFORCED ENVELOPE UPSERT
contains:ENVELOPE is not supported for Postgres sinks

! CREATE SINK ddl_bad FROM ddl_t INTO POSTGRES CONNECTION pgsink_conn (TABLE = 't') ENVELOPE DEBEZIUM
contains:ENVELOPE is not supported for Postgres sinks

! CREATE SINK ddl_bad FROM ddl_t INTO POSTGRES CONNECTION pgsink_conn (TABLE = 't') WITH (VERSION = 1)
contains:CREATE SINK...WITH (VERSION..) is not allowed

! CREATE SINK ddl_bad FROM ddl_t INTO POSTGRES CONNECTION pgsink_conn (TABLE = 't') WITH (PARTITION STRATEGY = 'v0')
contains:CREATE SINK...WITH (PARTITION STRATEGY..) is not allowed

# What a sink can read from, and what it can write through.

! CREATE SINK ddl_bad FROM ddl_v INTO POSTGRES CONNECTION pgsink_conn (TABLE = 't')
contains:view ddl_v cannot be exported as a sink

! CREATE SINK ddl_bad FROM ddl_idx INTO POSTGRES CONNECTION pgsink_conn (TABLE = 't')
contains:index ddl_idx cannot be exported as a sink

! CREATE SINK ddl_bad FROM mz_tables INTO POSTGRES CONNECTION pgsink_conn (TABLE = 't')
contains:creating a sink directly on a catalog object not yet supported

! CREATE SINK ddl_bad FROM ddl_t INTO POSTGRES CONNECTION ddl_kafka (TABLE = 't')
contains:materialize.public.ddl_kafka is not a postgres connection

! CREATE SINK ddl_bad FROM ddl_t INTO POSTGRES CONNECTION ddl_missing (TABLE = 't')
contains:unknown catalog item 'ddl_missing'

! CREATE SINK ddl_bad FROM ddl_t INTO POSTGRES CONNECTION ddl_t (TABLE = 't')
contains:does not exist

# A sink, and how the catalog describes it.

> CREATE SINK ddl_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM ddl_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_ddl', TABLE = 'target')
  KEY (a) NOT ENFORCED
  WITH (SNAPSHOT = true)

! CREATE SINK ddl_snk FROM ddl_t INTO POSTGRES CONNECTION pgsink_conn (TABLE = 't')
contains:sink "materialize.public.ddl_snk" already exists

> CREATE SINK IF NOT EXISTS ddl_snk FROM ddl_t INTO POSTGRES CONNECTION pgsink_conn (TABLE = 't')

! CREATE SINK ddl_bad FROM ddl_snk INTO POSTGRES CONNECTION pgsink_conn (TABLE = 't')
contains:sink ddl_snk cannot be exported as a sink

$ set-from-sql var=sink-id
SELECT id FROM mz_sinks WHERE name = 'ddl_snk'

> SELECT name, type, connection_id = (SELECT id FROM mz_connections WHERE name = 'pgsink_conn'), envelope_type, format, key_format, value_format
  FROM mz_sinks WHERE name = 'ddl_snk'
ddl_snk postgres true <null> <null> <null> <null>

> SHOW SINKS
ddl_snk postgres ${arg.single-replica-cluster} ""

> SELECT create_sql FROM (SHOW CREATE SINK ddl_snk)
"CREATE SINK materialize.public.ddl_snk\nIN CLUSTER ${arg.single-replica-cluster}\nFROM materialize.public.ddl_t\nINTO\n    POSTGRES CONNECTION materialize.public.pgsink_conn (SCHEMA = 'pgsink_ddl', TABLE = 'target') KEY (a) NOT ENFORCED\nWITH (SNAPSHOT = true);"

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_ddl.target
1 one

# The sink holds on to what it reads from and writes through.

! DROP CONNECTION pgsink_conn
contains:cannot drop connection "pgsink_conn": still depended upon by sink "ddl_snk"

! DROP SECRET pgsink_pass
contains:cannot drop secret "pgsink_pass": still depended upon by connection "pgsink_conn"

! DROP TABLE ddl_t
contains:still depended upon

# Only the commit interval can be altered, and not the snapshot option.

! ALTER SINK ddl_snk SET (SNAPSHOT = false)
contains:ALTER SINK ... SET (SNAPSHOT) not yet supported

# Renaming the sink and giving it away change nothing about what it writes.
# The progress row is still found under the sink's id.

> ALTER SINK ddl_snk RENAME TO ddl_renamed

> CREATE ROLE ddl_owner

$ postgres-execute connection=mz_system
ALTER SINK materialize.public.ddl_renamed OWNER TO ddl_owner;

> SELECT s.name, r.name FROM mz_sinks s JOIN mz_roles r ON r.id = s.owner_id WHERE s.id = '${sink-id}'
ddl_renamed ddl_owner

> INSERT INTO ddl_t VALUES (2, 'two')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_ddl.target
1 one
2 two

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT sink_schema, sink_table, sink_id FROM materialize.sink_progress
pgsink_ddl target ${sink-id}

> SELECT status, error FROM mz_internal.mz_sink_statuses WHERE id = '${sink-id}'
running <null>

# Dropping the relation takes the sink with it. The target table is the
# user's data and stays as the sink left it.

> DROP TABLE ddl_t CASCADE

> SELECT count(*) FROM mz_sinks WHERE id = '${sink-id}'
0

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT a, b FROM pgsink_ddl.target
1 one
2 two

$ postgres-execute connection=mz_system
DROP ROLE ddl_owner;
