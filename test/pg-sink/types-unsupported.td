# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Column types that exist only in Materialize. A sink over one of them has to
# say which column and which type it cannot write, and must leave nothing
# behind in PostgreSQL.
#
# The checks read `mz_sink_status_history`, because a halted sink is
# restarted and spends part of its time `starting`.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_unsupported CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_unsupported;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

> CREATE TABLE unsupported_t (
    id int NOT NULL,
    u2 uint2,
    u4 uint4,
    u8 uint8,
    l int list,
    m map[text => int],
    mts mz_timestamp,
    au4 uint4[],
    ok text
  )

> INSERT INTO unsupported_t VALUES (1, 1, 2, 3, LIST[1, 2], '{a => 1}', 4, '{5}', 'fine')

> CREATE MATERIALIZED VIEW unsupported_u2 AS SELECT id, u2 FROM unsupported_t
> CREATE MATERIALIZED VIEW unsupported_u4 AS SELECT id, u4 FROM unsupported_t
> CREATE MATERIALIZED VIEW unsupported_u8 AS SELECT id, u8 FROM unsupported_t
> CREATE MATERIALIZED VIEW unsupported_l AS SELECT id, l FROM unsupported_t
> CREATE MATERIALIZED VIEW unsupported_m AS SELECT id, m FROM unsupported_t
> CREATE MATERIALIZED VIEW unsupported_mts AS SELECT id, mts FROM unsupported_t
> CREATE MATERIALIZED VIEW unsupported_au4 AS SELECT id, au4 FROM unsupported_t
> CREATE MATERIALIZED VIEW unsupported_rec AS SELECT id, ROW(id, ok) AS rec FROM unsupported_t
> CREATE MATERIALIZED VIEW unsupported_i2v AS SELECT id, '1 2'::int2vector AS i2v FROM unsupported_t
> CREATE MATERIALIZED VIEW unsupported_acl AS SELECT name, privileges AS acl FROM mz_databases

> CREATE SINK unsupported_u2_snk IN CLUSTER ${arg.single-replica-cluster} FROM unsupported_u2
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_unsupported', TABLE = 'u2')
> CREATE SINK unsupported_u4_snk IN CLUSTER ${arg.single-replica-cluster} FROM unsupported_u4
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_unsupported', TABLE = 'u4')
> CREATE SINK unsupported_u8_snk IN CLUSTER ${arg.single-replica-cluster} FROM unsupported_u8
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_unsupported', TABLE = 'u8')
> CREATE SINK unsupported_l_snk IN CLUSTER ${arg.single-replica-cluster} FROM unsupported_l
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_unsupported', TABLE = 'l')
> CREATE SINK unsupported_m_snk IN CLUSTER ${arg.single-replica-cluster} FROM unsupported_m
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_unsupported', TABLE = 'm')
> CREATE SINK unsupported_mts_snk IN CLUSTER ${arg.single-replica-cluster} FROM unsupported_mts
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_unsupported', TABLE = 'mts')
> CREATE SINK unsupported_au4_snk IN CLUSTER ${arg.single-replica-cluster} FROM unsupported_au4
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_unsupported', TABLE = 'au4')
> CREATE SINK unsupported_rec_snk IN CLUSTER ${arg.single-replica-cluster} FROM unsupported_rec
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_unsupported', TABLE = 'rec')
> CREATE SINK unsupported_i2v_snk IN CLUSTER ${arg.single-replica-cluster} FROM unsupported_i2v
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_unsupported', TABLE = 'i2v')
> CREATE SINK unsupported_acl_snk IN CLUSTER ${arg.single-replica-cluster} FROM unsupported_acl
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_unsupported', TABLE = 'acl')

# An array is reported by the type of its elements.

> SELECT DISTINCT s.name, h.error
  FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id
  WHERE s.name LIKE 'unsupported_%' AND h.status = 'stalled'
unsupported_u2_snk "postgres: column u2: type uint2 is not supported by Postgres sinks"
unsupported_u4_snk "postgres: column u4: type uint4 is not supported by Postgres sinks"
unsupported_u8_snk "postgres: column u8: type uint8 is not supported by Postgres sinks"
unsupported_l_snk "postgres: column l: type list is not supported by Postgres sinks"
unsupported_m_snk "postgres: column m: type map is not supported by Postgres sinks"
unsupported_mts_snk "postgres: column mts: type mz_timestamp is not supported by Postgres sinks"
unsupported_au4_snk "postgres: column au4: type uint4 is not supported by Postgres sinks"
unsupported_rec_snk "postgres: column rec: type record is not supported by Postgres sinks"
unsupported_i2v_snk "postgres: column i2v: type int2vector is not supported by Postgres sinks"
unsupported_acl_snk "postgres: column acl: type mz_aclitem is not supported by Postgres sinks"

# A relation with supported columns around the unsupported one names the
# right column.

> CREATE SINK unsupported_mixed_snk IN CLUSTER ${arg.single-replica-cluster} FROM unsupported_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_unsupported', TABLE = 'mixed')
  KEY (id) NOT ENFORCED

> SELECT DISTINCT h.error
  FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id
  WHERE s.name = 'unsupported_mixed_snk' AND h.status = 'stalled'
"postgres: column u2: type uint2 is not supported by Postgres sinks"

# None of these sinks got as far as creating a table, or the progress table.

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT count(*) FROM pg_tables WHERE schemaname IN ('pgsink_unsupported', 'materialize')
0

# The sinks can be dropped, and the same relation can be sunk once the
# unsupported columns are cast or projected away.

> DROP SINK unsupported_u2_snk, unsupported_u4_snk, unsupported_u8_snk, unsupported_l_snk, unsupported_m_snk, unsupported_mts_snk, unsupported_au4_snk, unsupported_rec_snk, unsupported_i2v_snk, unsupported_acl_snk, unsupported_mixed_snk

> CREATE MATERIALIZED VIEW unsupported_cast AS
  SELECT id, u2::int4 AS u2, u4::int8 AS u4, u8::numeric AS u8, mts::text AS mts, ok FROM unsupported_t

> CREATE SINK unsupported_cast_snk IN CLUSTER ${arg.single-replica-cluster} FROM unsupported_cast
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_unsupported', TABLE = 'cast_target')
  KEY (id) NOT ENFORCED

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT id, u2, u4, u8::text, mts, ok FROM pgsink_unsupported.cast_target
1 1 2 3 4 fine

> SELECT status, error FROM mz_internal.mz_sink_statuses WHERE name = 'unsupported_cast_snk'
running <null>
