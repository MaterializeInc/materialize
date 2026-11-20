# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# PostgreSQL cannot store the NUL character, in `text` or inside `jsonb`.
# Materialize can: JSON may hold `\u0000`, and text taken out of such JSON
# holds the character itself. A sink that meets such a value cannot write it.
# It has to halt and say which value PostgreSQL refused, and it has to carry
# on once the value is gone from the relation.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_nul CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_nul;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

> CREATE TABLE nul_t (id int NOT NULL, j jsonb)

> INSERT INTO nul_t VALUES (1, '{"k": "fine"}')

> CREATE MATERIALIZED VIEW nul_text AS SELECT id, j->>'k' AS t FROM nul_t

> CREATE SINK nul_json_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM nul_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_nul', TABLE = 'json')
  KEY (id) NOT ENFORCED

> CREATE SINK nul_text_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM nul_text
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_nul', TABLE = 'text')
  KEY (id) NOT ENFORCED

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT (SELECT count(*) FROM pgsink_nul.json), (SELECT count(*) FROM pgsink_nul.text)
1 1

> INSERT INTO nul_t VALUES (2, '{"k": "a\u0000b"}')

> SELECT length(t) FROM nul_text WHERE id = 2
3

> SELECT s.name,
    bool_or(h.error ~ 'unsupported Unicode escape sequence'),
    bool_or(h.error ~ 'invalid byte sequence for encoding "UTF8": 0x00')
  FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id
  WHERE s.name LIKE 'nul_%' AND h.status = 'stalled'
  GROUP BY s.name
nul_json_snk true false
nul_text_snk false true

# The value is taken out of the relation again, and a row is added.

> DELETE FROM nul_t WHERE id = 2

> INSERT INTO nul_t VALUES (3, '{"k": "after"}')

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'json', id, j->>'k' FROM pgsink_nul.json UNION ALL SELECT 'text', id, t FROM pgsink_nul.text
json 1 fine
json 3 after
text 1 fine
text 3 after

> SELECT name, status FROM mz_internal.mz_sink_statuses WHERE name LIKE 'nul_%'
nul_json_snk running
nul_text_snk running
