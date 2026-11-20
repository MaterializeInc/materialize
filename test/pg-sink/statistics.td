# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# What Materialize reports about a running Postgres sink: its status, its
# frontier, and the counts of what it staged and committed.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=mz_system
ALTER SYSTEM SET storage_statistics_collection_interval = 1000
ALTER SYSTEM SET storage_statistics_interval = 2000

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_stats CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_stats;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

> CREATE TABLE stats_t (a int NOT NULL, b text)

> INSERT INTO stats_t VALUES (1, 'one'), (2, 'two'), (3, 'three')

> CREATE SINK stats_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM stats_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_stats', TABLE = 'target')
  KEY (a) NOT ENFORCED

$ set-from-sql var=sink-id
SELECT id FROM mz_sinks WHERE name = 'stats_snk'

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT count(*) FROM pgsink_stats.target
3

> SELECT status, error FROM mz_internal.mz_sink_statuses WHERE id = '${sink-id}'
running <null>

> SELECT DISTINCT status FROM mz_internal.mz_sink_status_history WHERE sink_id = '${sink-id}'
starting
running

# Every update staged is one message, and it is committed with its window.
# The snapshot is three insertions.

> SELECT messages_staged, messages_committed, bytes_staged > 0
  FROM mz_internal.mz_sink_statistics WHERE id = '${sink-id}'
3 3 true

# An update is a retraction and an insertion, and a delete is a retraction.

> UPDATE stats_t SET b = 'uno' WHERE a = 1

> DELETE FROM stats_t WHERE a = 2

> SELECT messages_staged, messages_committed
  FROM mz_internal.mz_sink_statistics WHERE id = '${sink-id}'
6 6

# The frontier keeps moving while nothing changes, in Materialize and in the
# progress row, because a window with nothing in it still records progress.

$ set-from-sql var=frontier
SELECT write_frontier::text FROM mz_internal.mz_frontiers WHERE object_id = '${sink-id}'

> SELECT write_frontier::text::numeric > ${frontier} FROM mz_internal.mz_frontiers WHERE object_id = '${sink-id}'
true

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT mz_frontier > ${frontier} FROM materialize.sink_progress WHERE sink_id = '${sink-id}'
true

> SELECT messages_staged, messages_committed
  FROM mz_internal.mz_sink_statistics WHERE id = '${sink-id}'
6 6

# A halt shows up in the status and its history, with the error.

$ postgres-execute connection=postgres://postgres:postgres@postgres
DELETE FROM pgsink_stats.target WHERE a = 3;

> UPDATE stats_t SET b = 'tres' WHERE a = 3

> SELECT status, error ~ 'has diverged from what this sink wrote' FROM mz_internal.mz_sink_statuses WHERE id = '${sink-id}'
stalled true

> SELECT DISTINCT status FROM mz_internal.mz_sink_status_history WHERE sink_id = '${sink-id}'
starting
running
stalled

# The halted window was staged and not committed.

> SELECT messages_staged > 6, messages_committed
  FROM mz_internal.mz_sink_statistics WHERE id = '${sink-id}'
true 6

$ postgres-execute connection=postgres://postgres:postgres@postgres
INSERT INTO pgsink_stats.target VALUES (3, 'restored by hand');

> SELECT status, error FROM mz_internal.mz_sink_statuses WHERE id = '${sink-id}'
running <null>

> SELECT messages_committed FROM mz_internal.mz_sink_statistics WHERE id = '${sink-id}'
8

$ postgres-execute connection=mz_system
ALTER SYSTEM RESET storage_statistics_collection_interval
ALTER SYSTEM RESET storage_statistics_interval
