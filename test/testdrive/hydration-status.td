# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Test reporting of dataflow hydration status through
# `mz_internal.mz_compute_hydration_statuses`,
# `mz_internal.mz_hydration_statuses`, and
# `mz_internal.mz_compute_operator_hydration_statuses`.
#
# Note that all of the below tests only assert that the `hydrated` flag
# eventually becomes `true`, not that it starts off as `false`. That's because
# we have no control about the hydration timing of dataflows or the update
# cadence of the hydration introspection relations, so we have no reliable way
# of ensuring that a query arrives before a dataflow has hydrated.
#
# These tests rely on testdrive's retry feature, as dataflows can take an
# unknown (but hopefully small) time to hydrate. Furthermore, the queried
# introspection relations are asynchronously updated, so DDL commands are not
# immediately reflected there.

# Durable hydration history is collected by a background sweep, which visits one
# replica per cycle. Shorten its cadence so episodes land within this test's
# retry budget.
$ postgres-execute connection=mz_system
ALTER SYSTEM SET log_filter = 'info,mz_adapter::coord::hydration_history=debug,mz_adapter::frontend_read_then_write=debug';
ALTER SYSTEM SET hydration_history_collection_interval = '1s';
# Pin retention too: CI randomizes it, and a short period would prune the
# episodes asserted below before the assertions run.
ALTER SYSTEM SET hydration_history_retention_period = '30d';
ALTER SYSTEM SET replica_hydration_history_retention_period = '120d';
# Keep both publications of the process resource observations fresh enough to
# compare within the test's retry budget.
ALTER SYSTEM SET mz_metrics_usage_refresh_interval = '1s';
ALTER SYSTEM SET compute_prometheus_introspection_scrape_interval = '1s';

> CREATE CLUSTER test REPLICAS (hydrated_test_1 (SIZE 'scale=2,workers=2'))
> SET cluster = test

# Test that on an empty cluster only the introspection indexes show up.
# Introspection subscribes do not show up because the hydration introspection
# relations exclude transient dataflow.

> SELECT DISTINCT left(h.object_id, 2), h.hydrated
  FROM mz_internal.mz_compute_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  WHERE r.name LIKE 'hydrated_test%';
si true

> SELECT DISTINCT left(h.object_id, 2), h.hydrated
  FROM mz_internal.mz_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  WHERE r.name LIKE 'hydrated_test%';
si true

# No operator-level hydration status logging for introspection dataflows.
> SELECT DISTINCT left(h.object_id, 1), h.hydrated
  FROM mz_internal.mz_compute_operator_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  WHERE r.name LIKE 'hydrated_test%';

# A system-only replica hydration episode has no objects eligible for object
# history. Its existence also proves the collector excludes its own transient
# subscribe, whose intervals would otherwise show up as spurious episodes in
# later snapshots.
> SELECT h.status, h.object_count
  FROM mz_internal.mz_replica_hydration_history AS h
  JOIN mz_catalog.mz_cluster_replicas AS r ON r.id = h.replica_id
  WHERE r.name = 'hydrated_test_1'
  ORDER BY h.started_at DESC
  LIMIT 1;
hydrated 0

# System clusters participate in the collection rotation too.
> SELECT count(*) > 0,
         bool_and(h.status = 'hydrated'
                  AND h.finished_at IS NOT NULL
                  AND h.started_at <= h.finished_at)
  FROM mz_internal.mz_replica_hydration_history AS h
  JOIN mz_catalog.mz_cluster_replicas AS r ON r.id = h.replica_id
  JOIN mz_catalog.mz_clusters AS c ON c.id = r.cluster_id AND c.id = h.cluster_id
  WHERE c.name = 'mz_catalog_server';
true true

# Test adding new compute dataflows.

> CREATE TABLE t (a int)
> CREATE INDEX idx ON t (a)
> CREATE MATERIALIZED VIEW mv AS SELECT * FROM t
> CREATE MATERIALIZED VIEW mv_const AS SELECT 1

> SELECT o.name, r.name, h.hydrated, h.hydration_time IS NOT NULL
  FROM mz_internal.mz_compute_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%';
idx      hydrated_test_1 true true
mv       hydrated_test_1 true true
mv_const hydrated_test_1 true false

# Durable history for the objects that hydrated on this replica. Collection
# samples current state, so an object that disappears before its replica's turn is
# not recorded at all.
#
# `mv_const` history is deliberately not asserted on either way. A completed MV
# can retain runtime measurements, or have no measurements on a replica that
# starts with its output already sealed. Sampling can also miss an episode that
# is retracted before the replica's turn. `idx` and `mv` keep their dataflows
# installed, so their episodes are stable.
#
# The recorded interval must be ordered. The stamps are aggregated over a
# replica's workers, so the ends can come from different process clocks and the
# duration carries their skew. Taking the earliest installation and latest
# hydration preserves ordering. The coalesce covers a NULL start, which the
# replica no longer produces but the column still permits.
> SELECT o.name, r.name, h.status,
         h.installed_at <= h.hydrated_at,
         coalesce(h.installed_at <= h.started_at AND h.started_at <= h.hydrated_at, true)
  FROM mz_internal.mz_object_hydration_history AS h
  JOIN mz_internal.mz_object_global_ids AS g ON g.global_id = h.object_id
  JOIN mz_catalog.mz_objects AS o ON o.id = g.id
  JOIN mz_catalog.mz_cluster_replicas AS r ON r.id = h.replica_id
  WHERE o.name IN ('idx', 'mv')
  ORDER BY o.name, r.name;
idx hydrated_test_1 hydrated true true
mv  hydrated_test_1 hydrated true true

# Replica history rolls overlapping object intervals into one episode and waits
# for every configured process to publish resource observations. The exact
# number of initial episodes depends on whether these sequential DDL statements
# overlapped, so assert the stable properties here.
> SELECT count(*) > 0,
         bool_and(h.status = 'hydrated' AND h.started_at <= h.finished_at),
         bool_or(h.object_count > 0)
  FROM mz_internal.mz_replica_hydration_history AS h
  JOIN mz_catalog.mz_cluster_replicas AS r ON r.id = h.replica_id
  WHERE r.name = 'hydrated_test_1';
true true true

# Installing an object after the replica is fully hydrated starts a new replica
# episode. Its boundaries match the same per-object aggregates used by object
# history.
> SET cluster_replica = hydrated_test_1

> SELECT count(*) > 0
  FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metrics_resource_usage';
true

$ set-from-sql var=memory-peak-before
SELECT coalesce(max(value)::text, '-1')
FROM mz_introspection.mz_cluster_replica_resource_usage
WHERE source = 'cgroup'
  AND metric = 'memory_peak'

$ set-from-sql var=disk-peak-before
SELECT coalesce(coalesce(
    max(value) FILTER (
        WHERE source = 'statvfs'
          AND metric = 'fs_used_peak'
    ),
    max(value) FILTER (
        WHERE source = 'cgroup'
          AND metric = 'swap_peak'
    )
)::text, '-1')
FROM mz_introspection.mz_cluster_replica_resource_usage

> RESET cluster_replica

> CREATE INDEX replica_episode_idx ON t (a + 1)

# This timeout bounds the complete production path: installing the targeted
# subscribe, evaluating the connected-component query, and committing through
# OCC. It is intentionally generous for debug builds but far below the
# collector's five-minute mutation timeout. Test configurations with a larger
# default can raise this bound for sanitizer overhead.
$ set-sql-timeout duration=20s

> SELECT rh.process_id, rh.status, rh.object_count,
         rh.started_at = oh.installed_at,
         rh.finished_at = oh.hydrated_at
  FROM mz_internal.mz_replica_hydration_history AS rh
  JOIN mz_internal.mz_object_hydration_history AS oh
    ON oh.replica_id = rh.replica_id
   AND oh.installed_at = rh.started_at
  JOIN mz_internal.mz_object_global_ids AS g ON g.global_id = oh.object_id
  JOIN mz_catalog.mz_objects AS o ON o.id = g.id
  WHERE o.name = 'replica_episode_idx'
  ORDER BY rh.process_id;
0 hydrated 1 true true
1 hydrated 1 true true

# The Prometheus registry and resource-usage log publish the same process
# sampler independently. A Prometheus scrape after collection can observe a
# higher process-lifetime peak, so the maximum recorded peak is bracketed by
# the maximum across process resource logs before collection and the maximum
# across Prometheus series after it rather than required to equal the later
# scrape. Metric availability must agree.
> SET cluster_replica = hydrated_test_1

> WITH recorded AS (
      SELECT max(rh.peak_memory_bytes) AS peak_memory_bytes,
             max(rh.peak_disk_bytes) AS peak_disk_bytes
      FROM mz_internal.mz_replica_hydration_history AS rh
      JOIN mz_internal.mz_object_hydration_history AS oh
        ON oh.replica_id = rh.replica_id
       AND oh.installed_at = rh.started_at
      JOIN mz_internal.mz_object_global_ids AS g ON g.global_id = oh.object_id
      JOIN mz_catalog.mz_objects AS o ON o.id = g.id
      WHERE o.name = 'replica_episode_idx'
  ), prometheus AS (
      SELECT
          count(DISTINCT process_id) AS process_count,
          max(value) FILTER (
              WHERE labels -> 'source' = 'cgroup'
                AND labels -> 'metric' = 'memory_peak'
          ) AS peak_memory_bytes,
          coalesce(
              max(value) FILTER (
                  WHERE labels -> 'source' = 'statvfs'
                    AND labels -> 'metric' = 'fs_used_peak'
              ),
              max(value) FILTER (
                  WHERE labels -> 'source' = 'cgroup'
                    AND labels -> 'metric' = 'swap_peak'
              )
          ) AS peak_disk_bytes
      FROM mz_introspection.mz_cluster_prometheus_metrics
      WHERE metric_name = 'mz_metrics_resource_usage'
  )
  SELECT
      p.process_count = 2,
      CASE WHEN p.peak_memory_bytes IS NULL THEN
          r.peak_memory_bytes IS NULL AND ${memory-peak-before}::double precision = -1
      ELSE
          r.peak_memory_bytes IS NOT NULL
          AND ${memory-peak-before}::double precision <= r.peak_memory_bytes::double precision
          AND r.peak_memory_bytes::double precision <= p.peak_memory_bytes
      END,
      CASE WHEN p.peak_disk_bytes IS NULL THEN
          r.peak_disk_bytes IS NULL AND ${disk-peak-before}::double precision = -1
      ELSE
          r.peak_disk_bytes IS NOT NULL
          AND ${disk-peak-before}::double precision <= r.peak_disk_bytes::double precision
          AND r.peak_disk_bytes::double precision <= p.peak_disk_bytes
      END
  FROM recorded AS r
  CROSS JOIN prometheus AS p;
true true true

> RESET cluster_replica

$ set-sql-timeout duration=default

> DROP INDEX replica_episode_idx

> SELECT o.name, r.name, h.hydrated
  FROM mz_internal.mz_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%';
idx      hydrated_test_1 true
mv       hydrated_test_1 true
mv_const hydrated_test_1 true

# While `mv_const` exists, its completed dataflow may have raw operator rows or
# none at all. In each live-replica check, omit its group only when every retained
# row is hydrated. Unhydrated rows must fail, as must missing or unhydrated rows
# for the other objects. Post-DROP checks do not apply this allowance.
> SELECT o.name, r.name, bool_and(h.hydrated)
  FROM mz_internal.mz_compute_operator_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%'
  GROUP BY o.name, r.name
  HAVING o.name <> 'mv_const' OR bool_and(h.hydrated) IS NOT TRUE;
idx      hydrated_test_1 true
mv       hydrated_test_1 true

# Test adding new replicas.

> CREATE CLUSTER REPLICA test.hydrated_test_2 SIZE 'scale=1,workers=1'

> SELECT o.name, r.name, h.hydrated, h.hydration_time IS NOT NULL
  FROM mz_internal.mz_compute_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%';
idx      hydrated_test_1 true true
idx      hydrated_test_2 true true
mv       hydrated_test_1 true true
mv       hydrated_test_2 true true
mv_const hydrated_test_1 true false
mv_const hydrated_test_2 true false

> SELECT o.name, r.name, h.status
  FROM mz_internal.mz_object_hydration_history AS h
  JOIN mz_internal.mz_object_global_ids AS g ON g.global_id = h.object_id
  JOIN mz_catalog.mz_objects AS o ON o.id = g.id
  JOIN mz_catalog.mz_cluster_replicas AS r ON r.id = h.replica_id
  WHERE o.name IN ('idx', 'mv')
  ORDER BY o.name, r.name;
idx hydrated_test_1 hydrated
idx hydrated_test_2 hydrated
mv  hydrated_test_1 hydrated
mv  hydrated_test_2 hydrated

> SELECT o.name, r.name, h.hydrated
  FROM mz_internal.mz_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%';
idx      hydrated_test_1 true
idx      hydrated_test_2 true
mv       hydrated_test_1 true
mv       hydrated_test_2 true
mv_const hydrated_test_1 true
mv_const hydrated_test_2 true

> SELECT o.name, r.name, bool_and(h.hydrated)
  FROM mz_internal.mz_compute_operator_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%'
  GROUP BY o.name, r.name
  HAVING o.name <> 'mv_const' OR bool_and(h.hydrated) IS NOT TRUE;
idx      hydrated_test_1 true
idx      hydrated_test_2 true
mv       hydrated_test_1 true
mv       hydrated_test_2 true

# Test dropping replicas.

> DROP CLUSTER REPLICA test.hydrated_test_1

# History outlives the replica it describes, so dropping a replica retracts
# nothing. Repeated sweeps must also not duplicate an already recorded episode.
> SELECT count(*)
  FROM mz_internal.mz_object_hydration_history AS h
  JOIN mz_internal.mz_object_global_ids AS g ON g.global_id = h.object_id
  JOIN mz_catalog.mz_objects AS o ON o.id = g.id
  WHERE o.name IN ('idx', 'mv');
4

> SELECT o.name, r.name, h.hydrated, h.hydration_time IS NOT NULL
  FROM mz_internal.mz_compute_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%';
idx      hydrated_test_2 true true
mv       hydrated_test_2 true true
mv_const hydrated_test_2 true false

> SELECT o.name, r.name, h.hydrated
  FROM mz_internal.mz_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%';
idx      hydrated_test_2 true
mv       hydrated_test_2 true
mv_const hydrated_test_2 true

> SELECT o.name, r.name, bool_and(h.hydrated)
  FROM mz_internal.mz_compute_operator_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%'
  GROUP BY o.name, r.name
  HAVING o.name <> 'mv_const' OR bool_and(h.hydrated) IS NOT TRUE;
idx      hydrated_test_2 true
mv       hydrated_test_2 true

> DROP CLUSTER REPLICA test.hydrated_test_2

> SELECT o.name, r.name, h.hydrated, h.hydration_time IS NOT NULL
  FROM mz_internal.mz_compute_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%';

> SELECT o.name, r.name, h.hydrated
  FROM mz_internal.mz_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%';

> SELECT o.name, r.name, bool_and(h.hydrated)
  FROM mz_internal.mz_compute_operator_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%'
  GROUP BY o.name, r.name;

# Test dropping dataflows.

> CREATE CLUSTER REPLICA test.hydrated_test_3 SIZE 'scale=1,workers=1'

> SELECT o.name, r.name, h.hydrated, h.hydration_time IS NOT NULL
  FROM mz_internal.mz_compute_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%';
idx      hydrated_test_3 true true
mv       hydrated_test_3 true true
mv_const hydrated_test_3 true false

> SELECT o.name, r.name, h.hydrated
  FROM mz_internal.mz_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%';
idx      hydrated_test_3 true
mv       hydrated_test_3 true
mv_const hydrated_test_3 true

> SELECT o.name, r.name, bool_and(h.hydrated)
  FROM mz_internal.mz_compute_operator_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%'
  GROUP BY o.name, r.name
  HAVING o.name <> 'mv_const' OR bool_and(h.hydrated) IS NOT TRUE;
idx      hydrated_test_3 true
mv       hydrated_test_3 true

# mv reads from idx, so it is dropped first and recreated once idx is gone.
> DROP MATERIALIZED VIEW mv;
> DROP INDEX idx;
> CREATE MATERIALIZED VIEW mv AS SELECT * FROM t;
> DROP MATERIALIZED VIEW mv_const;

> SELECT o.name, r.name, h.hydrated, h.hydration_time IS NOT NULL
  FROM mz_internal.mz_compute_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%';
mv  hydrated_test_3 true true

> SELECT o.name, r.name, h.hydrated
  FROM mz_internal.mz_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%';
mv  hydrated_test_3 true

> SELECT o.name, r.name, bool_and(h.hydrated)
  FROM mz_internal.mz_compute_operator_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%'
  GROUP BY o.name, r.name;
mv  hydrated_test_3 true

# Test adding new storage dataflows.

> BEGIN
> CREATE SOURCE src
  IN CLUSTER test
  FROM LOAD GENERATOR auction (UP TO 100);

> CREATE TABLE accounts FROM SOURCE src (REFERENCE accounts);
> CREATE TABLE auctions FROM SOURCE src (REFERENCE auctions);
> CREATE TABLE bids FROM SOURCE src (REFERENCE bids);
> CREATE TABLE organizations FROM SOURCE src (REFERENCE organizations);
> CREATE TABLE users FROM SOURCE src (REFERENCE users);
> COMMIT

> CREATE CONNECTION kafka_conn
  TO KAFKA (BROKER '${testdrive.kafka-addr}', SECURITY PROTOCOL PLAINTEXT)
> CREATE CONNECTION csr_conn
  TO CONFLUENT SCHEMA REGISTRY (URL '${testdrive.schema-registry-url}')
> CREATE SINK snk
  IN CLUSTER test
  FROM mv
  INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-sink1-${testdrive.seed}')
  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
  ENVELOPE DEBEZIUM

# Webhook sources are not backed by dataflows, so they have no concept of
# hydration and shouldn't show up in mz_hydration_statuses.
> CREATE SOURCE web IN CLUSTER test FROM WEBHOOK BODY FORMAT JSON

> SELECT o.name, r.name, h.hydrated
  FROM mz_internal.mz_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%';
mv            hydrated_test_3 true
src           hydrated_test_3 true
snk           hydrated_test_3 true

# Test dropping replicas.

> DROP CLUSTER REPLICA test.hydrated_test_3

> SELECT o.name, r.name, h.hydrated
  FROM mz_internal.mz_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%';

# Test adding new replicas.

> CREATE CLUSTER REPLICA test.hydrated_test_4 SIZE 'scale=1,workers=1'

> SELECT o.name, r.name, h.hydrated
  FROM mz_internal.mz_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%';
mv            hydrated_test_4 true
src           hydrated_test_4 true
snk           hydrated_test_4 true

# Test dropping dataflows.

> DROP SINK snk
> DROP SOURCE src CASCADE
> DROP MATERIALIZED VIEW mv

# Retention runs in the same sweep on the catalog server. It retracts aged-out rows
# through the same OCC path, in bounded batches. Object retention must not expire
# replica history.
$ set-from-sql var=retained-replica-history
SELECT jsonb_agg(jsonb_build_object(
    'replica_id', replica_id, 'started_at', started_at, 'process_id', process_id
))::text
FROM mz_internal.mz_replica_hydration_history

> SELECT jsonb_array_length('${retained-replica-history}'::jsonb) > 0;
true

$ postgres-execute connection=mz_system
ALTER SYSTEM SET hydration_history_retention_period = '0s';

> SELECT count(*) FROM mz_internal.mz_object_hydration_history;
0

> SELECT jsonb_agg(jsonb_build_object(
      'replica_id', replica_id, 'started_at', started_at, 'process_id', process_id
  )) @> '${retained-replica-history}'::jsonb
  FROM mz_internal.mz_replica_hydration_history;
true

# Conversely, replica retention must not expire object history.
$ postgres-execute connection=mz_system
ALTER SYSTEM SET hydration_history_retention_period = '30d';
ALTER SYSTEM SET replica_hydration_history_retention_period = '0s';

> CREATE MATERIALIZED VIEW retention_probe AS SELECT * FROM t;

# History collection visits replicas serially. The collection interval is not
# a per-replica visibility bound, so allow a full sweep for this observation.
$ set-sql-timeout duration=60s

> SELECT count(*) > 0
  FROM mz_internal.mz_object_hydration_history AS h
  JOIN mz_internal.mz_object_global_ids AS g ON g.global_id = h.object_id
  JOIN mz_catalog.mz_objects AS o ON o.id = g.id
  WHERE o.name = 'retention_probe';
true

$ set-sql-timeout duration=default

> SELECT count(*) FROM mz_internal.mz_replica_hydration_history;
0

> SELECT count(*) > 0
  FROM mz_internal.mz_object_hydration_history AS h
  JOIN mz_internal.mz_object_global_ids AS g ON g.global_id = h.object_id
  JOIN mz_catalog.mz_objects AS o ON o.id = g.id
  WHERE o.name = 'retention_probe';
true

> DROP MATERIALIZED VIEW retention_probe;

> SELECT o.name, r.name, h.hydrated
  FROM mz_internal.mz_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%';

# Test hydration status reporting with WMR dataflows.

> CREATE MATERIALIZED VIEW mv_wmr AS
  WITH MUTUALLY RECURSIVE
      x (a int) AS (
          SELECT * FROM t
          UNION ALL
          SELECT a + 1 FROM x WHERE a < 10
      )
  SELECT * FROM x;
> CREATE MATERIALIZED VIEW mv_wmr_const AS
  WITH MUTUALLY RECURSIVE
      x (a int) AS (
          VALUES (1)
          UNION ALL
          SELECT a + 1 FROM x WHERE a < 10
      )
  SELECT * FROM x;
> CREATE MATERIALIZED VIEW mv_wmr_stuck AS
  WITH MUTUALLY RECURSIVE
      x (a int) AS (
          VALUES (1)
          UNION ALL
          SELECT a + 1 FROM x
      )
  SELECT * FROM x;

> SELECT o.name, r.name, h.hydrated, h.hydration_time IS NOT NULL
  FROM mz_internal.mz_compute_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%';
mv_wmr       hydrated_test_4 true  true
mv_wmr_const hydrated_test_4 true  false
mv_wmr_stuck hydrated_test_4 false false

> SELECT o.name, r.name, h.hydrated
  FROM mz_internal.mz_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%';
mv_wmr       hydrated_test_4 true
mv_wmr_const hydrated_test_4 true
mv_wmr_stuck hydrated_test_4 false

# The completed recursive constant MV has the same optional raw measurements
# as `mv_const`. The stuck MV must still be present and unhydrated.
> SELECT o.name, r.name, bool_and(h.hydrated)
  FROM mz_internal.mz_compute_operator_hydration_statuses h
  JOIN mz_cluster_replicas r ON (r.id = h.replica_id)
  JOIN mz_objects o ON (o.id = h.object_id)
  WHERE
      r.name LIKE 'hydrated_test%' AND
      o.id NOT LIKE 's%'
  GROUP BY o.name, r.name
  HAVING o.name <> 'mv_wmr_const' OR bool_and(h.hydrated) IS NOT TRUE;
mv_wmr       hydrated_test_4 true
mv_wmr_stuck hydrated_test_4 false

> DROP MATERIALIZED VIEW mv_wmr
> DROP MATERIALIZED VIEW mv_wmr_const
> DROP MATERIALIZED VIEW mv_wmr_stuck

# An in-progress replica episode must not block recording an earlier,
# disconnected completed episode. A gate that waits for every live export to
# hydrate is lossy, not just late: once the in-progress episode completes it is
# the latest, and the earlier episode is never recorded. Retention is 0s while
# this fixture is arranged. Collection remains active with sweep-scoped cutoffs.

> CREATE CLUSTER episodes REPLICAS (episodes_r1 (SIZE 'scale=1,workers=1'))
> SET cluster = episodes

> CREATE INDEX episode_a_idx ON t (a)

# Wait until every non-transient export on the replica has hydrated before
# installing the stuck view. A's interval can sit inside the introspection log
# indexes' interval (they hydrate concurrently), so only a fully hydrated
# replica guarantees that the stuck view's interval starts a new episode
# instead of connecting to the one containing A.
> SET cluster_replica = episodes_r1

> SELECT count(*) > 0 AND count(*) = count(h.hydrated_at),
         count(*) FILTER (WHERE o.name = 'episode_a_idx') = 1
  FROM mz_introspection.mz_compute_hydration_times_per_worker AS h
  LEFT JOIN mz_internal.mz_object_global_ids AS g ON g.global_id = h.export_id
  LEFT JOIN mz_catalog.mz_objects AS o ON o.id = g.id
  WHERE h.export_id NOT LIKE 't%';
true true

# The finish of the episode containing A: the latest hydration on the fully
# hydrated replica. Stamps are immutable, and nothing else is installed before
# the stuck view, so this is the finish the collector must record.
$ set-from-sql var=episode-finished-at
SELECT max(hydrated_at)::text
FROM mz_introspection.mz_compute_hydration_times_per_worker
WHERE export_id NOT LIKE 't%'

> RESET cluster_replica

# Whether this view is stuck or merely slow is not observable from the
# hydration log, so its open interval is an in-progress episode, not an error.
> CREATE MATERIALIZED VIEW episode_stuck AS
  WITH MUTUALLY RECURSIVE
      x (a int) AS (
          VALUES (1)
          UNION ALL
          SELECT a + 1 FROM x
      )
  SELECT * FROM x;

> SET cluster_replica = episodes_r1

> SELECT count(*) > 0 AND count(h.hydrated_at) = 0
  FROM mz_introspection.mz_compute_hydration_times_per_worker AS h
  JOIN mz_internal.mz_object_global_ids AS g ON g.global_id = h.export_id
  JOIN mz_catalog.mz_objects AS o ON o.id = g.id
  WHERE o.name = 'episode_stuck';
true

> RESET cluster_replica

> CREATE INDEX episode_b_idx ON t (a + 1)

# B hydrates while the stuck view's interval is open, which connects B to the
# in-progress episode: the episode containing A finished before the stuck view
# was installed, B after.
> SET cluster_replica = episodes_r1

> WITH
      u AS (
          SELECT min(h.installed_at) AS installed_at
          FROM mz_introspection.mz_compute_hydration_times_per_worker AS h
          JOIN mz_internal.mz_object_global_ids AS g ON g.global_id = h.export_id
          JOIN mz_catalog.mz_objects AS o ON o.id = g.id
          WHERE o.name = 'episode_stuck'
      ),
      b AS (
          SELECT max(h.hydrated_at) AS finished_at,
                 count(*) > 0 AND count(*) = count(h.hydrated_at) AS hydrated
          FROM mz_introspection.mz_compute_hydration_times_per_worker AS h
          JOIN mz_internal.mz_object_global_ids AS g ON g.global_id = h.export_id
          JOIN mz_catalog.mz_objects AS o ON o.id = g.id
          WHERE o.name = 'episode_b_idx'
      )
  SELECT TIMESTAMPTZ '${episode-finished-at}' < u.installed_at,
         u.installed_at <= b.finished_at,
         b.hydrated
  FROM u, b;
true true true

$ set-from-sql var=stuck-installed-at
SELECT min(h.installed_at)::text
FROM mz_introspection.mz_compute_hydration_times_per_worker AS h
JOIN mz_internal.mz_object_global_ids AS g ON g.global_id = h.export_id
JOIN mz_catalog.mz_objects AS o ON o.id = g.id
WHERE o.name = 'episode_stuck'

> RESET cluster_replica

# Re-enabling retention lets episodes be recorded again. Exactly A's episode
# lands: it is the latest completed episode disconnected from the in-progress
# one, which is not recorded (it never completes here) and carries B with it.
$ postgres-execute connection=mz_system
ALTER SYSTEM SET hydration_history_retention_period = '30d';
ALTER SYSTEM SET replica_hydration_history_retention_period = '120d';

> SELECT count(*),
         bool_and(h.status = 'hydrated'),
         bool_and(h.finished_at = TIMESTAMPTZ '${episode-finished-at}'),
         bool_and(h.finished_at < TIMESTAMPTZ '${stuck-installed-at}')
  FROM mz_internal.mz_replica_hydration_history AS h
  JOIN mz_catalog.mz_cluster_replicas AS r ON r.id = h.replica_id
  WHERE r.name = 'episodes_r1';
1 true true true

> DROP CLUSTER episodes CASCADE
> SET cluster = test

# Test that incorrectly configured sinks do _not_ show as hydrated.

> CREATE TABLE schema1 (a int)
> CREATE TABLE schema2 (a text)

> CREATE SINK snk_schema1
  IN CLUSTER test
  FROM schema1
  INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-snk_schema1-${testdrive.seed}')
  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
  ENVELOPE DEBEZIUM

> SELECT s.name, h.hydrated
  FROM mz_sinks s
  JOIN mz_internal.mz_hydration_statuses h ON (h.object_id = s.id)
snk_schema1 true

> CREATE SINK snk_schema2
  IN CLUSTER test
  FROM schema2
  INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-snk_schema1-${testdrive.seed}')
  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
  ENVELOPE DEBEZIUM

# If we have a bug, the sink's hydration status might toggle between `false`
# and `true`, rather than always being `true`. Using retries might therefore
# cause this test to pass even if it shouldn't. We instead disable retries and
# manually check the hydration status a couple times.
$ set-max-tries max-tries=1

> SELECT s.name, h.hydrated
  FROM mz_sinks s
  JOIN mz_internal.mz_hydration_statuses h ON (h.object_id = s.id)
snk_schema1 true
snk_schema2 false

> SELECT s.name, h.hydrated
  FROM mz_sinks s
  JOIN mz_internal.mz_hydration_statuses h ON (h.object_id = s.id)
snk_schema1 true
snk_schema2 false

> SELECT s.name, h.hydrated
  FROM mz_sinks s
  JOIN mz_internal.mz_hydration_statuses h ON (h.object_id = s.id)
snk_schema1 true
snk_schema2 false

> SELECT s.name, h.hydrated
  FROM mz_sinks s
  JOIN mz_internal.mz_hydration_statuses h ON (h.object_id = s.id)
snk_schema1 true
snk_schema2 false

> SELECT s.name, h.hydrated
  FROM mz_sinks s
  JOIN mz_internal.mz_hydration_statuses h ON (h.object_id = s.id)
snk_schema1 true
snk_schema2 false

$ postgres-execute connection=mz_system
ALTER SYSTEM RESET log_filter;
