# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Test the contents of `mz_wallclock_lag_history`.
#
# These tests rely on testdrive's retry feature, as `mz_wallclock_lag_history`
# is only refreshed periodically, so data is likely not immediately available.

$ set-sql-timeout duration=120s

$ postgres-execute connection=mz_system
ALTER SYSTEM SET wallclock_lag_recording_interval = '1s'
ALTER SYSTEM SET wallclock_lag_histogram_enabled = true
ALTER SYSTEM SET wallclock_lag_histogram_flush_interval = '1s'
ALTER SYSTEM SET wallclock_lag_histogram_minute_retention_interval = '24h'
ALTER SYSTEM SET wallclock_global_lag_histogram_retention_interval = '30d'
ALTER SYSTEM SET wallclock_lag_histogram_late_acceptance_interval = '10min'
ALTER SYSTEM SET wallclock_lag_histogram_subdivisions = 16
ALTER SYSTEM SET wallclock_lag_histogram_max_ms = 600000

# The public schema exposes explicit millisecond bounds, not second buckets.

> SELECT c.position, c.name
  FROM mz_catalog.mz_columns c
  JOIN mz_catalog.mz_objects o ON o.id = c.id
  JOIN mz_catalog.mz_schemas s ON s.id = o.schema_id
  WHERE s.name = 'mz_internal' AND o.name = 'mz_wallclock_global_lag_histogram'
  ORDER BY c.position
1 period_start
2 period_end
3 object_id
4 lower_bound_ms
5 upper_bound_ms
6 labels
7 count

> CREATE CLUSTER storage SIZE 'scale=1,workers=1'
> CREATE CLUSTER compute SIZE 'scale=1,workers=1', REPLICATION FACTOR 2

# Set up a bunch of frontiered objects and test that their wallclock lags get
# reported and are reasonably small.

> CREATE SOURCE src IN CLUSTER storage FROM LOAD GENERATOR counter (UP TO 100)
> CREATE TABLE src_tbl FROM SOURCE src;

> CREATE TABLE tbl (a int)

> CREATE VIEW src_plus_tbl AS SELECT counter + a AS a FROM src_tbl, tbl
> CREATE INDEX idx IN CLUSTER compute ON src_plus_tbl (a)
> CREATE MATERIALIZED VIEW mv IN CLUSTER compute AS SELECT * FROM src_plus_tbl

> CREATE MATERIALIZED VIEW mv_const IN CLUSTER compute AS SELECT 1
> CREATE DEFAULT INDEX idx_const IN CLUSTER compute ON mv_const

> CREATE CONNECTION kafka_conn
  TO KAFKA (BROKER '${testdrive.kafka-addr}', SECURITY PROTOCOL PLAINTEXT)
> CREATE CONNECTION csr_conn
  TO CONFLUENT SCHEMA REGISTRY (URL '${testdrive.schema-registry-url}')
> CREATE SINK snk
  IN CLUSTER storage
  FROM mv
  INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-sink1-${testdrive.seed}')
  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
  ENVELOPE DEBEZIUM

> SELECT DISTINCT ON(o.name, r.name)
    o.name, r.name, l.lag >= '0s', l.lag < '20s'
  FROM mz_internal.mz_wallclock_lag_history l
  JOIN mz_objects o ON o.id = l.object_id
  LEFT JOIN mz_cluster_replicas r ON r.id = l.replica_id
  WHERE l.object_id LIKE 'u%'
  ORDER BY o.name, r.name, l.occurred_at DESC
idx          r1     true  true
idx          r2     true  true
idx_const    r1     true  true
idx_const    r2     true  true
mv           r1     true  true
mv           r2     true  true
mv           <null> true  true
mv_const     r1     true  true
mv_const     r2     true  true
mv_const     <null> true  true
snk          <null> true  true
src          <null> true  true
src_tbl      <null> true  true
tbl          <null> true  true

> SELECT DISTINCT ON(o.name)
    o.name, l.lag >= '0s', l.lag < '20s'
  FROM mz_internal.mz_wallclock_global_lag_history l
  JOIN mz_objects o ON o.id = l.object_id
  WHERE l.object_id LIKE 'u%'
  ORDER BY o.name, l.occurred_at DESC
idx          true  true
idx_const    true  true
mv           true  true
mv_const     true  true
snk          true  true
src          true  true
src_tbl      true  true
tbl          true  true

> SELECT DISTINCT ON(o.name)
    o.name, l.lag >= '0s', l.lag < '20s'
  FROM mz_internal.mz_wallclock_global_lag_recent_history l
  JOIN mz_objects o ON o.id = l.object_id
  WHERE l.object_id LIKE 'u%'
  ORDER BY o.name, l.occurred_at DESC
idx          true  true
idx_const    true  true
mv           true  true
mv_const     true  true
snk          true  true
src          true  true
src_tbl      true  true
tbl          true  true

> SELECT o.name, l.lag >= '0s', l.lag < '20s'
  FROM mz_internal.mz_wallclock_global_lag l
  JOIN mz_objects o ON o.id = l.object_id
  WHERE l.object_id LIKE 'u%'
idx          true  true
idx_const    true  true
mv           true  true
mv_const     true  true
snk          true  true
src          true  true
src_tbl      true  true
tbl          true  true

> SELECT DISTINCT o.name, l.count > 0, l.labels
  FROM mz_internal.mz_wallclock_global_lag_histogram l
  JOIN mz_objects o ON o.id = l.object_id
  WHERE l.object_id LIKE 'u%' AND l.upper_bound_ms <= 10000
idx          true  {}
idx_const    true  {}
mv           true  {}
mv_const     true  {}
snk          true  {}
src          true  {}
src_tbl      true  {}
tbl          true  {}

# Test that history lag values are rounded to seconds.

> SELECT DISTINCT ON(o.name, r.name)
    o.name, r.name, l.lag = date_trunc('second', l.lag)
  FROM mz_internal.mz_wallclock_lag_history l
  JOIN mz_objects o ON o.id = l.object_id
  LEFT JOIN mz_cluster_replicas r ON r.id = l.replica_id
  WHERE l.object_id LIKE 'u%'
  ORDER BY o.name, r.name, l.occurred_at DESC
idx          r1     true
idx          r2     true
idx_const    r1     true
idx_const    r2     true
mv           r1     true
mv           r2     true
mv           <null> true
mv_const     r1     true
mv_const     r2     true
mv_const     <null> true
snk          <null> true
src          <null> true
src_tbl      <null> true
tbl          <null> true

# Test annotation of histogram measurements with labels.

$ postgres-execute connection=mz_system
ALTER CLUSTER compute SET (WORKLOAD CLASS 'compute')
ALTER CLUSTER storage SET (WORKLOAD CLASS 'storage')

> SELECT DISTINCT o.name, l.count > 0, l.labels
  FROM mz_internal.mz_wallclock_global_lag_histogram l
  JOIN mz_objects o ON o.id = l.object_id
  WHERE l.object_id LIKE 'u%' AND l.upper_bound_ms <= 10000
idx          true  "{}"
idx          true  "{\"workload_class\":\"compute\"}"
idx_const    true  "{}"
idx_const    true  "{\"workload_class\":\"compute\"}"
mv           true  "{}"
mv           true  "{\"workload_class\":\"compute\"}"
mv_const     true  "{}"
mv_const     true  "{\"workload_class\":\"compute\"}"
snk          true  "{}"
snk          true  "{\"workload_class\":\"storage\"}"
src          true  "{}"
src          true  "{\"workload_class\":\"storage\"}"
src_tbl      true  "{}"
src_tbl      true  "{\"workload_class\":\"storage\"}"
tbl          true  "{}"

# Both resolutions must be emitted for the same object without configuration changes.

> SELECT DISTINCT
    o.name,
    l.period_end - l.period_start,
    date_trunc(CASE WHEN l.period_end - l.period_start = INTERVAL '1 minute'
                    THEN 'minute' ELSE 'day' END, l.period_start) = l.period_start,
    date_trunc(CASE WHEN l.period_end - l.period_start = INTERVAL '1 minute'
                    THEN 'minute' ELSE 'day' END, l.period_end) = l.period_end
  FROM mz_internal.mz_wallclock_global_lag_histogram l
  JOIN mz_objects o ON o.id = l.object_id
  WHERE o.name IN ('idx', 'mv', 'tbl')
idx 00:01:00 true true
idx 24:00:00 true true
mv 00:01:00 true true
mv 24:00:00 true true
tbl 00:01:00 true true
tbl 24:00:00 true true

# Compare both resolutions in one snapshot, including all workload labels and
# collectors. These objects were created within the minute retention window.

> SELECT o.name,
    sum(l.count) FILTER (WHERE l.period_end - l.period_start = INTERVAL '1 minute')
      = sum(l.count) FILTER (WHERE l.period_end - l.period_start = INTERVAL '24 hours')
  FROM mz_internal.mz_wallclock_global_lag_histogram l
  JOIN mz_objects o ON o.id = l.object_id
  WHERE o.name IN ('idx', 'mv', 'tbl')
  GROUP BY o.name
idx true
mv true
tbl true

> SELECT bool_and(count > 0),
    bool_and(lower_bound_ms IS NOT NULL OR upper_bound_ms IS NULL),
    bool_and(upper_bound_ms IS NULL OR lower_bound_ms < upper_bound_ms),
    bool_and(NOT (lower_bound_ms < 5000 AND upper_bound_ms > 5000))
  FROM mz_internal.mz_wallclock_global_lag_histogram
true true true true

# Workload-label changes must not multiply sampled seconds.

> SELECT bool_and(samples <= 60)
  FROM (
    SELECT object_id, period_start, sum(count) AS samples
    FROM mz_internal.mz_wallclock_global_lag_histogram
    WHERE period_end - period_start = INTERVAL '1 minute'
    GROUP BY object_id, period_start
  )
true

# Boundary contract: 4999ms passes, 5000ms fails. Overflow and unreadable
# observations remain in the denominator.

> WITH samples(lower_bound_ms, upper_bound_ms, count) AS (
    VALUES (4999::uint8, 5000::uint8, 999::bigint),
           (5000::uint8, 5120::uint8, 1::bigint),
           (600000::uint8, NULL::uint8, 1::bigint),
           (NULL::uint8, NULL::uint8, 1::bigint)
  )
  SELECT sum(count) FILTER (WHERE upper_bound_ms <= 5000),
         sum(count),
         sum(count) FILTER (WHERE upper_bound_ms <= 5000) >= 0.999 * sum(count)
  FROM samples
999 1002 false

# Overlapping schemas require separate CDFs for lower and upper quantile
# bounds. The unreadable sample contributes to the rank but has no finite bound.

> WITH samples(lower_bound_ms, upper_bound_ms, count) AS (
    VALUES (0::uint8, 100::uint8, 1997::bigint),
           (50::uint8, 60::uint8, 1::bigint),
           (70::uint8, 80::uint8, 1::bigint),
           (NULL::uint8, NULL::uint8, 1::bigint)
  ), totals AS (
    SELECT ceil(0.999 * sum(count)) AS rank FROM samples
  ), lower_cdf AS (
    SELECT lower_bound_ms, sum(sum(count)) OVER (ORDER BY lower_bound_ms) AS cumulative
    FROM samples WHERE lower_bound_ms IS NOT NULL GROUP BY lower_bound_ms
  ), upper_cdf AS (
    SELECT upper_bound_ms, sum(sum(count)) OVER (ORDER BY upper_bound_ms) AS cumulative
    FROM samples WHERE upper_bound_ms IS NOT NULL GROUP BY upper_bound_ms
  )
  SELECT (SELECT min(lower_bound_ms) FROM lower_cdf, totals WHERE cumulative >= rank),
         (SELECT min(upper_bound_ms) FROM upper_cdf, totals WHERE cumulative >= rank)
50 100

# Test that lags of unreadable collections are NULL.

> DROP CLUSTER storage CASCADE
> DROP CLUSTER compute CASCADE
> CREATE CLUSTER storage SIZE 'scale=1,workers=1', REPLICATION FACTOR 0
> CREATE CLUSTER compute SIZE 'scale=1,workers=1'

> CREATE SOURCE src IN CLUSTER storage FROM LOAD GENERATOR counter (UP TO 100)
> CREATE TABLE src_tbl FROM SOURCE src;
> CREATE INDEX idx IN CLUSTER compute ON src_tbl (counter)
> CREATE MATERIALIZED VIEW mv IN CLUSTER compute AS SELECT * FROM src_tbl
> CREATE SINK snk
  IN CLUSTER storage
  FROM mv
  INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-sink1-${testdrive.seed}')
  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
  ENVELOPE DEBEZIUM

> SELECT DISTINCT o.name, r.name, l.lag
  FROM mz_internal.mz_wallclock_lag_history l
  JOIN mz_objects o ON o.id = l.object_id
  LEFT JOIN mz_cluster_replicas r ON r.id = l.replica_id
  WHERE l.object_id LIKE 'u%' AND o.cluster_id IS NOT NULL
idx           r1      <null>
mv            r1      <null>
mv            <null>  <null>
snk           <null>  <null>
src           <null>  <null>

> SELECT DISTINCT o.name, l.lower_bound_ms, l.upper_bound_ms
  FROM mz_internal.mz_wallclock_global_lag_histogram l
  JOIN mz_objects o ON o.id = l.object_id
  WHERE l.object_id LIKE 'u%' AND o.cluster_id IS NOT NULL
idx     <null> <null>
mv      <null> <null>
snk     <null> <null>
src     <null> <null>

> DROP CLUSTER storage CASCADE
> DROP CLUSTER compute CASCADE
