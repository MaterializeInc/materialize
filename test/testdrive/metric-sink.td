# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# End-to-end test for CREATE METRIC SINK: verifies that the series computed by
# a metric sink's dataflow actually reach the cluster replica's Prometheus
# registry, as observed through `mz_introspection.mz_cluster_prometheus_metrics`
# (the same registry the sink's collector registers into, scraped on
# `compute_prometheus_introspection_scrape_interval`), and that DROP METRIC
# SINK removes both the user series and the sink's companion gauges.
#
# This test does not depend on the deferred `mz_metric_sinks` catalog view; it
# reads the sink's id from the `sink` label the operator stamps on its own
# companion gauges.

# A scrape has to land between a write and the assertion that observes it, so
# the default timeout is too tight here.
$ set-sql-timeout duration=60s

# Speed up execution
$ postgres-execute connection=mz_system
ALTER SYSTEM SET compute_prometheus_introspection_scrape_interval = '1s'

# The churn cluster below takes its size from this default, so multi-size
# testdrive configs can vary it like the rest of the suite.
$ set-arg-default default-replica-size=scale=1,workers=1

# `mz_cluster_prometheus_metrics` is a per-replica log source, so every read of it
# below has to name a replica. The sink runs on each replica of its cluster and
# each replica owns its own registry, so targeting one replica is also what keeps
# the series counts below independent of how many replicas `quickstart` has. `r1`
# is the default replica name, and the multi-replica testdrive configurations keep
# a replica of that name on `quickstart`.
> SET cluster_replica = r1

> CREATE TABLE t (k text NOT NULL, val double)

> INSERT INTO t VALUES ('a', 1), ('b', 2)

> CREATE VIEW v AS
  SELECT 'mz_metric_sink_test_value'::text AS metric_name,
         'gauge'::text AS metric_type,
         map_build(LIST[ROW('k', k)])::map[text=>text] AS labels,
         val AS value,
         'a metric emitted by the metric sink e2e test'::text AS help
  FROM t

# The FROM relation must expose the canonical metric-sink columns. A relation
# missing `value` (or with a wrongly-typed column) is rejected at plan time.
> CREATE VIEW bad_missing_value AS
  SELECT 'm'::text AS metric_name,
         'gauge'::text AS metric_type,
         map_build(LIST[ROW('k', k)])::map[text=>text] AS labels,
         'help'::text AS help
  FROM t

! CREATE METRIC SINK bad IN CLUSTER quickstart FROM bad_missing_value WITH (PREFIX = 'mz_metric_sink_bad_')
contains:metric sink source must expose column "value"

> CREATE VIEW bad_wrong_type AS
  SELECT 'm'::text AS metric_name,
         'gauge'::text AS metric_type,
         map_build(LIST[ROW('k', k)])::map[text=>text] AS labels,
         val::int AS value,
         'help'::text AS help
  FROM t

! CREATE METRIC SINK bad IN CLUSTER quickstart FROM bad_wrong_type WITH (PREFIX = 'mz_metric_sink_bad_')
contains:metric sink source column "value" is not of the required type

> DROP VIEW bad_missing_value

> DROP VIEW bad_wrong_type

> CREATE METRIC SINK s IN CLUSTER quickstart FROM v WITH (PREFIX = 'mz_metric_sink_e2e_')

# One family, two series: one per distinct label set.
> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_e2e_mz_metric_sink_test_value'
2

> SELECT value = 1 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_e2e_mz_metric_sink_test_value' AND labels -> 'k' = 'a'
true

> SELECT value = 2 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_e2e_mz_metric_sink_test_value' AND labels -> 'k' = 'b'
true

> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_e2e_mz_metric_sink_test_value'
    AND metric_type = 'gauge'
    AND help = 'a metric emitted by the metric sink e2e test'
2

# Read the sink's id off the companion gauge it stamps with a `sink` label.
# The curated metric sinks (installed on every replica) stamp this gauge with
# their names too, so exclude those to isolate `s`, the only user sink here.
# `LIMIT 1` guards the single-row contract of `set-from-sql`.
#
# NOTE: `CURATED` in src/adapter/src/coord/metric_sink.rs is the source of truth
# for these names. The same exclusion list is repeated later in this file and in
# checks/all_checks/metric_sink.py, so a new curated sink means updating them all.
$ set-from-sql var=sink-id
SELECT labels -> 'sink' FROM mz_introspection.mz_cluster_prometheus_metrics
WHERE metric_name = 'mz_compute_metric_sink_frontier_ms'
  AND labels -> 'sink' NOT IN ('mz_metric_arrangement_sizes', 'mz_metric_dataflow_errors', 'mz_metric_dataflow_elapsed', 'mz_metric_worker_parks', 'mz_metric_pending_peeks')
LIMIT 1

# The companion gauges exist, are labeled with this sink's id, and read healthy
# (no errors, no skipped/conflicting/colliding series).
> SELECT value > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms' AND labels -> 'sink' = '${sink-id}'
true

# Regression test for the compute write-frontier report (`sink_write_frontier`
# in `mz_compute::sink::metric_sink`). A metric sink writes to the process-local
# registry, not to a storage collection, but it still owns a compute write
# frontier the controller must observe. Without the report, `report_frontiers`
# logs `collection without write frontier` and skips the sink, so the controller
# never sees progress and pins the since of the relation the sink reads forever.
# A metric sink is not a storage sink, so it appears in `mz_frontiers`; its write
# frontier must advance past the value captured just after creation. Absent the
# report the frontier stays frozen at its creation `as_of` and this times out.
$ set-from-sql var=wf-before
SELECT write_frontier::text FROM mz_internal.mz_frontiers WHERE object_id = '${sink-id}'

> SELECT write_frontier > ${wf-before}::mz_timestamp
  FROM mz_internal.mz_frontiers WHERE object_id = '${sink-id}'
true

> SELECT value = 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_errors' AND labels -> 'sink' = '${sink-id}'
true

> SELECT value = 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_skipped' AND labels -> 'sink' = '${sink-id}'
true

# A null `value` does not publish a zero: the `(metric_name, labels)` series
# for 'c' is absent from the registry (a gap) while its only live value is
# null, and the sink counts it in `mz_compute_metric_sink_null_values`.
> INSERT INTO t VALUES ('c', NULL)

> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_e2e_mz_metric_sink_test_value'
2

> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_e2e_mz_metric_sink_test_value' AND labels -> 'k' = 'c'
0

> SELECT value = 1 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_null_values' AND labels -> 'sink' = '${sink-id}'
true

# The gap closes once a non-null value arrives for the same series.
> UPDATE t SET val = 3 WHERE k = 'c'

> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_e2e_mz_metric_sink_test_value'
3

> SELECT value = 3 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_e2e_mz_metric_sink_test_value' AND labels -> 'k' = 'c'
true

> SELECT value = 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_null_values' AND labels -> 'sink' = '${sink-id}'
true

# The sink pins the relation it reads, so the view can only go with the sink.
! DROP VIEW v
contains:still depended upon by metric sink "s"

> DROP METRIC SINK s

# The user series and all of this sink's companion gauges are retracted from
# the registry once the next scrape observes the collector is gone.
> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_e2e_mz_metric_sink_test_value'
0

> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE labels -> 'sink' = '${sink-id}'
0

# CASCADE takes the sink down with the relation it reads.
> CREATE METRIC SINK s_cascade IN CLUSTER quickstart FROM v WITH (PREFIX = 'mz_metric_sink_e2e_')

> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_e2e_mz_metric_sink_test_value'
3

> DROP VIEW v CASCADE

> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_e2e_mz_metric_sink_test_value'
0

> DROP TABLE t

# A null or empty label *value* has no representable Prometheus label set: a null has nothing to
# encode, and an empty value reads as absent to Prometheus, which would fold `{a => ''}` into `{}`.
# The sink skips the whole row and counts it in `mz_compute_metric_sink_skipped` rather than
# publish a mislabeled series. `map_build` keeps a null value (it drops only null keys), so the two
# rows reach the sink as `{a => NULL}` and `{a => ''}`, distinct identities that are each skipped.
> CREATE TABLE lt (lv text)

> INSERT INTO lt VALUES (NULL), ('')

> CREATE VIEW lv AS
  SELECT 'skip_test'::text AS metric_name,
         'gauge'::text AS metric_type,
         map_build(LIST[ROW('a', lv)])::map[text=>text] AS labels,
         1::double AS value,
         'a metric skipped by the metric sink e2e test'::text AS help
  FROM lt

> CREATE METRIC SINK s_skip IN CLUSTER quickstart FROM lv WITH (PREFIX = 'mz_metric_sink_skip_')

# Both rows are skipped and stay distinct (a null value is not the same identity as an empty one),
# so the gauge reads 2, not 1. This retrying read also waits for the scrape to observe the sink.
# `s_skip` is the only user sink here, but the curated sinks stamp this gauge too, so exclude them.
> SELECT value FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_skipped'
    AND labels -> 'sink' NOT IN ('mz_metric_arrangement_sizes', 'mz_metric_dataflow_errors', 'mz_metric_dataflow_elapsed', 'mz_metric_worker_parks', 'mz_metric_pending_peeks')
2

# Neither row publishes a series under the sink's metric name.
> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_skip_skip_test'
0

> DROP TABLE lt CASCADE

#
# Curated metric sinks. The coordinator installs these on every replica (not via
# CREATE METRIC SINK), so with `enable_metric_sink` on they run on quickstart's r1
# from boot. Reads target r1 (cluster_replica, set at the top of the file).
#

# An index gives the sizes sink a dataflow arrangement to measure.
> CREATE TABLE arr_t (k text NOT NULL, v int)

> INSERT INTO arr_t VALUES ('a', 1), ('b', 2)

> CREATE INDEX arr_idx ON arr_t (k)

# Each size family publishes one gauge series per dataflow that exports a catalog
# object, tagged with a representative exported object's catalog id. Values churn, so
# assert shape rather than magnitude.
> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_arrangement_size_bytes'
    AND metric_type = 'gauge' AND labels -> 'id' IS NOT NULL
true

> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_arrangement_records'
    AND metric_type = 'gauge' AND labels -> 'id' IS NOT NULL
true

> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_arrangement_batches'
    AND metric_type = 'gauge' AND labels -> 'id' IS NOT NULL
true

> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_arrangement_capacity_bytes'
    AND metric_type = 'gauge' AND labels -> 'id' IS NOT NULL
true

> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_arrangement_allocations'
    AND metric_type = 'gauge' AND labels -> 'id' IS NOT NULL
true

> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_arrangement_count'
    AND metric_type = 'gauge' AND labels -> 'id' IS NOT NULL
true

# The attributable path, on the index's own catalog id rather than any `u%` label:
# an index is a dataflow export, so its arrangement bytes carry its id.
$ set-from-sql var=arr-idx-id
SELECT id FROM mz_catalog.mz_indexes WHERE name = 'arr_idx'

> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_arrangement_size_bytes'
    AND labels -> 'id' = '${arr-idx-id}'
true

# The count is of arrangements, not records: the two-row index holds at least one.
> SELECT value >= 1 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_arrangement_count'
    AND labels -> 'id' = '${arr-idx-id}'
true

# A materialized view is only an export of its dataflow: what the dataflow *builds* is a
# transient internal view, so an id read off the build list would label these bytes with a
# `t<N>` that resolves to no catalog object. The reduce gives the view an arrangement to
# measure.
> CREATE MATERIALIZED VIEW arr_mv AS SELECT k, count(*) AS n FROM arr_t GROUP BY k

$ set-from-sql var=arr-mv-id
SELECT id FROM mz_catalog.mz_materialized_views WHERE name = 'arr_mv'

> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_arrangement_size_bytes'
    AND labels -> 'id' = '${arr-mv-id}'
true

# Every series is attributable. The sink used to fold dataflows with no catalog export
# into an `unattributable` bucket, which is what put its own arrangements on its input.
> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name LIKE 'mz_metric_sink_curated_arrangement_%'
    AND labels -> 'id' NOT IN (SELECT export_id FROM mz_introspection.mz_compute_exports)
0

# No series carries a transient id. Those are re-minted on every re-render, so labelling
# them would grow the sink's series set without bound.
> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_arrangement_size_bytes'
    AND labels -> 'id' LIKE 't%'
0

# Series count equals the sink's own operator -> dataflow -> export id mapping over the
# raw heap-size log, restricted to dataflows that export a catalog object. Also confirms
# the per-worker rows collapsed.
> SELECT
    (SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
       WHERE metric_name = 'mz_metric_sink_curated_arrangement_size_bytes')
    =
    (SELECT count(DISTINCT ex.export_id)
       FROM mz_introspection.mz_arrangement_heap_size_raw r
       JOIN mz_introspection.mz_dataflow_operator_dataflows dod ON r.operator_id = dod.id
       JOIN (SELECT dataflow_id, min(export_id) AS export_id
               FROM mz_introspection.mz_compute_exports
               WHERE export_id NOT LIKE 't%' AND export_id NOT LIKE 'si%' GROUP BY dataflow_id) ex
         ON ex.dataflow_id = dod.dataflow_id)
true

# Both curated sinks report healthy companion gauges: frontier advancing, no errors.
> SELECT value > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms'
    AND labels -> 'sink' = 'mz_metric_arrangement_sizes'
true

> SELECT value > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms'
    AND labels -> 'sink' = 'mz_metric_dataflow_errors'
true

> SELECT value = 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_errors'
    AND labels -> 'sink' = 'mz_metric_arrangement_sizes'
true

> SELECT value = 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_errors'
    AND labels -> 'sink' = 'mz_metric_dataflow_errors'
true

> SELECT value > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms'
    AND labels -> 'sink' = 'mz_metric_dataflow_elapsed'
true

> SELECT value = 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_errors'
    AND labels -> 'sink' = 'mz_metric_dataflow_elapsed'
true

# The elapsed sink publishes a counter per dataflow that exports a catalog object, and the
# index's dataflow has run by now.
> SELECT value > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_dataflow_elapsed_seconds_total'
    AND metric_type = 'counter' AND labels -> 'id' = '${arr-idx-id}'
true

> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_dataflow_elapsed_seconds_total'
    AND labels -> 'id' LIKE 't%'
0

> SELECT value > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms'
    AND labels -> 'sink' = 'mz_metric_worker_parks'
true

> SELECT value = 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_errors'
    AND labels -> 'sink' = 'mz_metric_worker_parks'
true

# One unlabeled counter for the whole replica. Idle workers park, so it has grown by now.
> SELECT value > 0, map_length(labels) = 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_park_duration_seconds_total'
    AND metric_type = 'counter'
true true

> SELECT value > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms'
    AND labels -> 'sink' = 'mz_metric_pending_peeks'
true

> SELECT value = 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_errors'
    AND labels -> 'sink' = 'mz_metric_pending_peeks'
true

# One unlabeled gauge for the whole replica, present even with no peek in flight.
> SELECT value >= 0, map_length(labels) = 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_pending_peeks'
    AND metric_type = 'gauge'
true true

# The errors sink's HAVING drops zero-error exports, so a healthy cluster
# publishes no error series.
> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_dataflow_error_count'
0

# A divide-by-zero materialized view errors in its dataflow, so the raw error
# log gains a row and the errors sink publishes a series for it.
> CREATE TABLE err_t (x int)

> INSERT INTO err_t VALUES (0)

> CREATE MATERIALIZED VIEW err_mv IN CLUSTER quickstart AS SELECT 1 / x AS v FROM err_t

> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_dataflow_error_count'
    AND metric_type = 'gauge' AND labels -> 'id' IS NOT NULL
true

# Once the erroring dataflow is gone the error series is retracted.
> DROP MATERIALIZED VIEW err_mv

> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_dataflow_error_count'
0

> DROP MATERIALIZED VIEW arr_mv

> DROP INDEX arr_idx

> DROP TABLE arr_t

> DROP TABLE err_t

#
# `INTROSPECTION DEBUGGING` registers the loggers before the logging dataflow is built, so
# that dataflow's own operators get log rows, where a default replica's have none. Its
# exports are introspection source indexes (`si<N>`), which are not transient, so only the
# sink's `si%` filter keeps their arrangements out of the feedback loop.
#
> CREATE CLUSTER dbg_c (SIZE '${arg.default-replica-size}', INTROSPECTION DEBUGGING = true)

> SET cluster = dbg_c

> CREATE TABLE dbg_t (x int)

> INSERT INTO dbg_t VALUES (0), (1), (2)

> CREATE INDEX dbg_ix IN CLUSTER dbg_c ON dbg_t (x)

# Proves the sinks publish here at all, so the zero below is the filter and not silence.
> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_arrangement_size_bytes'
true

> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_dataflow_elapsed_seconds_total'
true

# Both dataflows the sink must not measure are visible on this replica. The logging one is
# visible only because debugging is on, so this also proves the option took effect, and a
# rename of either turns the next assertion red instead of silently vacuous.
> SELECT
    (SELECT count(*) FROM mz_introspection.mz_dataflows
       WHERE name = 'Dataflow: logging') > 0
    AND
    (SELECT count(*) FROM mz_introspection.mz_dataflows
       WHERE name LIKE 'Dataflow: metric-sink-%') > 0
true

# Neither contributes a series. Keyed on the dataflow name, not on the `t%`/`si%` prefixes
# the sink filters on, so a filter that stops covering one of them fails here rather than
# passing a check written from the same rule.
> SELECT count(*)
  FROM mz_introspection.mz_cluster_prometheus_metrics m
  JOIN mz_introspection.mz_compute_exports e ON e.export_id = m.labels -> 'id'
  JOIN mz_introspection.mz_dataflows d ON d.id = e.dataflow_id
  WHERE (m.metric_name LIKE 'mz_metric_sink_curated_arrangement_%'
         OR m.metric_name = 'mz_metric_sink_curated_dataflow_elapsed_seconds_total')
    AND (d.name = 'Dataflow: logging' OR d.name LIKE 'Dataflow: metric-sink-%')
0

> RESET cluster

> DROP CLUSTER dbg_c CASCADE

> DROP TABLE dbg_t CASCADE

# Replica churn drives the coordinator's curated metric-sink install and
# teardown (`install_metric_sinks` / `drop_metric_sinks`): the curated sinks
# install on churn_c's added replica and are torn down when it is dropped. The
# curated series themselves are asserted on quickstart above; here the focus is
# that a user sink added and removed under replica churn keeps publishing on the
# replica that remains, while the curated install/teardown runs on each change.
#
# On its own cluster, so the churn does not disturb the replica serving the rest
# of this file. `quickstart` is a managed cluster anyway, which rejects
# `CREATE CLUSTER REPLICA`, so replication factor is the way to add and remove a
# replica.
> CREATE CLUSTER churn_c (SIZE '${arg.default-replica-size}')

> CREATE TABLE churn_t (k text NOT NULL, val double)

> INSERT INTO churn_t VALUES ('a', 1)

> CREATE VIEW churn_v AS
  SELECT 'value'::text AS metric_name,
         'gauge'::text AS metric_type,
         map_build(LIST[ROW('k', k)])::map[text=>text] AS labels,
         val AS value,
         'a metric emitted across replica churn'::text AS help
  FROM churn_t

> CREATE METRIC SINK s_churn IN CLUSTER churn_c FROM churn_v WITH (PREFIX = 'mz_metric_sink_churn_')

# Read `churn_c`'s registry, not `quickstart`'s: the relation is per-replica
# introspection, served by the session's active cluster.
> SET cluster = churn_c

> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_churn_value'
1

> ALTER CLUSTER churn_c SET (REPLICATION FACTOR 2)

# `cluster_replica = r1` (set at the top of the file) targets churn_c's r1 for
# every read here, so the churn is observable rather than hidden behind
# `UntargetedLogRead`: r1 survives both factor changes, and adding a second replica
# leaves its own registry, and the sink on it, untouched.
> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_churn_value'
1

> ALTER CLUSTER churn_c SET (REPLICATION FACTOR 1)

# And after the second replica is torn down, r1 is still publishing.
> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_churn_value'
1

> RESET cluster

> DROP CLUSTER churn_c CASCADE

> DROP TABLE churn_t CASCADE

#
# Curated sinks across a multi-cluster, multi-replica topology. The coordinator
# installs the curated set on every replica of every cluster, so a regression that
# skipped a replica, or only worked on quickstart, leaves one of the four replicas
# below with no curated series. Each read targets one replica by name, so a missing
# install shows as a mismatch rather than being masked by another replica's series.
#
> CREATE CLUSTER ma_c (SIZE '${arg.default-replica-size}', REPLICATION FACTOR 2)

> CREATE CLUSTER mb_c (SIZE '${arg.default-replica-size}', REPLICATION FACTOR 2)

> CREATE TABLE mrep_t (x int)

> INSERT INTO mrep_t VALUES (0), (1), (2)

# An arrangement (index) and an erroring dataflow (divide by zero) on each cluster.
> CREATE INDEX mrep_ix_a IN CLUSTER ma_c ON mrep_t (x)

> CREATE MATERIALIZED VIEW mrep_mv_a IN CLUSTER ma_c AS SELECT 1 / x AS v FROM mrep_t

> CREATE INDEX mrep_ix_b IN CLUSTER mb_c ON mrep_t (x)

> CREATE MATERIALIZED VIEW mrep_mv_b IN CLUSTER mb_c AS SELECT 1 / x AS v FROM mrep_t

# Every replica of both clusters publishes the size family, the error family (the
# erroring MV), and both curated sinks' health frontier gauges.
> SET cluster = ma_c

> SET cluster_replica = r1

> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_arrangement_size_bytes' AND labels -> 'id' IS NOT NULL
true

> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_dataflow_error_count' AND labels -> 'id' IS NOT NULL
true

> SELECT value > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms' AND labels -> 'sink' = 'mz_metric_arrangement_sizes'
true

> SELECT value > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms' AND labels -> 'sink' = 'mz_metric_dataflow_errors'
true

# One series per dataflow, not per worker: holds for any worker count, and under
# a multi-worker config it is the assertion that the per-worker raw log collapsed.
> SELECT
    (SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
       WHERE metric_name = 'mz_metric_sink_curated_arrangement_size_bytes')
    =
    (SELECT count(DISTINCT ex.export_id)
       FROM mz_introspection.mz_arrangement_heap_size_raw r
       JOIN mz_introspection.mz_dataflow_operator_dataflows dod ON r.operator_id = dod.id
       JOIN (SELECT dataflow_id, min(export_id) AS export_id
               FROM mz_introspection.mz_compute_exports
               WHERE export_id NOT LIKE 't%' AND export_id NOT LIKE 'si%' GROUP BY dataflow_id) ex
         ON ex.dataflow_id = dod.dataflow_id)
true

> SET cluster_replica = r2

> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_arrangement_size_bytes' AND labels -> 'id' IS NOT NULL
true

> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_dataflow_error_count' AND labels -> 'id' IS NOT NULL
true

> SELECT value > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms' AND labels -> 'sink' = 'mz_metric_arrangement_sizes'
true

> SELECT value > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms' AND labels -> 'sink' = 'mz_metric_dataflow_errors'
true

> SET cluster = mb_c

> SET cluster_replica = r1

> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_arrangement_size_bytes' AND labels -> 'id' IS NOT NULL
true

> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_dataflow_error_count' AND labels -> 'id' IS NOT NULL
true

> SELECT value > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms' AND labels -> 'sink' = 'mz_metric_arrangement_sizes'
true

> SELECT value > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms' AND labels -> 'sink' = 'mz_metric_dataflow_errors'
true

> SET cluster_replica = r2

> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_arrangement_size_bytes' AND labels -> 'id' IS NOT NULL
true

> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_dataflow_error_count' AND labels -> 'id' IS NOT NULL
true

> SELECT value > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms' AND labels -> 'sink' = 'mz_metric_arrangement_sizes'
true

> SELECT value > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms' AND labels -> 'sink' = 'mz_metric_dataflow_errors'
true

> RESET cluster_replica

> RESET cluster

> DROP CLUSTER ma_c CASCADE

> DROP CLUSTER mb_c CASCADE

> DROP TABLE mrep_t CASCADE

#
# Per-metric denylist (`disabled_metric_sinks`): denying a name tears the running sink down and
# keeps it from installing, where `enable_metric_sink` only ever gated future installs.
#
# The health gauges are the presence signal, since each carries a `sink` label naming the curated
# definition and leaves the registry with that sink's dataflow, whether or not the definition has
# rows of its own to publish.
#

> SET cluster = quickstart

> SET cluster_replica = r1

# An arrangement, so the teardown below is observable on the size family and not only the gauges.
# It needs a row: an arrangement without updates holds no batch and so reports no size.
> CREATE TABLE deny_t (x int)

> CREATE INDEX deny_ix ON deny_t (x)

> INSERT INTO deny_t VALUES (1)

> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms'
    AND labels -> 'sink' IN ('mz_metric_arrangement_sizes', 'mz_metric_dataflow_errors')
2

> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_arrangement_size_bytes'
true

$ postgres-execute connection=mz_system
ALTER SYSTEM SET disabled_metric_sinks = 'mz_metric_arrangement_sizes'

# Torn down on the replica it was already running on, families and gauges alike.
> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE labels -> 'sink' = 'mz_metric_arrangement_sizes'
0

> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_arrangement_size_bytes'
0

# The definition that was not denied keeps running.
> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms'
    AND labels -> 'sink' = 'mz_metric_dataflow_errors'
1

# A replica created while the name is denied never installs it. The undenied sink's gauge is what
# keeps the zero below meaningful: it proves the curated install ran on this replica at all.
> CREATE CLUSTER deny_c (SIZE '${arg.default-replica-size}')

> SET cluster = deny_c

> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms'
    AND labels -> 'sink' = 'mz_metric_dataflow_errors'
1

> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE labels -> 'sink' = 'mz_metric_arrangement_sizes'
0

$ postgres-execute connection=mz_system
ALTER SYSTEM RESET disabled_metric_sinks

# Clearing it installs the sink on both replicas already running: the torn-down one and the one
# denied at creation.
> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms'
    AND labels -> 'sink' = 'mz_metric_arrangement_sizes'
1

> SET cluster = quickstart

> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms'
    AND labels -> 'sink' = 'mz_metric_arrangement_sizes'
1

> SELECT count(*) > 0 FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_metric_sink_curated_arrangement_size_bytes'
true

# A name matching no definition is tolerated: the SET succeeds and nothing is torn down.
$ postgres-execute connection=mz_system
ALTER SYSTEM SET disabled_metric_sinks = 'mz_metric_no_such_sink'

> SELECT count(*) FROM mz_introspection.mz_cluster_prometheus_metrics
  WHERE metric_name = 'mz_compute_metric_sink_frontier_ms'
    AND labels -> 'sink' IN ('mz_metric_arrangement_sizes', 'mz_metric_dataflow_errors')
2

$ postgres-execute connection=mz_system
ALTER SYSTEM RESET disabled_metric_sinks

> RESET cluster_replica

> RESET cluster

> DROP CLUSTER deny_c CASCADE

> DROP TABLE deny_t CASCADE
