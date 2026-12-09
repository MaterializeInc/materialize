# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Test the contents of `mz_internal.mz_freshness_histogram`.
#
# Samples are committed periodically, so these tests rely on testdrive's
# retries.

$ set-sql-timeout duration=120s

$ postgres-execute connection=mz_system
ALTER SYSTEM SET freshness_histogram_flush_interval = '1s'

> CREATE CLUSTER fh_storage SIZE 'scale=1,workers=1'
> CREATE CLUSTER fh_compute SIZE 'scale=1,workers=1', REPLICATION FACTOR 2

> CREATE SOURCE fh_src IN CLUSTER fh_storage FROM LOAD GENERATOR counter (UP TO 100)
> CREATE TABLE fh_src_tbl FROM SOURCE fh_src;
> CREATE TABLE fh_tbl (a int)
> CREATE INDEX fh_idx IN CLUSTER fh_compute ON fh_tbl (a)
> CREATE MATERIALIZED VIEW fh_mv IN CLUSTER fh_compute AS SELECT * FROM fh_tbl

# Every object is sampled at both resolutions, into UTC-aligned periods.

> SELECT DISTINCT
    o.name,
    h.period,
    h.period_start + h.period = h.period_end,
    date_trunc(CASE h.period WHEN INTERVAL '1 minute' THEN 'minute' ELSE 'hour' END,
               h.period_start) = h.period_start
  FROM mz_internal.mz_freshness_histogram h
  JOIN mz_objects o ON o.id = h.object_id
  WHERE o.name LIKE 'fh\_%'
fh_idx      00:01:00  true  true
fh_idx      01:00:00  true  true
fh_mv       00:01:00  true  true
fh_mv       01:00:00  true  true
fh_src      00:01:00  true  true
fh_src      01:00:00  true  true
fh_src_tbl  00:01:00  true  true
fh_src_tbl  01:00:00  true  true
fh_tbl      00:01:00  true  true
fh_tbl      01:00:00  true  true

# Both resolutions count the same samples. Nothing here is old enough to
# expire, and a query reads both at one timestamp.

> SELECT o.name,
    sum(h.count) FILTER (WHERE h.period = INTERVAL '1 minute')
      = sum(h.count) FILTER (WHERE h.period = INTERVAL '1 hour')
  FROM mz_internal.mz_freshness_histogram h
  JOIN mz_objects o ON o.id = h.object_id
  WHERE o.name LIKE 'fh\_%'
  GROUP BY o.name
fh_idx      true
fh_mv       true
fh_src      true
fh_src_tbl  true
fh_tbl      true

# An object is sampled at most once per second, also when two replicas report
# its frontiers.

> SELECT bool_and(samples <= 60)
  FROM (
    SELECT object_id, period_start, sum(count) AS samples
    FROM mz_internal.mz_freshness_histogram
    WHERE period = INTERVAL '1 minute'
    GROUP BY object_id, period_start
  )
true

# From 10ms on, a bucket is at most an eighth as wide as its lower bound. From
# 1s on, its bounds are multiples of 125ms and of its width.

> SELECT
    coalesce(bool_and(upper_bound_ms = 10) FILTER (WHERE lower_bound_ms = 0), true),
    bool_and((upper_bound_ms - lower_bound_ms) * 8 <= lower_bound_ms)
      FILTER (WHERE lower_bound_ms > 0),
    coalesce(
      bool_and(
        lower_bound_ms % 125 = 0
        AND lower_bound_ms % (upper_bound_ms - lower_bound_ms) = 0
      ) FILTER (WHERE lower_bound_ms >= 1000),
      true),
    bool_and(lower_bound_ms < upper_bound_ms)
  FROM mz_internal.mz_freshness_histogram
  WHERE lower_bound_ms IS NOT NULL
true true true true

# The fraction of samples below a threshold is a filter on the upper bound.

> SELECT o.name, sum(h.count) FILTER (WHERE h.upper_bound_ms <= 20000) > 0
  FROM mz_internal.mz_freshness_histogram h
  JOIN mz_objects o ON o.id = h.object_id
  WHERE o.name LIKE 'fh\_%' AND h.period = INTERVAL '1 hour'
  GROUP BY o.name
fh_idx      true
fh_mv       true
fh_src      true
fh_src_tbl  true
fh_tbl      true

# Samples carry the workload class of the object's cluster.

$ postgres-execute connection=mz_system
ALTER CLUSTER fh_compute SET (WORKLOAD CLASS 'serving')

> SELECT DISTINCT o.name, h.labels
  FROM mz_internal.mz_freshness_histogram h
  JOIN mz_objects o ON o.id = h.object_id
  WHERE o.name IN ('fh_idx', 'fh_tbl')
fh_idx  "{}"
fh_idx  "{\"workload_class\":\"serving\"}"
fh_tbl  "{}"

# Samples of unreadable objects have no bounds.

> CREATE CLUSTER fh_empty SIZE 'scale=1,workers=1', REPLICATION FACTOR 0
> CREATE MATERIALIZED VIEW fh_unreadable IN CLUSTER fh_empty AS SELECT * FROM fh_tbl

> SELECT DISTINCT o.name, h.lower_bound_ms, h.upper_bound_ms
  FROM mz_internal.mz_freshness_histogram h
  JOIN mz_objects o ON o.id = h.object_id
  WHERE o.name = 'fh_unreadable'
fh_unreadable  <null>  <null>

# The writer's control rows do not show up in the view.

> SELECT count(*) > 0 FROM mz_internal.mz_freshness_histogram_raw
  WHERE kind NOT IN ('minute', 'day')
true

> SELECT count(*) FROM mz_internal.mz_freshness_histogram WHERE object_id = ''
0

> DROP CLUSTER fh_storage CASCADE
> DROP CLUSTER fh_compute CASCADE
> DROP CLUSTER fh_empty CASCADE

$ postgres-execute connection=mz_system
ALTER SYSTEM RESET freshness_histogram_flush_interval
