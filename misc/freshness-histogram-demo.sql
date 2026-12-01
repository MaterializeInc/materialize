-- Copyright Materialize, Inc. and contributors. All rights reserved.
--
-- Use of this software is governed by the Business Source License
-- included in the LICENSE file at the root of this repository.
--
-- As of the Change Date specified in that file, in accordance with
-- the Business Source License, use of this software will be governed
-- by the Apache License, Version 2.0.

-- Run against an existing object's history:
-- psql "$MZ_URL" -v object_id=u123 -v resolution=minute -f misc/freshness-histogram-demo.sql
-- Use resolution=day for the last 30 complete UTC days. This is a rolling
-- 30-day window, not the previous calendar month, which can exceed retention.
-- Minute mode covers the last hour including the partial current minute.
-- Collection is sampled once per object per second, not per input record.
-- Missing samples are not successes. Coverage must be assessed separately.
-- Millisecond bucket bounds are not exact millisecond measurements.
-- Undefined observations count as +infinity for quantiles and fail the SLO.
-- NULL quantile bounds mean no finite bound (or no observations).
-- Closed periods can still receive late samples within the acceptance window.
\set ON_ERROR_STOP on
\set QUIET on
\pset pager off
\pset null 'unknown'
\if :{?object_id}
\else
  \echo 'Pass -v object_id=<catalog object id>'
  \quit 1
\endif
\if :{?resolution}
\else
  \set resolution minute
\endif
SET timezone = 'UTC';
SELECT :'resolution' IN ('minute', 'day') AS valid_resolution \gset
\if :valid_resolution
\else
  \echo 'resolution must be minute or day'
  \quit 1
\endif
-- Timestamp subtraction produces a time-only interval, not a calendar-day interval.
SELECT CASE WHEN :'resolution' = 'day' THEN INTERVAL '24 hours'
            ELSE INTERVAL '1 minute' END AS period_width,
       CASE WHEN :'resolution' = 'day' THEN date_trunc('day', now()) - INTERVAL '30 days'
            ELSE date_trunc('minute', now()) - INTERVAL '59 minutes' END AS window_start,
       CASE WHEN :'resolution' = 'day' THEN date_trunc('day', now())
            ELSE date_trunc('minute', now()) + INTERVAL '1 minute' END AS window_end
\gset

\echo 'Does at least 99.9% of recorded freshness fall strictly below 5 seconds?'
\echo 'One sample per object-second, not minute maxima. Missing samples are not successes.'
\pset expanded on
-- The 5000ms boundary makes this fraction exact for recorded samples, even
-- across bucket schema changes. Never combine minute and daily counts.
WITH samples AS (
    SELECT *
    FROM mz_internal.mz_wallclock_global_lag_histogram
    WHERE object_id = :'object_id'
      AND period_end - period_start = :'period_width'::interval
      AND period_start >= :'window_start'::timestamptz
      AND period_end <= :'window_end'::timestamptz
), totals AS (
    SELECT sum(count) AS n,
           coalesce(sum(count) FILTER (WHERE upper_bound_ms <= 5000), 0) AS good,
           coalesce(sum(count) FILTER (WHERE lower_bound_ms IS NULL), 0) AS unreadable,
           min(period_start) AS first_observed_period,
           max(period_end) AS last_observed_period_end,
           count(DISTINCT period_start) AS observed_periods
    FROM samples
), lower_cdf AS (
    SELECT lower_bound_ms,
           sum(sum(count)) OVER (ORDER BY lower_bound_ms) AS cumulative
    FROM samples
    WHERE lower_bound_ms IS NOT NULL
    GROUP BY lower_bound_ms
), upper_cdf AS (
    SELECT upper_bound_ms,
           sum(sum(count)) OVER (ORDER BY upper_bound_ms) AS cumulative
    FROM samples
    WHERE upper_bound_ms IS NOT NULL
    GROUP BY upper_bound_ms
)
-- Separate bound CDFs remain conservative when explicit bound pairs overlap
-- after configuration changes. Sorting pairs by upper bound and attaching
-- that pair's lower bound would not give a valid lower quantile bound.
SELECT :'object_id' AS object_id, :'resolution' AS resolution,
       :'window_start'::timestamptz AS requested_start,
       :'window_end'::timestamptz AS requested_end,
       first_observed_period, last_observed_period_end, observed_periods,
       n AS recorded_samples, unreadable,
       round(100.0 * good / nullif(n, 0), 2) AS percent_below_5s,
       good >= 0.999 * n AS meets_sampled_99_9_percent_slo,
       (SELECT min(lower_bound_ms) FROM lower_cdf
        WHERE cumulative >= ceil(0.999 * totals.n)) AS p999_lower_inclusive_ms,
       (SELECT min(upper_bound_ms) FROM upper_cdf
        WHERE cumulative >= ceil(0.999 * totals.n)) AS p999_upper_exclusive_ms
FROM totals;
\pset expanded off
\echo 'Unknown p99.9 bounds mean no finite bound or no samples. Bounds are not exact measurements.'

\echo 'Trend at one resolution. The current period is explicitly partial.'
-- Daily trends include today separately from the closed-day summary above.
SELECT period_start, period_end,
       period_end > now() AS partial_current_period,
       sum(count) AS recorded_samples,
       coalesce(sum(count) FILTER (WHERE lower_bound_ms IS NULL), 0) AS unreadable,
       round(100.0 * coalesce(sum(count) FILTER (WHERE upper_bound_ms <= 5000), 0)
           / nullif(sum(count), 0), 2) AS percent_below_5s
FROM mz_internal.mz_wallclock_global_lag_histogram
WHERE object_id = :'object_id'
  AND period_end - period_start = :'period_width'::interval
  AND period_start >= :'window_start'::timestamptz
  AND period_end <= CASE WHEN :'resolution' = 'day'
                        THEN :'window_end'::timestamptz + INTERVAL '1 day'
                        ELSE :'window_end'::timestamptz END
GROUP BY period_start, period_end
ORDER BY period_start;

\echo 'Distribution across the selected window: [lower, upper) millisecond bounds and workload labels.'
\echo 'A missing upper bound means overflow. Both bounds missing means unreadable, counted against the SLO.'
\pset null 'unbounded'
SELECT lower_bound_ms, upper_bound_ms, labels, sum(count) AS recorded_samples
FROM mz_internal.mz_wallclock_global_lag_histogram
WHERE object_id = :'object_id'
  AND period_end - period_start = :'period_width'::interval
  AND period_start >= :'window_start'::timestamptz
  AND period_end <= :'window_end'::timestamptz
GROUP BY lower_bound_ms, upper_bound_ms, labels
ORDER BY lower_bound_ms NULLS LAST, upper_bound_ms NULLS LAST, labels;
