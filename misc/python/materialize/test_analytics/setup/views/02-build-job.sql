-- Copyright Materialize, Inc. and contributors. All rights reserved.
--
-- Use of this software is governed by the Business Source License
-- included in the LICENSE file at the root of this repository.
--
-- As of the Change Date specified in that file, in accordance with
-- the Business Source License, use of this software will be governed
-- by the Apache License, Version 2.0.

-- An upload can stop between inserting a retry and updating is_latest_retry.
-- Use the newest persisted attempt even in that case.
CREATE VIEW IF NOT EXISTS v_latest_build_jobs AS
SELECT DISTINCT ON (build_id, build_step_id, shard_index)
    build_id, build_step_id, shard_index, build_step_key, build_job_id,
    start_time, end_time, success
FROM build_job
OPTIONS (DISTINCT ON INPUT GROUP SIZE = 16)
ORDER BY build_id, build_step_id, shard_index, retry_count DESC, build_job_id DESC;

-- meta data of (the latest retry of) each eventually successful build job
CREATE OR REPLACE VIEW v_successful_build_jobs AS
SELECT
    b.build_id,
    bj.build_job_id,
    bj.build_step_id,
    b.branch,
    b.pipeline,
    b.build_number,
    b.commit_hash,
    b.mz_version,
    b.date,
    concat('https://buildkite.com/materialize/', b.pipeline, '/builds/', b.build_number, '#', bj.build_job_id),
    bj.build_step_key,
    bj.shard_index
FROM build b
INNER JOIN v_latest_build_jobs bj
  ON b.build_id = bj.build_id
WHERE bj.success = TRUE;

CREATE OR REPLACE VIEW v_build_job_success_unsharded AS
SELECT
    bj.build_id,
    bj.build_step_key,
    date_trunc('day', min(bj.start_time)) AS day,
    -- success when no shard failed
    sum(CASE WHEN bj.success THEN 0 ELSE 1 END) = 0 AS success,
    sum(extract(EPOCH FROM (bj.end_time - bj.start_time))) AS duration_in_sec,
    count(*) as count_shards
FROM v_latest_build_jobs bj
LEFT JOIN build_step_shards s USING (build_id, build_step_id)
GROUP BY
    bj.build_id,
    bj.build_step_key
-- A missing shard is not evidence that the whole step passed.
HAVING bool_or(NOT bj.success) OR max(s.shard_count) IS NULL OR count(*) = max(s.shard_count)
;

CREATE OR REPLACE MATERIALIZED VIEW mv_recent_build_job_success_on_main_v2
IN CLUSTER test_analytics AS
-- Keep only the job ID and partition/order columns in the window. Rank
-- build numbers so retries don't crowd older builds out of the last five.
-- Keep a sixth build because the caller may already have uploaded its result.
WITH jobs AS (
    SELECT pipeline, build_step_key, shard_index, build_number, build_job_id
    FROM build_job
    JOIN build ON build.build_id = build_job.build_id AND build.branch = 'main'
), recent AS (
    SELECT dense_rank() OVER (
        PARTITION BY pipeline, build_step_key, shard_index ORDER BY build_number DESC
    ) AS row_number, jobs.*
    FROM jobs
)
SELECT DISTINCT ON (bj.build_id, bj.build_step_id, bj.shard_index)
    recent.row_number, recent.pipeline, recent.build_step_key, recent.shard_index,
    recent.build_number, bj.build_id, bj.build_job_id, bj.success AS build_step_success
FROM recent JOIN build_job bj ON bj.build_job_id = recent.build_job_id
WHERE recent.row_number <= 6
OPTIONS (DISTINCT ON INPUT GROUP SIZE = 16)
ORDER BY bj.build_id, bj.build_step_id, bj.shard_index, bj.retry_count DESC, bj.build_job_id DESC;

ALTER VIEW v_latest_build_jobs OWNER TO qa;
ALTER VIEW v_successful_build_jobs OWNER TO qa;
ALTER VIEW v_build_job_success_unsharded OWNER TO qa;
ALTER MATERIALIZED VIEW mv_recent_build_job_success_on_main_v2 OWNER TO qa;
GRANT SELECT ON TABLE mv_recent_build_job_success_on_main_v2 TO "hetzner-ci";
