#!/usr/bin/env bash
# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Requires psql and a running local environmentd with histogram collection
# enabled. MZ_URL defaults to the local public SQL port. MZ_CLUSTER optionally
# selects an existing cluster with a replica. No system or cluster settings
# are changed. The workload uses a unique schema and is removed on exit.
# WAIT_SECONDS (default 180) bounds polling, allowing the default 60s flush.
# For older objects, run the companion SQL directly with their object_id.
# A new workload cannot demonstrate 30 days of history. Empty closed-day
# results are evidence of missing history, not evidence that the SLO passed.
set -euo pipefail
export PGOPTIONS="${PGOPTIONS:-} -c client_min_messages=warning"

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
url=${MZ_URL:-postgres://materialize@localhost:6875/materialize}
schema="freshness_histogram_demo_${BASHPID}_${RANDOM}"
wait_seconds=${WAIT_SECONDS:-180}
if [[ ! $wait_seconds =~ ^[1-9][0-9]*$ ]]; then
    echo 'WAIT_SECONDS must be a positive integer' >&2
    exit 1
fi
psql_cmd=(psql -X -q "$url" -P pager=off -v ON_ERROR_STOP=1)
cluster=${MZ_CLUSTER:-$("${psql_cmd[@]}" -Atc "SHOW cluster")}
created=false
writer_pid=
cleanup() {
    if [[ -n $writer_pid ]]; then
        kill "$writer_pid" 2>/dev/null || true
        wait "$writer_pid" 2>/dev/null || true
    fi
    if [[ $created == true ]]; then
        "${psql_cmd[@]}" -v schema="$schema" <<'SQL'
DROP SCHEMA :"schema" CASCADE;
SQL
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
"${psql_cmd[@]}" -v schema="$schema" <<'SQL'
CREATE SCHEMA :"schema";
SQL
created=true
"${psql_cmd[@]}" -v schema="$schema" -v cluster="$cluster" <<'SQL'
CREATE TABLE :"schema".input_rows (observed_at timestamptz);
CREATE MATERIALIZED VIEW :"schema".running_total IN CLUSTER :"cluster"
    AS SELECT count(*) AS rows_seen FROM :"schema".input_rows;
SQL
object_id=$("${psql_cmd[@]}" -At -v schema="$schema" <<'SQL'
SELECT o.id FROM mz_catalog.mz_objects o
JOIN mz_catalog.mz_schemas s ON s.id = o.schema_id
WHERE s.name = :'schema' AND o.name = 'running_total';
SQL
)
# Keep real writes flowing without requiring a private-preview load generator.
"${psql_cmd[@]}" -q -v schema="$schema" >/dev/null <<'SQL' &
INSERT INTO :"schema".input_rows VALUES (now());
\watch 0.25
SQL
writer_pid=$!
echo "Waiting for at least 10 recorded samples and a finite bucket for $object_id"
deadline=$((SECONDS + wait_seconds))
while :; do
    ready=$("${psql_cmd[@]}" -At -v object_id="$object_id" <<'SQL'
SELECT coalesce(sum(count), 0) >= 10
       AND coalesce(sum(count) FILTER (WHERE upper_bound_ms IS NOT NULL), 0) > 0
FROM mz_internal.mz_wallclock_global_lag_histogram
WHERE object_id = :'object_id'
  AND period_end - period_start = INTERVAL '1 minute';
SQL
)
    if [[ $ready == t ]]; then
        break
    fi
    if (( SECONDS >= deadline )); then
        echo 'No usable samples before timeout. Check histogram enablement and cluster health.' >&2
        exit 1
    fi
    sleep 1
done
echo 'The same observed seconds are retained at both resolutions, for storage and compute.'
"${psql_cmd[@]}" -v schema="$schema" <<'SQL'
SELECT o.name,
       sum(h.count) FILTER (WHERE h.period_end - h.period_start = INTERVAL '1 minute') AS minute_samples,
       sum(h.count) FILTER (WHERE h.period_end - h.period_start = INTERVAL '24 hours') AS daily_samples
FROM mz_internal.mz_wallclock_global_lag_histogram AS h
JOIN mz_catalog.mz_objects AS o ON o.id = h.object_id
JOIN mz_catalog.mz_schemas AS s ON s.id = o.schema_id
WHERE s.name = :'schema'
GROUP BY o.name
ORDER BY o.name;
SQL
for resolution in minute day; do
    echo
    if [[ $resolution == minute ]]; then
        echo 'Recent freshness: last hour, including the current minute.'
    else
        echo 'Longer history: last 30 complete UTC days. A new object has none yet.'
    fi
    "${psql_cmd[@]}" -v object_id="$object_id" -v resolution="$resolution" \
        -f "$root/freshness-histogram-demo.sql"
done
