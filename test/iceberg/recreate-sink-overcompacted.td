# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# A sink created against a table that an earlier sink already committed to
# reads that sink's frontier as its resume upper. Its own as-of is later, so
# the input looks compacted past the resume upper.

> CREATE SECRET IF NOT EXISTS overcompacted_access_key_secret AS '${arg.s3-access-key}'

> CREATE CONNECTION overcompacted_polaris TO ICEBERG CATALOG (
    CATALOG TYPE = 'REST',
    URL = 'http://polaris:8181/api/catalog',
    CREDENTIAL = 'root:root',
    WAREHOUSE = 'default_catalog',
    SCOPE = 'PRINCIPAL_ROLE:ALL'
  );

> CREATE TABLE overcompacted_src (a int);

> INSERT INTO overcompacted_src VALUES (1);

> CREATE SINK overcompacted_sink_v1
    FROM overcompacted_src
    INTO ICEBERG CATALOG CONNECTION overcompacted_polaris (
        NAMESPACE 'default_namespace',
        TABLE 'overcompacted_table'
    )
    MODE APPEND
    WITH (COMMIT INTERVAL '1s');

# Iceberg sinks commit asynchronously. Wait for the first batch to be committed
# before dropping the sink, so the table carries a frontier.
$ sleep-is-probably-flaky-i-have-justified-my-need-with-a-comment duration=5s

$ duckdb-execute name=overcompacted_iceberg
CREATE SECRET s3_secret_overcompacted (TYPE S3, KEY_ID 'tduser', SECRET '${arg.s3-access-key}', ENDPOINT '${arg.aws-endpoint}', URL_STYLE 'path', USE_SSL false, REGION 'minio');
SET unsafe_enable_version_guessing = true;

$ duckdb-query name=overcompacted_iceberg
SELECT a, _mz_diff FROM iceberg_scan('s3://test-bucket/default_namespace/overcompacted_table') ORDER BY a
1 1

> DROP SINK overcompacted_sink_v1;

# Let the input's since advance past the frontier the dropped sink committed.
$ sleep-is-probably-flaky-i-have-justified-my-need-with-a-comment duration=10s

> CREATE SINK overcompacted_sink_v2
    FROM overcompacted_src
    INTO ICEBERG CATALOG CONNECTION overcompacted_polaris (
        NAMESPACE 'default_namespace',
        TABLE 'overcompacted_table'
    )
    MODE APPEND
    WITH (COMMIT INTERVAL '1s');

# Long enough for a restarting sink to stall more than once.
$ sleep-is-probably-flaky-i-have-justified-my-need-with-a-comment duration=20s

> SELECT status, error LIKE '%cannot resume: input compacted to%'
    FROM mz_internal.mz_sink_statuses WHERE name = 'overcompacted_sink_v2';
stalled true

# A restart cannot fix the overcompaction, so the sink stalls once and stays there.
> SELECT count(*)
    FROM mz_internal.mz_sink_status_history h
    JOIN mz_sinks s ON s.id = h.sink_id
    WHERE s.name = 'overcompacted_sink_v2' AND h.status = 'stalled';
1
