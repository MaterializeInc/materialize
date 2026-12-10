# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

$ postgres-connect name=mz_system url=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}

$ postgres-execute connection=mz_system
ALTER SYSTEM SET storage_suspend_and_restart_delay = '100ms'

> CREATE SECRET IF NOT EXISTS restart_access_key_secret AS '${arg.s3-access-key}'

> CREATE CONNECTION restart_polaris TO ICEBERG CATALOG (
    CATALOG TYPE = 'REST',
    URL = 'http://polaris:8181/api/catalog',
    CREDENTIAL = 'root:root',
    WAREHOUSE = 'default_catalog',
    SCOPE = 'PRINCIPAL_ROLE:ALL'
  );

> CREATE TABLE created_from (a int);

> INSERT INTO created_from VALUES (1);

> CREATE TABLE mismatched (a int, b text);

> CREATE SINK restart_sink
    FROM created_from
    INTO ICEBERG CATALOG CONNECTION restart_polaris (
        NAMESPACE 'default_namespace',
        TABLE 'restart_table'
    )
    MODE APPEND
    WITH (COMMIT INTERVAL '1s');

> SELECT ss.messages_committed
  FROM mz_internal.mz_sink_statistics ss
  JOIN mz_catalog.mz_sinks s ON s.id = ss.id
  WHERE s.name = 'restart_sink'
1

$ duckdb-execute name=restart_iceberg
CREATE SECRET s3_secret_restart (TYPE S3, KEY_ID 'tduser', SECRET '${arg.s3-access-key}', ENDPOINT '${arg.aws-endpoint}', URL_STYLE 'path', USE_SSL false, REGION 'minio');
SET unsafe_enable_version_guessing = true;

$ duckdb-query name=restart_iceberg
SELECT a, _mz_diff FROM iceberg_scan('s3://test-bucket/default_namespace/restart_table') ORDER BY a
1 1

# The rendering of this definition fails before it compares schemas.
> ALTER SINK restart_sink SET FROM mismatched;

> SELECT count(*) > 0
    FROM mz_internal.mz_sink_status_history h
    JOIN mz_sinks s ON s.id = h.sink_id
    WHERE s.name = 'restart_sink' AND h.error LIKE '%synthetic error%';
true

# The restart is requested 100ms after the failure, and then looks up its as-of.
$ sleep-is-probably-flaky-i-have-justified-my-need-with-a-comment duration=1s

# NOTE: An ALTER SINK waits for the sink to pass the new relation's since,
# which a failed sink only does for the relation it was created on.
> ALTER SINK restart_sink SET FROM created_from;

# Each rendering of the sink reports `starting` once. The restart's is the
# fourth, after the creation and the two ALTER SINKs.
> SELECT count(*)
    FROM mz_internal.mz_sink_status_history h
    JOIN mz_sinks s ON s.id = h.sink_id
    WHERE s.name = 'restart_sink' AND h.status = 'starting';
4

> INSERT INTO created_from VALUES (2);

> SELECT ss.messages_committed
  FROM mz_internal.mz_sink_statistics ss
  JOIN mz_catalog.mz_sinks s ON s.id = ss.id
  WHERE s.name = 'restart_sink'
2

> SELECT count(*)
    FROM mz_internal.mz_sink_status_history h
    JOIN mz_sinks s ON s.id = h.sink_id
    WHERE s.name = 'restart_sink'
        AND h.error LIKE '%schema does not match expected schema%';
0

> SELECT status FROM mz_internal.mz_sink_statuses WHERE name = 'restart_sink';
running

$ duckdb-query name=restart_iceberg
SELECT a, _mz_diff FROM iceberg_scan('s3://test-bucket/default_namespace/restart_table') ORDER BY a
1 1
2 1
