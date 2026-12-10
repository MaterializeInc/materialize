# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# 10 KB values to cover batching

$ set-sql-timeout duration=300s

> CREATE SECRET access_key_secret AS '${arg.s3-access-key}'

> CREATE CONNECTION polaris TO ICEBERG CATALOG (
    CATALOG TYPE = 'REST',
    URL = 'http://polaris:8181/api/catalog',
    CREDENTIAL = 'root:root',
    WAREHOUSE = 'default_catalog',
    SCOPE = 'PRINCIPAL_ROLE:ALL'
  );

> CREATE CLUSTER batch_cluster SIZE 'scale=1,workers=1';

> CREATE TABLE batch_src (key INT, val TEXT);

> INSERT INTO batch_src
  SELECT key, CASE WHEN key <= 1000 THEN repeat('x', 10000) ELSE 'v0' END
  FROM generate_series(1, 5000) AS key;

> CREATE SINK batch_upsert
  IN CLUSTER batch_cluster
  FROM batch_src
  INTO ICEBERG CATALOG CONNECTION polaris (
      NAMESPACE 'default_namespace',
      TABLE 'batch_upsert'
  )
  KEY (key) NOT ENFORCED
  MODE UPSERT
  WITH (COMMIT INTERVAL '1s');

> CREATE SINK batch_append
  IN CLUSTER batch_cluster
  FROM batch_src
  INTO ICEBERG CATALOG CONNECTION polaris (
      NAMESPACE 'default_namespace',
      TABLE 'batch_append'
  )
  MODE APPEND
  WITH (COMMIT INTERVAL '1s');

> SELECT count(*) FROM mz_internal.mz_sink_statistics ss
  JOIN mz_sinks s ON s.id = ss.id
  WHERE s.name LIKE 'batch_%' AND ss.messages_committed = 5000
2

> ALTER CLUSTER batch_cluster SET (REPLICATION FACTOR 0)

> UPDATE batch_src SET val = 'v1' WHERE key > 1000

> UPDATE batch_src SET val = 'v2' WHERE key > 1000

> DELETE FROM batch_src WHERE key % 10 = 0

> INSERT INTO batch_src SELECT key, 'v3' FROM generate_series(5001, 6000) AS key

> DELETE FROM batch_src WHERE key > 5500

> UPDATE batch_src SET val = 'v4' WHERE key % 10 = 1

$ set-from-sql var=last_write
SELECT mz_now()::text FROM batch_src LIMIT 1

> ALTER CLUSTER batch_cluster SET (REPLICATION FACTOR 1)

> SELECT count(*) FROM mz_internal.mz_frontiers f
  JOIN mz_sinks s ON s.id = f.object_id
  WHERE s.name LIKE 'batch_%' AND f.write_frontier > '${last_write}'::mz_timestamp
2

> SELECT left(val, 2), count(*) FROM batch_src GROUP BY 1
v2 3200
v3 450
v4 550
xx 800

$ duckdb-execute name=iceberg
CREATE SECRET s3_sec (TYPE S3, KEY_ID 'tduser', SECRET '${arg.s3-access-key}', ENDPOINT '${arg.aws-endpoint}', URL_STYLE 'path', USE_SSL false, REGION 'minio');
SET unsafe_enable_version_guessing = true;

$ duckdb-query name=iceberg
SELECT count(*), count(DISTINCT key) FROM iceberg_scan('s3://test-bucket/default_namespace/batch_upsert')
5000 5000

$ duckdb-query name=iceberg
SELECT left(val, 2), count(*) FROM iceberg_scan('s3://test-bucket/default_namespace/batch_upsert') GROUP BY 1 ORDER BY 1
v2 3200
v3 450
v4 550
xx 800

$ duckdb-query name=iceberg
SELECT count(*), sum(_mz_diff) FROM iceberg_scan('s3://test-bucket/default_namespace/batch_append')
24100 5000

$ duckdb-query name=iceberg
SELECT left(val, 2), sum(_mz_diff) FROM iceberg_scan('s3://test-bucket/default_namespace/batch_append') GROUP BY 1 HAVING sum(_mz_diff) <> 0 ORDER BY 1
v2 3200
v3 450
v4 550
xx 800
