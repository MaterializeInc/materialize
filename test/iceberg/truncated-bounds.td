# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# The data file has more rows than Parquet puts into a row group by default. Its
# largest key is longer than 64 bytes, so Parquet only has a truncated statistic
# for it. The bounds of the file in the Iceberg manifest must still cover this
# key, because readers skip files by them.

$ set-sql-timeout duration=300s

> CREATE SECRET access_key_secret AS '${arg.s3-access-key}'

> CREATE CONNECTION polaris TO ICEBERG CATALOG (
    CATALOG TYPE = 'REST',
    URL = 'http://polaris:8181/api/catalog',
    CREDENTIAL = 'root:root',
    WAREHOUSE = 'default_catalog',
    SCOPE = 'PRINCIPAL_ROLE:ALL'
  );

> CREATE CLUSTER bounds_cluster SIZE 'scale=1,workers=1';

> CREATE TABLE pages (url text NOT NULL);

> INSERT INTO pages
  SELECT '/product/' || g FROM generate_series(1, 1100000) g
  UNION ALL VALUES ('/search?q=' || repeat('y', 60));

> CREATE SINK pages_sink
  IN CLUSTER bounds_cluster
  FROM pages
  INTO ICEBERG CATALOG CONNECTION polaris (
      NAMESPACE 'default_namespace',
      TABLE 'pages'
  )
  KEY (url) NOT ENFORCED
  MODE UPSERT
  WITH (COMMIT INTERVAL '5s');

> SELECT messages_committed FROM mz_internal.mz_sink_statistics ss
  JOIN mz_sinks s ON s.id = ss.id WHERE s.name = 'pages_sink'
1100001

$ duckdb-execute name=iceberg
CREATE SECRET s3_sec (TYPE S3, KEY_ID 'tduser', SECRET '${arg.s3-access-key}', ENDPOINT '${arg.aws-endpoint}', URL_STYLE 'path', USE_SSL false, REGION 'minio');
SET unsafe_enable_version_guessing = true;

$ duckdb-query name=iceberg
SELECT count(*) FROM iceberg_scan('s3://test-bucket/default_namespace/pages')
1100001

$ duckdb-query name=iceberg
SELECT count(*) FROM iceberg_scan('s3://test-bucket/default_namespace/pages') WHERE url = '/search?q=' || repeat('y', 60)
1
