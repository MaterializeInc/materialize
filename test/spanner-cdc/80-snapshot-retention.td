# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# A table whose snapshot starts after version_retention_period has passed
# since CREATE TABLE pinned its frontier fails with a table error that names
# the setting. The source keeps serving its other tables. The emulator accepts
# a 10 s retention and enforces it as the maximum staleness of a read.

$ set-sql-timeout duration=240s

$ spanner-connect name=spanner project=test-project instance=test-instance database=retention-db recreate=true

$ spanner-ddl name=spanner
CREATE TABLE Old (id INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (id)
CREATE TABLE Other (id INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (id)
CREATE CHANGE STREAM cs_retention FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')
ALTER DATABASE `retention-db` SET OPTIONS (version_retention_period = '10s')

$ spanner-execute name=spanner
INSERT INTO Old (id, v) VALUES (1, 'a')
INSERT INTO Other (id, v) VALUES (1, 'a')

> CREATE CLUSTER retention_cluster SIZE = 'scale=1,workers=1', REPLICATION FACTOR 0
> CREATE CONNECTION retention_conn TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', DATABASE = 'retention-db', EMULATOR HOST = '${testdrive.spanner-emulator-host}')
> CREATE SOURCE retention_src IN CLUSTER retention_cluster FROM SPANNER CONNECTION retention_conn (CHANGE STREAM = 'cs_retention')
> CREATE TABLE old FROM SOURCE retention_src (REFERENCE "Old")

# With no replica, nothing reads the snapshot until the pinned frontier is
# older than the retention.
$ sleep-is-probably-flaky-i-have-justified-my-need-with-a-comment duration=15s

> ALTER CLUSTER retention_cluster SET (REPLICATION FACTOR 1)

! SELECT * FROM old
contains:cannot read the snapshot of table Old

> SELECT details->'hints'->>0 ~ 'version_retention_period' FROM mz_internal.mz_source_statuses WHERE name = 'old'
true

$ spanner-ddl name=spanner
ALTER DATABASE `retention-db` SET OPTIONS (version_retention_period = '1h')

> CREATE TABLE other FROM SOURCE retention_src (REFERENCE "Other")

$ spanner-execute name=spanner
INSERT INTO Other (id, v) VALUES (2, 'b')

> SELECT * FROM other
1 a
2 b

> SELECT status FROM mz_internal.mz_source_statuses WHERE name = 'retention_src'
running

# The error ends the table for good. Its shard is closed, so a reader started
# later leaves the table out. One that streamed it again would do so on top of
# no snapshot.
> SELECT name, write_frontier IS NULL
  FROM mz_internal.mz_frontiers
  JOIN mz_tables ON id = object_id
  WHERE name IN ('old', 'other')
old true
other false

> ALTER CLUSTER retention_cluster SET (REPLICATION FACTOR 0)

$ spanner-execute name=spanner
INSERT INTO Old (id, v) VALUES (2, 'b')
INSERT INTO Other (id, v) VALUES (3, 'c')

> ALTER CLUSTER retention_cluster SET (REPLICATION FACTOR 1)

> SELECT * FROM other
1 a
2 b
3 c

! SELECT * FROM old
contains:cannot read the snapshot of table Old

> SELECT name, write_frontier IS NULL
  FROM mz_internal.mz_frontiers
  JOIN mz_tables ON id = object_id
  WHERE name IN ('old', 'other')
old true
other false

# Leave no failed sources behind for the composition's final health check.
> DROP SOURCE retention_src CASCADE
> DROP CLUSTER retention_cluster
