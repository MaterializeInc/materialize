# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.


# A table dropped and recreated upstream with the same columns fails with a
# table error, while the source's other tables keep running. Neither the
# change stream nor information_schema shows the replacement, so the source
# reads the database's schema change history: once for a replacement while it
# runs, once for one while it has no replica.

$ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
ALTER SYSTEM SET storage_source_sdk_revalidate_interval = '5s'

$ spanner-connect name=spanner project=test-project instance=test-instance database=recreate-db recreate=true

$ spanner-ddl name=spanner
CREATE TABLE R (id INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (id)
CREATE TABLE Q (id INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (id)
CREATE TABLE K (id INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (id)
CREATE CHANGE STREAM cs_recreate FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')

$ spanner-execute name=spanner
INSERT INTO R (id, v) VALUES (1, 'old')
INSERT INTO R (id, v) VALUES (2, 'old')
INSERT INTO Q (id, v) VALUES (1, 'old')
INSERT INTO K (id, v) VALUES (1, 'a')

> CREATE CLUSTER recreate_cluster SIZE = 'scale=1,workers=1'
> CREATE CONNECTION recreate_conn TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', DATABASE = 'recreate-db', EMULATOR HOST = '${testdrive.spanner-emulator-host}')
> CREATE SOURCE recreate_src IN CLUSTER recreate_cluster FROM SPANNER CONNECTION recreate_conn (CHANGE STREAM = 'cs_recreate')
> CREATE TABLE r FROM SOURCE recreate_src (REFERENCE "R")
> CREATE TABLE q FROM SOURCE recreate_src (REFERENCE "Q")
> CREATE TABLE k FROM SOURCE recreate_src (REFERENCE "K")

> SELECT * FROM r
1 old
2 old

> SELECT * FROM q
1 old

> SELECT * FROM k
1 a

# Replaced while the source runs.
$ spanner-ddl name=spanner
DROP TABLE R
CREATE TABLE R (id INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (id)

$ spanner-execute name=spanner
INSERT INTO R (id, v) VALUES (3, 'new')

! SELECT * FROM r
contains:was replaced upstream by `DROP TABLE R`

$ spanner-execute name=spanner
INSERT INTO K (id, v) VALUES (2, 'b')

> SELECT * FROM k
1 a
2 b

# Replaced while no reader runs, so only the history shows it.
> ALTER CLUSTER recreate_cluster SET (REPLICATION FACTOR 0)

> SELECT status FROM mz_internal.mz_source_statuses WHERE name = 'recreate_src'
paused

$ spanner-ddl name=spanner
DROP TABLE Q
CREATE TABLE Q (id INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (id)

> ALTER CLUSTER recreate_cluster SET (REPLICATION FACTOR 1)

! SELECT * FROM q
contains:was replaced upstream by `DROP TABLE Q`

$ spanner-execute name=spanner
INSERT INTO K (id, v) VALUES (3, 'c')

> SELECT * FROM k
1 a
2 b
3 c

# A table created after the replacement reads the new table.
> DROP TABLE r

> CREATE TABLE r FROM SOURCE recreate_src (REFERENCE "R")

> SELECT * FROM r
3 new

> SELECT status FROM mz_internal.mz_source_statuses WHERE name = 'recreate_src'
running

$ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
ALTER SYSTEM RESET storage_source_sdk_revalidate_interval

# Leave no failed sources behind for the composition's final health check.
> DROP SOURCE recreate_src CASCADE
> DROP CLUSTER recreate_cluster
