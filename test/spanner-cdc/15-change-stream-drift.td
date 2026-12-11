# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Upstream changes to a running source's change stream or tables become
# definite errors with the right scope.
#
# Some of these changes emit no change record, so only the connector's
# periodic re-validation of information_schema (every 60 s by default) can
# see them. Hence the long timeout.

$ set-sql-timeout duration=240s

$ spanner-connect name=spanner project=test-project instance=test-instance database=test-db recreate=true

$ spanner-ddl name=spanner
CREATE TABLE Captured (id INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (id)
CREATE TABLE Streamed (id INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (id)
CREATE TABLE Kept (id INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (id)
CREATE TABLE Gone (id INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (id)
CREATE TABLE Other (id INT64 NOT NULL) PRIMARY KEY (id)
CREATE CHANGE STREAM cs_captured FOR Captured OPTIONS (value_capture_type = 'NEW_ROW')
CREATE CHANGE STREAM cs_streamed FOR Streamed OPTIONS (value_capture_type = 'NEW_ROW')
CREATE CHANGE STREAM cs_all FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')

$ spanner-execute name=spanner
INSERT INTO Captured (id, v) VALUES (1, 'a')
INSERT INTO Streamed (id, v) VALUES (1, 'a')
INSERT INTO Kept (id, v) VALUES (1, 'a')
INSERT INTO Gone (id, v) VALUES (1, 'a')

> CREATE CONNECTION spanner_conn TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', DATABASE = 'test-db', EMULATOR HOST = '${testdrive.spanner-emulator-host}')

> CREATE SOURCE src_captured FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'cs_captured')
> CREATE TABLE captured FROM SOURCE src_captured (REFERENCE "Captured")

> CREATE SOURCE src_streamed FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'cs_streamed')
> CREATE TABLE streamed FROM SOURCE src_streamed (REFERENCE "Streamed")

> CREATE SOURCE src_all FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'cs_all')
> CREATE TABLE kept FROM SOURCE src_all (REFERENCE "Kept")
> CREATE TABLE gone FROM SOURCE src_all (REFERENCE "Gone")

> SELECT * FROM captured
1 a

> SELECT * FROM streamed
1 a

> SELECT * FROM kept
1 a

> SELECT * FROM gone
1 a

# Switching the stream to a capture type without full rows. The next change
# record carries the new type.
$ spanner-ddl name=spanner
ALTER CHANGE STREAM cs_captured SET OPTIONS (value_capture_type = 'OLD_AND_NEW_VALUES')

$ spanner-execute name=spanner
UPDATE Captured SET v = 'b' WHERE id = 1

! SELECT * FROM captured
contains:OLD_AND_NEW_VALUES

# Dropping the stream ends its queries with NOT_FOUND.
$ spanner-ddl name=spanner
DROP CHANGE STREAM cs_streamed

! SELECT * FROM streamed
contains:change stream cs_streamed does not exist

# Dropping an ingested table: only re-validation sees it. Other tables of the
# same source keep working.
$ spanner-ddl name=spanner
DROP TABLE Gone

$ spanner-execute name=spanner
INSERT INTO Kept (id, v) VALUES (2, 'b')

! SELECT * FROM gone
contains:Gone

> SELECT * FROM kept
1 a
2 b

# The stream stops watching the ingested table, silently.
#
# NOTE: `ALTER CHANGE STREAM cs_all DROP FOR ALL` would be the harsher case,
# but the emulator keeps reporting the stream as FOR ALL in
# information_schema.change_streams afterwards, while emitting nothing, so
# re-validation cannot see it there. That case needs real Spanner.
$ spanner-ddl name=spanner
ALTER CHANGE STREAM cs_all SET FOR Other

! SELECT * FROM kept
contains:is no longer tracked by change stream cs_all

# Leave no failed sources behind for the composition's final health check.
> DROP SOURCE src_captured, src_streamed, src_all CASCADE
