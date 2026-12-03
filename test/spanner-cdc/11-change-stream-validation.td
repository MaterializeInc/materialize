# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Misconfigured change streams fail CREATE SOURCE, with the statement that
# fixes them in the hint. Tables and columns the stream does not watch are
# left out.
#
# NOTE: The emulator allows three change streams per table, so each stream
# below watches its own table.
#
# NOTE: The emulator leaves boolean options (exclude_insert, exclude_update,
# exclude_delete, exclude_ttl_deletes, allow_txn_exclusion) out of
# information_schema.change_stream_options, so validation cannot see them
# here. Those checks need real Spanner.

$ spanner-connect name=spanner project=test-project instance=test-instance database=test-db recreate=true

$ spanner-ddl name=spanner
CREATE TABLE Singers (singer_id INT64 NOT NULL, name STRING(MAX)) PRIMARY KEY (singer_id)
CREATE TABLE Albums (album_id INT64 NOT NULL, title STRING(MAX), released INT64) PRIMARY KEY (album_id)
CREATE TABLE OldValues (id INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (id)
CREATE TABLE NewValues (id INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (id)
CREATE CHANGE STREAM cs_singers FOR Singers OPTIONS (value_capture_type = 'NEW_ROW')
CREATE CHANGE STREAM cs_album_title FOR Albums(title) OPTIONS (value_capture_type = 'NEW_ROW')
CREATE CHANGE STREAM cs_old FOR OldValues
CREATE CHANGE STREAM cs_new_values FOR NewValues OPTIONS (value_capture_type = 'NEW_VALUES')
CREATE CHANGE STREAM cs_mutable FOR OldValues OPTIONS (value_capture_type = 'NEW_ROW', partition_mode = 'MUTABLE_KEY_RANGE')
CREATE CHANGE STREAM cs_new_row_old FOR NewValues OPTIONS (value_capture_type = 'NEW_ROW_AND_OLD_VALUES')

$ spanner-execute name=spanner
INSERT INTO Singers (singer_id, name) VALUES (1, 'one')
INSERT INTO Albums (album_id, title, released) VALUES (1, 'first', 1999)
INSERT INTO NewValues (id, v) VALUES (1, 'one')

> CREATE CONNECTION spanner_conn TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', DATABASE = 'test-db', EMULATOR HOST = '${testdrive.spanner-emulator-host}')

! CREATE SOURCE s FROM SPANNER CONNECTION spanner_conn
contains:CHANGE STREAM

! CREATE SOURCE s FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'cs_singers', HEARTBEAT = '1s')
contains:HEARTBEAT

! CREATE SOURCE s FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'no_such_stream')
contains:change stream no_such_stream does not exist

# The stream name is spliced into the change stream query, so it must be a
# plain identifier.
! CREATE SOURCE s FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'cs_singers; DROP TABLE Singers')
contains:invalid change stream name

! CREATE SOURCE s FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'cs_old')
contains:change stream cs_old uses OLD_AND_NEW_VALUES; Materialize requires NEW_ROW
hint:ALTER CHANGE STREAM cs_old SET OPTIONS (value_capture_type = 'NEW_ROW')

! CREATE SOURCE s FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'cs_new_values')
contains:change stream cs_new_values uses NEW_VALUES; Materialize requires NEW_ROW
hint:ALTER CHANGE STREAM cs_new_values SET OPTIONS (value_capture_type = 'NEW_ROW')

! CREATE SOURCE s FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'cs_mutable')
contains:change stream cs_mutable uses partition_mode MUTABLE_KEY_RANGE, which is not supported
hint:ALTER CHANGE STREAM cs_mutable SET OPTIONS (partition_mode = 'IMMUTABLE_KEY_RANGE')

# NEW_ROW_AND_OLD_VALUES also carries full rows.
> CREATE SOURCE src_new_row_old FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'cs_new_row_old')

> CREATE TABLE new_values FROM SOURCE src_new_row_old (REFERENCE "NewValues")

$ spanner-execute name=spanner
UPDATE NewValues SET v = 'uno' WHERE id = 1
INSERT INTO NewValues (id, v) VALUES (2, 'two')

> SELECT * FROM new_values
1 uno
2 two

# A table the stream does not watch is not offered, and the error says why.
> CREATE SOURCE src_singers FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'cs_singers')

! CREATE TABLE albums FROM SOURCE src_singers (REFERENCE "Albums")
contains:upstream table Albums cannot be ingested: change stream cs_singers does not track it

! CREATE TABLE nope FROM SOURCE src_singers (REFERENCE "NoSuchTable")
contains:NoSuchTable

> CREATE TABLE singers FROM SOURCE src_singers (REFERENCE "Singers")

> SELECT * FROM singers
1 one

# A stream that watches only some columns: the table gets the key and the
# watched columns.
> CREATE SOURCE src_album_title FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'cs_album_title')

> CREATE TABLE albums FROM SOURCE src_album_title (REFERENCE "Albums")

> SELECT name FROM mz_columns WHERE id = (SELECT id FROM mz_tables WHERE name = 'albums') ORDER BY position
album_id
title

$ spanner-execute name=spanner
INSERT INTO Albums (album_id, title, released) VALUES (2, 'second', 2001)
UPDATE Albums SET title = 'first!' WHERE album_id = 1

> SELECT * FROM albums
1 first!
2 second
