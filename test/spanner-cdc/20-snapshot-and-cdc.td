# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# The canonical source: initial snapshot, then streamed inserts, updates and
# deletes, including the change shapes that emit no or unusual records.

$ spanner-connect name=spanner project=test-project instance=test-instance database=test-db recreate=true

$ spanner-ddl name=spanner
CREATE TABLE Singers (singer_id INT64 NOT NULL, FullName STRING(MAX), nick STRING(10)) PRIMARY KEY (singer_id)
CREATE TABLE Albums (singer_id INT64 NOT NULL, album_id INT64 NOT NULL, title STRING(MAX)) PRIMARY KEY (singer_id, album_id), INTERLEAVE IN PARENT Singers ON DELETE CASCADE
CREATE TABLE Blobs (id INT64 NOT NULL, s STRING(MAX)) PRIMARY KEY (id)
CREATE CHANGE STREAM mz_stream FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')

$ spanner-execute name=spanner
INSERT INTO Singers (singer_id, FullName, nick) VALUES (1, 'Marc Richards', 'marc'), (2, 'Catalina Smith', NULL), (3, 'Alice Trentor', 'al')
INSERT INTO Albums (singer_id, album_id, title) VALUES (1, 1, 'Total Junk'), (1, 2, 'Go, Go, Go'), (2, 1, 'Green')
INSERT INTO Blobs (id, s) VALUES (1, REPEAT('x', 1000000))
UPDATE Blobs SET s = CONCAT(s, s) WHERE id = 1

> CREATE CONNECTION spanner_conn TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', DATABASE = 'test-db', EMULATOR HOST = '${testdrive.spanner-emulator-host}')

> CREATE SOURCE spanner_src FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'mz_stream')

> CREATE TABLE singers FROM SOURCE spanner_src (REFERENCE "Singers")

> CREATE TABLE albums FROM SOURCE spanner_src (REFERENCE "Albums")

> CREATE TABLE blobs FROM SOURCE spanner_src (REFERENCE "Blobs")

> SELECT type FROM mz_sources WHERE name = 'spanner_src'
spanner

> SELECT * FROM singers
1 "Marc Richards" marc
2 "Catalina Smith" <null>
3 "Alice Trentor" al

> SELECT * FROM albums
1 1 "Total Junk"
1 2 "Go, Go, Go"
2 1 Green

# Values over 1 MiB arrive in chunks.
> SELECT id, length(s) FROM blobs
1 2000000

# Upstream names are kept, so mixed-case columns need quotes. Key columns are
# not nullable.
> SELECT name, nullable, type FROM mz_columns WHERE id = (SELECT id FROM mz_tables WHERE name = 'singers') ORDER BY position
singer_id false bigint
FullName true text
nick true text

> SELECT "FullName" FROM singers WHERE singer_id = 1
"Marc Richards"

> SELECT status FROM mz_internal.mz_source_statuses WHERE name = 'spanner_src'
running

$ spanner-execute name=spanner
INSERT INTO Singers (singer_id, FullName, nick) VALUES (4, 'Lea Martin', 'lea')
UPDATE Singers SET nick = 'cat' WHERE singer_id = 2
DELETE FROM Singers WHERE singer_id = 3
INSERT INTO Blobs (id, s) VALUES (2, REPEAT('y', 1000000))
UPDATE Blobs SET s = CONCAT(s, s) WHERE id = 2

> SELECT * FROM singers
1 "Marc Richards" marc
2 "Catalina Smith" cat
4 "Lea Martin" lea

> SELECT id, length(s) FROM blobs
1 2000000
2 2000000

# Two updates of one row in one transaction show only the final value.
$ spanner-execute name=spanner
UPDATE Singers SET nick = 'm1' WHERE singer_id = 1
UPDATE Singers SET nick = 'm2' WHERE singer_id = 1

# Setting a column to NULL, and an update that changes nothing.
$ spanner-execute name=spanner
UPDATE Singers SET nick = NULL WHERE singer_id = 4
UPDATE Singers SET FullName = FullName WHERE singer_id = 2

# Deleting an absent key, and inserting and deleting a row in one transaction,
# emit no change record.
$ spanner-execute name=spanner
DELETE FROM Singers WHERE singer_id = 99
INSERT INTO Singers (singer_id, FullName) VALUES (5, 'Ephemeral')
DELETE FROM Singers WHERE singer_id = 5

> SELECT * FROM singers
1 "Marc Richards" m2
2 "Catalina Smith" cat
4 "Lea Martin" <null>

# A key deleted and inserted again in later transactions.
$ spanner-execute name=spanner
DELETE FROM Singers WHERE singer_id = 4

> SELECT count(*) FROM singers WHERE singer_id = 4
0

$ spanner-execute name=spanner
INSERT INTO Singers (singer_id, FullName, nick) VALUES (4, 'Lea Martin', 'lea2')

# INSERT OR UPDATE replaces the written columns of an existing row.
$ spanner-execute name=spanner
INSERT OR UPDATE INTO Singers (singer_id, nick) VALUES (2, 'cath'), (6, 'new')

> SELECT * FROM singers
1 "Marc Richards" m2
2 "Catalina Smith" cath
4 "Lea Martin" lea2
6 <null> new

# Deleting a parent cascades to its interleaved children in the same
# transaction.
$ spanner-execute name=spanner
DELETE FROM Singers WHERE singer_id = 1

> SELECT * FROM albums
2 1 Green

> SELECT count(*) FROM singers WHERE singer_id = 1
0

# Many transactions in a row, each touching both tables.
$ spanner-execute name=spanner repeat=100
UPDATE Singers SET nick = CAST(IFNULL(SAFE_CAST(nick AS INT64), 0) + 1 AS STRING) WHERE singer_id = 6
INSERT INTO Albums (singer_id, album_id, title) SELECT 6, CAST(nick AS INT64), 'a' FROM Singers WHERE singer_id = 6

> SELECT nick FROM singers WHERE singer_id = 6
100

> SELECT count(*), min(album_id), max(album_id) FROM albums WHERE singer_id = 6
100 1 100
