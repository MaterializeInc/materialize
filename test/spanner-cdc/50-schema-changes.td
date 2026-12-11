# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Upstream schema changes. An added column is ignored, a widened string is
# compatible, and a dropped or retyped column puts a definite error on that
# table only. The other tables of the source keep ingesting.

$ set-sql-timeout duration=240s

$ spanner-connect name=spanner project=test-project instance=test-instance database=test-db recreate=true

$ spanner-ddl name=spanner
CREATE TABLE Singers (singer_id INT64 NOT NULL, name STRING(10), bio STRING(MAX)) PRIMARY KEY (singer_id)
CREATE TABLE Albums (album_id INT64 NOT NULL, title STRING(MAX), label STRING(MAX)) PRIMARY KEY (album_id)
CREATE TABLE Retyped (id INT64 NOT NULL, payload STRING(MAX)) PRIMARY KEY (id)
CREATE TABLE Other (id INT64 NOT NULL, v INT64) PRIMARY KEY (id)
CREATE CHANGE STREAM mz_stream FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')

$ spanner-execute name=spanner
INSERT INTO Singers (singer_id, name, bio) VALUES (1, 'a', 'bio1'), (2, 'b', 'bio2')
INSERT INTO Albums (album_id, title, label) VALUES (1, 'first', 'L1'), (2, 'second', 'L2')
INSERT INTO Retyped (id, payload) VALUES (1, 'text')
INSERT INTO Other (id, v) VALUES (1, 1)

> CREATE CONNECTION spanner_conn TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', DATABASE = 'test-db', EMULATOR HOST = '${testdrive.spanner-emulator-host}')

> CREATE SOURCE spanner_src FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'mz_stream')

> CREATE TABLE singers FROM SOURCE spanner_src (REFERENCE "Singers")
> CREATE TABLE albums FROM SOURCE spanner_src (REFERENCE "Albums")
> CREATE TABLE retyped FROM SOURCE spanner_src (REFERENCE "Retyped")
> CREATE TABLE other FROM SOURCE spanner_src (REFERENCE "Other")

> SELECT * FROM albums
1 first L1
2 second L2

# ADD COLUMN: the table keeps the columns it was created with, and rows that
# set the new column still arrive.
$ spanner-ddl name=spanner
ALTER TABLE Singers ADD COLUMN country STRING(MAX)

$ spanner-execute name=spanner
INSERT INTO Singers (singer_id, name, bio, country) VALUES (3, 'c', 'bio3', 'NZ')
UPDATE Singers SET country = 'US', bio = 'bio1b' WHERE singer_id = 1

> SELECT * FROM singers
1 a bio1b
2 b bio2
3 c bio3

> SELECT name FROM mz_columns WHERE id = (SELECT id FROM mz_tables WHERE name = 'singers') ORDER BY position
singer_id
name
bio

# Widening STRING(10) to STRING(MAX) does not change the column's type.
$ spanner-ddl name=spanner
ALTER TABLE Singers ALTER COLUMN name STRING(MAX)

$ spanner-execute name=spanner
INSERT INTO Singers (singer_id, name, bio) VALUES (4, 'a name longer than ten', 'bio4')

> SELECT singer_id, name FROM singers WHERE singer_id = 4
4 "a name longer than ten"

# DROP COLUMN of an ingested column errors the table that lost it.
$ spanner-ddl name=spanner
ALTER TABLE Albums DROP COLUMN label

$ spanner-execute name=spanner
INSERT INTO Albums (album_id, title) VALUES (3, 'third')
UPDATE Other SET v = 2 WHERE id = 1

! SELECT * FROM albums
contains:upstream column label was dropped

# The other tables keep ingesting, including in the same transactions.
> SELECT * FROM other
1 2

$ spanner-execute name=spanner
UPDATE Other SET v = 3 WHERE id = 1
INSERT INTO Singers (singer_id, name, bio) VALUES (5, 'e', 'bio5')
UPDATE Albums SET title = 'first again' WHERE album_id = 1

> SELECT * FROM other
1 3

> SELECT count(*) FROM singers
5

# The error is definite: later writes to the table do not clear it.
! SELECT * FROM albums
contains:upstream column label was dropped

# Changing a column's type errors that table too.
$ spanner-ddl name=spanner
ALTER TABLE Retyped ALTER COLUMN payload BYTES(MAX)

$ spanner-execute name=spanner
INSERT INTO Retyped (id, payload) VALUES (2, b'bytes')
UPDATE Other SET v = 4 WHERE id = 1

! SELECT * FROM retyped
contains:column payload changed type

> SELECT * FROM other
1 4

# Adding the table again picks up its current shape with a new snapshot.
> CREATE TABLE albums_v2 FROM SOURCE spanner_src (REFERENCE "Albums")

> SELECT * FROM albums_v2
1 "first again"
2 second
3 third

> SELECT name FROM mz_columns WHERE id = (SELECT id FROM mz_tables WHERE name = 'albums_v2') ORDER BY position
album_id
title

$ spanner-execute name=spanner
INSERT INTO Albums (album_id, title) VALUES (4, 'fourth')

> SELECT count(*) FROM albums_v2
4

> DROP TABLE albums
> DROP TABLE retyped

> SELECT status FROM mz_internal.mz_source_statuses WHERE name = 'spanner_src'
running

> DROP SOURCE spanner_src CASCADE
