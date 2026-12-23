# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.


# An upstream transaction holds an intent exclusive lock on `t_paused`, which
# blocks the shared lock that its snapshot takes. The UPDATE matches no row. An
# uncommitted row would instead block the row count that precedes the lock.

$ sql-server-connect name=sql-server
server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID=${arg.default-sql-server-user};Password=${arg.default-sql-server-password};Database=test

$ sql-server-connect name=writer
server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID=${arg.default-sql-server-user};Password=${arg.default-sql-server-password};Database=test

$ sql-server-execute name=writer
BEGIN TRANSACTION;
UPDATE t_paused SET f1 = f1 WHERE f1 = -1;

> BEGIN
> CREATE TABLE t_alongside FROM SOURCE mz_source (REFERENCE dbo.t_alongside);
> CREATE TABLE t_paused FROM SOURCE mz_source (REFERENCE dbo.t_paused);
> COMMIT

# The other new table completes its snapshot while the lock request waits.
> SELECT * FROM t_alongside
10
20

# Its upstream writers are not blocked. A locked table fails the insert after
# one second.
$ sql-server-execute name=sql-server
SET LOCK_TIMEOUT 1000;
INSERT INTO t_alongside VALUES (30);
INSERT INTO t_before VALUES (2);
SET LOCK_TIMEOUT -1;

# Both the new and the hydrated table replicate.
> SELECT * FROM t_alongside
10
20
30

> SELECT * FROM t_before
1
2

# The snapshot of `t_paused` still waits, so everything above ran during the
# wait.
> SELECT s.name, bool_and(u.snapshot_committed)
  FROM mz_internal.mz_source_statuses s
  JOIN mz_internal.mz_source_statistics u ON s.id = u.id
  WHERE s.name = 't_paused'
  GROUP BY s.name
t_paused false

$ sql-server-execute name=writer
INSERT INTO t_paused VALUES (300);
COMMIT TRANSACTION;

> SELECT * FROM t_paused
100
200
300

$ sql-server-execute name=sql-server
INSERT INTO t_paused VALUES (400);

> SELECT * FROM t_paused
100
200
300
400
