# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# The `sql_server_snapshot_ready_pause=return(:30000)` failpoint is active on
# the storage cluster. Once the table below is added, every worker but the
# snapshot leader waits 30 seconds before it signals that it is ready. The
# leader must not lock the table during that wait.

$ sql-server-connect name=sql-server
server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID=${arg.default-sql-server-user};Password=${arg.default-sql-server-password};Database=test

> CREATE TABLE t_alongside FROM SOURCE mz_source (REFERENCE dbo.t_alongside);

# Nothing observable marks the moment the restarted dataflow reaches the hold.
# A leader that did not wait for the other workers would lock the table within
# this sleep.
$ sleep-is-probably-flaky-i-have-justified-my-need-with-a-comment duration="5s"

# A locked table fails the insert after one second.
$ sql-server-execute name=sql-server
SET LOCK_TIMEOUT 1000;
INSERT INTO t_alongside VALUES (30);
SET LOCK_TIMEOUT -1;

# The snapshot is still held, so the insert ran inside the hold.
> SELECT s.name, bool_and(u.snapshot_committed)
  FROM mz_internal.mz_source_statuses s
  JOIN mz_internal.mz_source_statistics u ON s.id = u.id
  WHERE s.name = 't_alongside'
  GROUP BY s.name
t_alongside false

> SELECT * FROM t_alongside
10
20
30
