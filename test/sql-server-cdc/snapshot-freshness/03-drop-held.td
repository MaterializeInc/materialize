# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# The failpoint still holds `t_paused`'s snapshot read, and CDC for the table
# is staged behind it. This phase drops the table in that state and asserts
# that the other tables of the source keep ingesting, and that the table can
# be added again.

$ sql-server-connect name=sql-server
server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID=${arg.default-sql-server-user};Password=${arg.default-sql-server-password};Database=test

> DROP TABLE t_paused

$ sql-server-execute name=sql-server
INSERT INTO t_before VALUES (3);
INSERT INTO t_alongside VALUES (40);

> SELECT * FROM t_before
1
2
3

> SELECT * FROM t_alongside
10
20
30
40

# The failpoint is still active, so the snapshot of the new `t_paused` is held
# as well. Its initial LSN is past row 300, so that row reaches it through the
# snapshot. Row 301 is what gets staged as CDC for the new table.
> CREATE TABLE t_paused FROM SOURCE mz_source (REFERENCE dbo.t_paused);

$ sql-server-execute name=sql-server
INSERT INTO t_paused VALUES (301);
INSERT INTO t_before VALUES (4);

> SELECT * FROM t_before
1
2
3
4

# The verify phase restarts the storage cluster in this state, with CDC staged
# behind an uncommitted snapshot.
> SELECT s.name, bool_and(u.snapshot_committed), sum(u.updates_staged) > 0
  FROM mz_internal.mz_source_statuses s
  JOIN mz_internal.mz_source_statistics u ON s.id = u.id
  WHERE s.name = 't_paused'
  GROUP BY s.name
t_paused false true
