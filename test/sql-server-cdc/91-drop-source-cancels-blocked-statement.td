# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Regression test: dropping a source closes its upstream connections.
#
# A snapshot statement blocked behind an open upstream transaction previously
# kept running after the source was dropped, because the task driving the
# connection outlived the client and finished the statement first.

$ sql-server-connect name=blocker
server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID=${arg.default-sql-server-user};Password=${arg.default-sql-server-password};Database=test

$ sql-server-connect name=observer
server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID=${arg.default-sql-server-user};Password=${arg.default-sql-server-password};Database=test

$ sql-server-execute name=blocker
CREATE TABLE t_blocked (a INT);
EXEC sys.sp_cdc_enable_table @source_schema = 'dbo', @source_name = 't_blocked', @role_name = 'SA', @supports_net_changes = 0;
INSERT INTO t_blocked VALUES (1);

> CREATE SECRET IF NOT EXISTS sql_server_pass AS '${arg.default-sql-server-password}'

> CREATE CONNECTION blocked_connection TO SQL SERVER (
    HOST 'sql-server',
    PORT 1433,
    DATABASE test,
    USER '${arg.default-sql-server-user}',
    PASSWORD = SECRET sql_server_pass
  );

> CREATE SOURCE blocked_source
  FROM SQL SERVER CONNECTION blocked_connection;

$ sql-server-set-from-sql name=blocker var=blocker-spid
SELECT CAST(@@SPID AS NVARCHAR(128));

# The uncommitted row blocks every statement of the snapshot that reads the table.
$ sql-server-execute name=blocker split-lines=false
BEGIN TRANSACTION;
INSERT INTO t_blocked VALUES (2);

> CREATE TABLE t_blocked FROM SOURCE blocked_source (REFERENCE dbo.t_blocked);

$ sql-server-execute name=observer split-lines=false
DECLARE @attempts INT = 0;
WHILE NOT EXISTS (SELECT 1 FROM sys.dm_exec_requests WHERE blocking_session_id = ${blocker-spid})
BEGIN
    IF @attempts >= 120
        THROW 50001, 'the snapshot never blocked behind the open transaction', 1;
    SET @attempts += 1;
    WAITFOR DELAY '00:00:01';
END;

> DROP SOURCE blocked_source CASCADE;

# The blocker's transaction stays open, so the blocked statement can end only by
# its session being closed.
$ sql-server-execute name=observer split-lines=false
DECLARE @attempts INT = 0;
WHILE EXISTS (SELECT 1 FROM sys.dm_exec_requests WHERE blocking_session_id = ${blocker-spid})
BEGIN
    IF @attempts >= 60
        THROW 50002, 'a statement of the dropped source is still blocked upstream', 1;
    SET @attempts += 1;
    WAITFOR DELAY '00:00:01';
END;

$ sql-server-execute name=blocker
ROLLBACK TRANSACTION;
