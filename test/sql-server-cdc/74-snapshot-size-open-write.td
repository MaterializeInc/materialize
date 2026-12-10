# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

#
# Test that the snapshot size is reported while an upstream transaction holds an
# uncommitted row in the table. The snapshot's shared table lock still waits for
# the writer, so the rows are read only after the writer commits.
#
# A second transaction holds an uncommitted TRUNCATE of a table outside the
# source, which locks catalog rows that the size estimate must not wait on.
#

$ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
ALTER SYSTEM SET storage_statistics_collection_interval = 1000;
ALTER SYSTEM SET storage_statistics_interval = 2000;

$ sql-server-connect name=sql-server
server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID=${arg.default-sql-server-user};Password=${arg.default-sql-server-password};Database=test

$ sql-server-execute name=sql-server
CREATE TABLE t1 (id int);
CREATE TABLE t_unrelated (id int);
EXEC sys.sp_cdc_enable_table @source_schema = 'dbo', @source_name = 't1', @role_name = 'SA', @supports_net_changes = 0;
INSERT INTO t1 VALUES (1);
INSERT INTO t_unrelated VALUES (1);

$ sql-server-connect name=writer
server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID=${arg.default-sql-server-user};Password=${arg.default-sql-server-password};Database=test

$ sql-server-execute name=writer
BEGIN TRANSACTION;
INSERT INTO t1 VALUES (2);

$ sql-server-connect name=ddl
server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID=${arg.default-sql-server-user};Password=${arg.default-sql-server-password};Database=test

$ sql-server-execute name=ddl
BEGIN TRANSACTION;
TRUNCATE TABLE t_unrelated;

> CREATE SECRET IF NOT EXISTS sql_server_pass AS '${arg.default-sql-server-password}'

> CREATE CONNECTION sql_server_test_connection TO SQL SERVER (
    HOST 'sql-server',
    PORT 1433,
    DATABASE test,
    USER '${arg.default-sql-server-user}',
    PASSWORD = SECRET sql_server_pass
  );

> CREATE SOURCE open_write_source
  FROM SQL SERVER CONNECTION sql_server_test_connection;

> CREATE TABLE t1 FROM SOURCE open_write_source (REFERENCE dbo.t1);

# The source sets the snapshot size to 0 before it counts the rows.
> SELECT u.snapshot_records_known > 0
  FROM mz_tables t
  JOIN mz_internal.mz_source_statistics u ON t.id = u.id
  WHERE t.name = 't1';
true

$ sql-server-execute name=ddl
ROLLBACK TRANSACTION;

$ sql-server-execute name=writer
COMMIT TRANSACTION;

> SELECT * FROM t1;
1
2

> DROP SOURCE open_write_source CASCADE;

$ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
ALTER SYSTEM RESET storage_statistics_collection_interval;
ALTER SYSTEM RESET storage_statistics_interval;
