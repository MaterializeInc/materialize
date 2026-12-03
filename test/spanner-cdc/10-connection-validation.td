# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Connection options, connection validation and the connector gate.

$ spanner-connect name=spanner project=test-project instance=test-instance database=test-db recreate=true

$ spanner-ddl name=spanner
CREATE TABLE Singers (singer_id INT64 NOT NULL, name STRING(MAX)) PRIMARY KEY (singer_id)
CREATE CHANGE STREAM mz_stream FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')

> CREATE SECRET spanner_creds AS '{"type": "service_account"}'

! CREATE CONNECTION c TO SPANNER (INSTANCE = 'test-instance', DATABASE = 'test-db', EMULATOR HOST = '${testdrive.spanner-emulator-host}')
contains:PROJECT

! CREATE CONNECTION c TO SPANNER (PROJECT = 'test-project', DATABASE = 'test-db', EMULATOR HOST = '${testdrive.spanner-emulator-host}')
contains:INSTANCE

! CREATE CONNECTION c TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', EMULATOR HOST = '${testdrive.spanner-emulator-host}')
contains:DATABASE

! CREATE CONNECTION c TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', DATABASE = 'test-db', EMULATOR HOST = '${testdrive.spanner-emulator-host}', REGION = 'us-east1')
contains:REGION

! CREATE CONNECTION c TO SPANNER (PROJECT = 'test-project', PROJECT = 'other-project', INSTANCE = 'test-instance', DATABASE = 'test-db', EMULATOR HOST = '${testdrive.spanner-emulator-host}')
contains:PROJECT

# CREDENTIALS must reference a secret.
! CREATE CONNECTION c TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', DATABASE = 'test-db', CREDENTIALS = '{"type": "service_account"}')
contains:CREDENTIALS

# Exactly one of CREDENTIALS and EMULATOR HOST.
! CREATE CONNECTION c TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', DATABASE = 'test-db', CREDENTIALS = SECRET spanner_creds, EMULATOR HOST = '${testdrive.spanner-emulator-host}')
regex:CREDENTIALS.*EMULATOR HOST|EMULATOR HOST.*CREDENTIALS

! CREATE CONNECTION c TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', DATABASE = 'test-db')
regex:CREDENTIALS.*EMULATOR HOST|EMULATOR HOST.*CREDENTIALS

! CREATE CONNECTION c TO NOSUCHCONNECTOR (PROJECT = 'test-project')
contains:nosuchconnector

# Validation reaches the database.
! CREATE CONNECTION c TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', DATABASE = 'no-such-db', EMULATOR HOST = '${testdrive.spanner-emulator-host}')
contains:no-such-db

> CREATE CONNECTION unvalidated TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', DATABASE = 'no-such-db', EMULATOR HOST = '${testdrive.spanner-emulator-host}') WITH (VALIDATE = false)

! VALIDATE CONNECTION unvalidated
contains:no-such-db

> DROP CONNECTION unvalidated

> CREATE CONNECTION spanner_conn TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', DATABASE = 'test-db', EMULATOR HOST = '${testdrive.spanner-emulator-host}')

> VALIDATE CONNECTION spanner_conn

> SELECT name, type FROM mz_connections WHERE name = 'spanner_conn'
spanner_conn spanner

# The stored statement keeps the multi-word option name. The restart workflows
# check that it re-plans at boot.
> SELECT create_sql LIKE '%EMULATOR HOST = ''${testdrive.spanner-emulator-host}''%' FROM mz_connections WHERE name = 'spanner_conn'
true

# Turning the connector off blocks new connections and sources.

$ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
ALTER SYSTEM SET enabled_source_connectors = ''

! CREATE CONNECTION c TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', DATABASE = 'test-db', EMULATOR HOST = '${testdrive.spanner-emulator-host}')
contains:spanner

! CREATE SOURCE spanner_src FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'mz_stream')
contains:spanner

$ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
ALTER SYSTEM SET enabled_source_connectors = 'spanner'

> CREATE SOURCE spanner_src FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'mz_stream')

> CREATE TABLE singers FROM SOURCE spanner_src (REFERENCE "Singers")

$ spanner-execute name=spanner
INSERT INTO Singers (singer_id, name) VALUES (1, 'one')

> SELECT * FROM singers
1 one

# A connection in use cannot be dropped without CASCADE.
! DROP CONNECTION spanner_conn
contains:depended upon by source "spanner_src"

> DROP CONNECTION spanner_conn CASCADE

> SELECT count(*) FROM mz_sources WHERE name = 'spanner_src'
0
