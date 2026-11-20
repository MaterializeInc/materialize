# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# PostgreSQL has no table or schema with an empty name. A sink that names
# one can never run, so creating it has to fail.

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

> CREATE TABLE empty_names_t (a int NOT NULL, b text)

! CREATE SINK empty_table_snk FROM empty_names_t INTO POSTGRES CONNECTION pgsink_conn (TABLE = '')
contains:TABLE

! CREATE SINK empty_schema_snk FROM empty_names_t INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = '', TABLE = 't')
contains:SCHEMA
