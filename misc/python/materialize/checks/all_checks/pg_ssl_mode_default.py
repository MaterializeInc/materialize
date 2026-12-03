# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.
from textwrap import dedent

from materialize.checks.actions import Testdrive
from materialize.checks.checks import Check, externally_idempotent


@externally_idempotent(False)
class PgSslModeDefault(Check):
    """A Postgres connection created without SSL MODE before the default became
    `require` keeps connecting in plaintext after an upgrade.

    The `hostnossl` user is rejected by pg_hba.conf over TLS, so ingestion only
    keeps working if the connection stays plaintext."""

    def initialize(self) -> Testdrive:
        return Testdrive(dedent("""
                $ postgres-execute connection=postgres://postgres:postgres@postgres
                CREATE USER hostnossl LOGIN SUPERUSER;
                CREATE TABLE pg_ssl_mode_default_table (f1 INTEGER);
                ALTER TABLE pg_ssl_mode_default_table REPLICA IDENTITY FULL;
                INSERT INTO pg_ssl_mode_default_table VALUES (1);
                CREATE PUBLICATION pg_ssl_mode_default_pub FOR TABLE pg_ssl_mode_default_table;

                >[version<2605400] CREATE CONNECTION pg_ssl_mode_default_conn TO POSTGRES (
                  HOST 'postgres',
                  DATABASE postgres,
                  USER hostnossl
                  )

                >[version>=2605400] CREATE CONNECTION pg_ssl_mode_default_conn TO POSTGRES (
                  HOST 'postgres',
                  DATABASE postgres,
                  USER hostnossl,
                  SSL MODE 'disable'
                  )

                > CREATE SOURCE pg_ssl_mode_default_source
                  FROM POSTGRES CONNECTION pg_ssl_mode_default_conn
                  (PUBLICATION 'pg_ssl_mode_default_pub');

                > CREATE TABLE pg_ssl_mode_default_tbl
                  FROM SOURCE pg_ssl_mode_default_source
                  (REFERENCE pg_ssl_mode_default_table);
                """))

    def manipulate(self) -> list[Testdrive]:
        return [
            Testdrive(dedent(s))
            for s in [
                """
                $ postgres-execute connection=postgres://postgres:postgres@postgres
                INSERT INTO pg_ssl_mode_default_table VALUES (2);
                """,
                """
                $ postgres-execute connection=postgres://postgres:postgres@postgres
                INSERT INTO pg_ssl_mode_default_table VALUES (3);
                """,
            ]
        ]

    def validate(self) -> Testdrive:
        return Testdrive(dedent("""
                > SELECT * FROM pg_ssl_mode_default_tbl;
                1
                2
                3

                >[version>=2605400] SELECT create_sql LIKE '%SSL MODE = ''disable''%'
                  FROM (SHOW CREATE CONNECTION pg_ssl_mode_default_conn);
                true
                """))
