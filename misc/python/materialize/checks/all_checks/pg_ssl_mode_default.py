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
    `require` is pinned to `SSL MODE 'disable'` by the upgrade and keeps
    ingesting."""

    def initialize(self) -> Testdrive:
        return Testdrive(dedent("""
                $ postgres-execute connection=postgres://postgres:postgres@postgres
                CREATE USER ssl_mode_default_user WITH SUPERUSER PASSWORD 'postgres';
                CREATE TABLE ssl_mode_default_table (f1 INTEGER);
                ALTER TABLE ssl_mode_default_table REPLICA IDENTITY FULL;
                INSERT INTO ssl_mode_default_table VALUES (1);
                CREATE PUBLICATION ssl_mode_default_pub FOR TABLE ssl_mode_default_table;

                > CREATE SECRET ssl_mode_default_pass AS 'postgres';

                >[version<2605400] CREATE CONNECTION ssl_mode_default_conn TO POSTGRES (
                  HOST 'postgres',
                  DATABASE postgres,
                  USER ssl_mode_default_user,
                  PASSWORD SECRET ssl_mode_default_pass
                  )

                >[version>=2605400] CREATE CONNECTION ssl_mode_default_conn TO POSTGRES (
                  HOST 'postgres',
                  DATABASE postgres,
                  USER ssl_mode_default_user,
                  PASSWORD SECRET ssl_mode_default_pass,
                  SSL MODE 'disable'
                  )

                > CREATE SOURCE ssl_mode_default_source
                  FROM POSTGRES CONNECTION ssl_mode_default_conn
                  (PUBLICATION 'ssl_mode_default_pub');

                > CREATE TABLE ssl_mode_default_tbl
                  FROM SOURCE ssl_mode_default_source
                  (REFERENCE ssl_mode_default_table);
                """))

    def manipulate(self) -> list[Testdrive]:
        return [
            Testdrive(dedent(s))
            for s in [
                """
                $ postgres-execute connection=postgres://postgres:postgres@postgres
                INSERT INTO ssl_mode_default_table VALUES (2);
                """,
                """
                $ postgres-execute connection=postgres://postgres:postgres@postgres
                INSERT INTO ssl_mode_default_table VALUES (3);
                """,
            ]
        ]

    def validate(self) -> Testdrive:
        return Testdrive(dedent("""
                > SELECT * FROM ssl_mode_default_tbl;
                1
                2
                3

                >[version>=2605400] SELECT create_sql LIKE '%SSL MODE = ''disable''%'
                  FROM (SHOW CREATE CONNECTION ssl_mode_default_conn);
                true
                """))
