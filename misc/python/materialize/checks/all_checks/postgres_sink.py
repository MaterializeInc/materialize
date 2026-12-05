# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.
from materialize.checks.actions import Testdrive
from materialize.checks.checks import Check, externally_idempotent
from materialize.checks.executors import Executor
from materialize.mz_version import MzVersion

PG_URL = "postgres://postgres:postgres@postgres"

FIRST_VERSION = MzVersion.parse_mz("v26.52.0-dev")

# The testdrive scripts below are written flush left, because testdrive reads
# an indented line as the continuation of the one before it.

SETUP = """
$ postgres-execute connection={pg_url}
DROP SCHEMA IF EXISTS {name} CASCADE;
CREATE SCHEMA {name};

> CREATE SECRET {name}_pass AS 'postgres'

> CREATE CONNECTION {name}_conn TO POSTGRES (
  HOST postgres,
  DATABASE postgres,
  USER postgres,
  PASSWORD SECRET {name}_pass
  )

> CREATE TABLE {name}_t (a int NOT NULL, b text)

> INSERT INTO {name}_t SELECT g, 'initial' FROM generate_series(1, 1000) AS g
"""

# The relation starts as 1,000 rows of 'initial'. The first phase turns 500
# of them into 'first' and deletes 100. The second adds 500 rows of 'second'
# and turns 100 of the 'first' rows into 'second'.
FIRST_CHANGES = [
    "> UPDATE {name}_t SET b = 'first' WHERE a <= 500",
    "> DELETE FROM {name}_t WHERE a > 900",
]
SECOND_CHANGES = [
    "> INSERT INTO {name}_t SELECT g, 'second' FROM generate_series(1001, 1500) AS g",
    "> UPDATE {name}_t SET b = 'second' WHERE a <= 100",
]

VALIDATE_TARGET = """
$ postgres-query connection={pg_url}
SELECT b, count(*) FROM {name}.{table} GROUP BY b
first 400
initial 400
second 600
"""

CREATE_SINK = """
> CREATE SINK {name}_snk{number}
  FROM {name}_rel
  INTO POSTGRES CONNECTION {name}_conn (SCHEMA = '{name}', TABLE = 'snk{number}')
  {key}
"""


class PostgresSinkBase:
    """A relation sunk to PostgreSQL by a sink created before the event, one
    created between the two halves of it, and one created after.

    `name` keeps the objects of each check apart, in Materialize and in
    PostgreSQL. `relation` defines `{name}_rel` over the table
    `{name}_t (a int NOT NULL, b text)`, and `key` is the sinks' KEY clause.
    """

    base_version: MzVersion
    name: str
    relation: str
    key: str

    def _can_run(self, e: Executor) -> bool:
        return self.base_version >= FIRST_VERSION

    def _create_sink(self, number: int) -> str:
        return CREATE_SINK.format(name=self.name, number=number, key=self.key)

    def initialize(self) -> Testdrive:
        return Testdrive(
            SETUP.format(pg_url=PG_URL, name=self.name)
            + f"\n{self.relation.format(name=self.name)}\n"
            + self._create_sink(1)
        )

    def manipulate(self) -> list[Testdrive]:
        return [
            Testdrive(
                "\n\n".join(change.format(name=self.name) for change in changes)
                + "\n"
                + self._create_sink(number)
            )
            for changes, number in [(FIRST_CHANGES, 2), (SECOND_CHANGES, 3)]
        ]

    def validate(self) -> Testdrive:
        targets = "".join(
            VALIDATE_TARGET.format(pg_url=PG_URL, name=self.name, table=f"snk{number}")
            for number in [1, 2, 3]
        )
        return Testdrive(targets + f"""
> SELECT name, status FROM mz_internal.mz_sink_statuses WHERE name LIKE '{self.name}_snk%'
{self.name}_snk1 running
{self.name}_snk2 running
{self.name}_snk3 running
""")


@externally_idempotent(False)
class PostgresSinkKeyed(PostgresSinkBase, Check):
    """The target has a primary key, and every change is an insert, an update
    or a delete of one row."""

    name = "pg_sink_keyed"
    relation = "> CREATE MATERIALIZED VIEW {name}_rel AS SELECT a, b FROM {name}_t"
    key = "KEY (a) NOT ENFORCED"


@externally_idempotent(False)
class PostgresSinkKeyless(PostgresSinkBase, Check):
    """The relation is rows over three values, so nearly every row is a copy
    of others. A window applied twice would change the counts."""

    name = "pg_sink_keyless"
    relation = "> CREATE MATERIALIZED VIEW {name}_rel AS SELECT b FROM {name}_t"
    key = ""


@externally_idempotent(False)
class AlterPostgresSink(Check):
    """A sink that is pointed at another relation in each manipulation phase,
    so that across the event its version in the progress table is ahead of
    the version it was created with."""

    name = "pg_sink_alter"

    def _can_run(self, e: Executor) -> bool:
        return self.base_version >= FIRST_VERSION

    def initialize(self) -> Testdrive:
        return Testdrive(SETUP.format(pg_url=PG_URL, name=self.name) + f"""
> CREATE MATERIALIZED VIEW {self.name}_mv1 AS SELECT a, b FROM {self.name}_t

> CREATE MATERIALIZED VIEW {self.name}_mv2 AS SELECT a, b FROM {self.name}_t

> CREATE SINK {self.name}_snk
  FROM {self.name}_mv1
  INTO POSTGRES CONNECTION {self.name}_conn (SCHEMA = '{self.name}', TABLE = 'target')
  KEY (a) NOT ENFORCED

$ postgres-query connection={PG_URL}
SELECT count(*) FROM {self.name}.target
1000
""")

    def manipulate(self) -> list[Testdrive]:
        phases = [(FIRST_CHANGES, "mv2"), (SECOND_CHANGES, "mv1")]
        return [
            Testdrive(
                "\n\n".join(
                    [
                        changes[0].format(name=self.name),
                        f"> ALTER SINK {self.name}_snk SET FROM {self.name}_{relation}",
                        changes[1].format(name=self.name),
                    ]
                )
                + "\n"
            )
            for changes, relation in phases
        ]

    def validate(self) -> Testdrive:
        return Testdrive(
            VALIDATE_TARGET.format(pg_url=PG_URL, name=self.name, table="target")
            + f"""
$ postgres-query connection={PG_URL}
SELECT sink_version FROM materialize.sink_progress WHERE sink_schema = '{self.name}'
2

> SELECT status FROM mz_internal.mz_sink_statuses WHERE name = '{self.name}_snk'
running
""")
