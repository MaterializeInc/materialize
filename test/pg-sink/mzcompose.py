# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""
Functional and failure tests for Postgres sinks against a Postgres container.

The `testdrive` workflow runs the `.td` files. Every other workflow breaks
something while a sink is writing: Materialize, a cluster process, PostgreSQL,
or the network between them. Each of those feeds one table to a sink with a
key and a sink without one, and ends by comparing both target tables with the
table. A window applied twice shows up as extra rows in the keyless target,
and a window lost shows up in both.
"""

import glob
import json
from textwrap import dedent

from materialize import MZ_ROOT, buildkite
from materialize.mzcompose.composition import Composition, WorkflowArgumentParser
from materialize.mzcompose.services.materialized import Materialized
from materialize.mzcompose.services.postgres import Postgres
from materialize.mzcompose.services.testdrive import Testdrive
from materialize.mzcompose.services.toxiproxy import Toxiproxy

PG_URL = "postgres://postgres:postgres@postgres"

SERVICES = [
    Postgres(),
    Toxiproxy(),
    Materialized(),
    Testdrive(),
]

# One line per relation: its row count, the sum of its keys, and a hash of
# its contents in key order.
FINGERPRINT = (
    "count(*)::text || ' ' || coalesce(sum(a), 0)::text || ' ' || "
    "coalesce(md5(string_agg(a::text || ':' || b, ',' ORDER BY a)), '')"
)

TOXIPROXY_URL = "http://toxiproxy:8474/proxies"


def create_postgres(pg_version: str | None) -> Postgres:
    if pg_version is None:
        return Postgres()
    return Postgres(image=f"postgres:{pg_version}")


def start(c: Composition, *services: str) -> None:
    """Brings up fresh instances of `services`, with no state from earlier
    workflows."""
    c.down(destroy_volumes=True)
    c.up(*services)


def td(c: Composition, script: str) -> None:
    """Runs a testdrive script against the state earlier scripts left."""
    c.testdrive(dedent(script), args=["--no-reset"])


def setup(
    c: Composition,
    rows: int,
    host: str = "postgres",
    schema: str = "pgsink_wf",
    keep_progress: bool = False,
) -> None:
    """Creates a table of `rows` rows and sinks it into `schema` twice, with
    a key and without one.

    `keep_progress` leaves `materialize.sink_progress` as an earlier
    environment left it.
    """
    drop_progress = (
        "" if keep_progress else "DROP SCHEMA IF EXISTS materialize CASCADE;"
    )
    td(
        c,
        f"""
        $ postgres-execute connection={PG_URL}
        DROP SCHEMA IF EXISTS {schema} CASCADE;
        {drop_progress}
        CREATE SCHEMA {schema};

        > CREATE SECRET pgsink_pass AS 'postgres'

        > CREATE CONNECTION pgsink_conn TO POSTGRES (
            HOST {host},
            DATABASE postgres,
            USER postgres,
            PASSWORD SECRET pgsink_pass
          )

        > CREATE TABLE wf_t (a int NOT NULL, b text NOT NULL)

        > INSERT INTO wf_t SELECT g, 'row ' || g FROM generate_series(1, {rows}) AS g

        > CREATE SINK wf_keyed_snk
          FROM wf_t
          INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = '{schema}', TABLE = 'keyed')
          KEY (a) NOT ENFORCED

        > CREATE SINK wf_keyless_snk
          FROM wf_t
          INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = '{schema}', TABLE = 'keyless')
        """,
    )


def churn(c: Composition, generation: int) -> None:
    """Inserts, updates and deletes a few hundred rows each, as separate
    statements. `generation` keeps the rows of one call apart from the rows
    of every other."""
    base = 1_000_000 * generation
    for statement in [
        f"INSERT INTO wf_t SELECT g, 'generation {generation}' FROM generate_series({base} + 1, {base} + 600) AS g",
        f"UPDATE wf_t SET b = b || ', updated' WHERE a BETWEEN {base} + 1 AND {base} + 300",
        f"DELETE FROM wf_t WHERE a BETWEEN {base} + 200 AND {base} + 400",
        f"UPDATE wf_t SET b = 'touched by {generation}' WHERE a BETWEEN 1 AND 200",
    ]:
        # A connection kept from before a restart would be dead.
        c.sql(statement, reuse_connection=False, print_statement=False)


def verify(c: Composition, schema: str = "pgsink_wf") -> None:
    """Checks that both targets hold exactly the table's rows and that both
    sinks are running."""
    td(
        c,
        f"""
        $ set-sql-timeout duration=300s

        $ set-from-sql var=fingerprint
        SELECT {FINGERPRINT} FROM wf_t

        $ postgres-query connection={PG_URL}
        SELECT 'keyed', {FINGERPRINT} FROM {schema}.keyed
        keyed ${{fingerprint}}

        $ postgres-query connection={PG_URL}
        SELECT 'keyless', {FINGERPRINT} FROM {schema}.keyless
        keyless ${{fingerprint}}

        > SELECT name, status FROM mz_internal.mz_sink_statuses WHERE name LIKE 'wf_%'
        wf_keyed_snk running
        wf_keyless_snk running
        """,
    )


def await_stall(c: Composition) -> None:
    """Waits until both sinks have halted since the last call, and forgets
    those halts."""
    td(
        c,
        """
        $ set-sql-timeout duration=300s

        > SELECT s.name, count(*) > 0
          FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id
          WHERE s.name LIKE 'wf_%' AND h.status = 'stalled'
            AND h.occurred_at > (SELECT coalesce(max(seen), '1970-01-01') FROM wf_stalls_seen)
          GROUP BY s.name
        wf_keyed_snk true
        wf_keyless_snk true

        > INSERT INTO wf_stalls_seen SELECT now()
        """,
    )


def kill_clusterd(c: Composition) -> None:
    """Kills every cluster process. Materialize starts them again."""
    c.exec("materialized", "bash", "-c", "pkill -9 clusterd", check=False)


def toxiproxy(c: Composition, method: str, path: str, body: dict | None = None) -> None:
    """Sends a request to the Toxiproxy API, relative to its list of
    proxies."""
    # Written flush left: testdrive reads an indented line as the
    # continuation of the one before it.
    request = f"$ http-request method={method} url={TOXIPROXY_URL}{path} content-type=application/json\n"
    if body is not None:
        request += json.dumps(body) + "\n"
    c.testdrive(request, args=["--no-reset"])


def proxy(enabled: bool) -> dict:
    return {
        "name": "postgres",
        "listen": "0.0.0.0:5432",
        "upstream": "postgres:5432",
        "enabled": enabled,
    }


def workflow_default(c: Composition, parser: WorkflowArgumentParser) -> None:
    def process(name: str) -> None:
        if name == "default":
            return
        with c.test_case(name):
            c.workflow(name, *parser.args)

    c.test_parts(buildkite.shard_list(list(c.workflows), lambda w: w), process)


def workflow_testdrive(c: Composition, parser: WorkflowArgumentParser) -> None:
    """Runs the testdrive files, optionally against another PostgreSQL
    version."""
    parser.add_argument(
        "--pg-version",
        type=str,
        help="the tag of the postgres image to sink into, instead of the default image",
    )
    parser.add_argument(
        "filter",
        nargs="*",
        default=["*.td"],
        help="limit to only the files matching filter",
    )
    args = parser.parse_args()

    files = sorted(
        {
            file
            for filter in args.filter
            for file in glob.glob(filter, root_dir=MZ_ROOT / "test" / "pg-sink")
        }
    )

    with c.override(create_postgres(args.pg_version)):
        start(c, "postgres", "materialized")
        c.test_parts(files, lambda file: c.run_testdrive_files(file))


def workflow_restart_materialized(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """Materialize is killed while the snapshot is being written, and then
    repeatedly while changes are on their way."""
    start(c, "postgres", "materialized")
    setup(c, rows=300_000)
    c.kill("materialized")
    c.up("materialized")
    verify(c)

    for generation in range(1, 4):
        churn(c, generation)
        c.kill("materialized")
        c.up("materialized")
        churn(c, generation + 10)
    verify(c)

    # Each restart claimed the progress rows anew.
    td(
        c,
        f"""
        $ postgres-query connection={PG_URL}
        SELECT sink_table, epoch > 4 FROM materialize.sink_progress
        keyed true
        keyless true
        """,
    )


def workflow_kill_clusterd(c: Composition, parser: WorkflowArgumentParser) -> None:
    """The cluster processes running the sinks are killed, with Materialize
    itself staying up, while the snapshot is being written and then
    repeatedly while changes are on their way."""
    # Materialize would otherwise take a cluster process dying as its own
    # failure and exit.
    with c.override(Materialized(propagate_crashes=False)):
        start(c, "postgres", "materialized")
        setup(c, rows=300_000)
        kill_clusterd(c)
        verify(c)

        for generation in range(1, 6):
            churn(c, generation)
            kill_clusterd(c)
            churn(c, generation + 10)
        verify(c)


def workflow_restart_postgres(c: Composition, parser: WorkflowArgumentParser) -> None:
    """PostgreSQL is killed and started again, and then frozen and thawed,
    while Materialize keeps taking changes."""
    start(c, "postgres", "materialized")
    setup(c, rows=20_000)
    c.sql("CREATE TABLE wf_stalls_seen (seen timestamptz)")
    verify(c)

    c.kill("postgres")
    churn(c, 1)
    await_stall(c)
    churn(c, 2)
    c.up("postgres")
    verify(c)

    # A frozen server keeps its connections open and answers nothing.
    c.kill("postgres", signal="SIGSTOP", wait=False)
    churn(c, 3)
    c.sleep(10)
    c.kill("postgres", signal="SIGCONT", wait=False)
    churn(c, 4)
    verify(c)


def workflow_network(c: Composition, parser: WorkflowArgumentParser) -> None:
    """The connection to PostgreSQL goes through a proxy that drops it, cuts
    it off in the middle of a large window, and swallows what is sent."""
    start(c, "postgres", "toxiproxy", "materialized")
    toxiproxy(c, "POST", "", proxy(enabled=True))
    setup(c, rows=20_000, host="toxiproxy")
    c.sql("CREATE TABLE wf_stalls_seen (seen timestamptz)")
    verify(c)

    # The proxy refuses and drops every connection.
    toxiproxy(c, "POST", "/postgres", proxy(enabled=False))
    churn(c, 1)
    await_stall(c)
    churn(c, 2)
    toxiproxy(c, "POST", "/postgres", proxy(enabled=True))
    verify(c)

    # The proxy closes each connection after 200 kB sent to PostgreSQL. The
    # insert below is a window of several megabytes, so every attempt at it
    # is cut off inside its COPY, until the limit is lifted.
    toxiproxy(
        c,
        "POST",
        "/postgres/toxics",
        {
            "name": "cut",
            "type": "limit_data",
            "stream": "upstream",
            "attributes": {"bytes": 200_000},
        },
    )
    c.sql(
        "INSERT INTO wf_t SELECT g, repeat('x', 100) FROM generate_series(5000001, 5100000) AS g",
        reuse_connection=False,
    )
    await_stall(c)
    toxiproxy(c, "DELETE", "/postgres/toxics/cut")
    verify(c)

    # The proxy keeps connections open and passes nothing on.
    toxiproxy(
        c,
        "POST",
        "/postgres/toxics",
        {"name": "silence", "type": "timeout", "attributes": {"timeout": 0}},
    )
    churn(c, 3)
    c.sleep(10)
    toxiproxy(c, "DELETE", "/postgres/toxics/silence")
    churn(c, 4)
    verify(c)


def workflow_crash_around_commit(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """The sink is killed just before its window commits in PostgreSQL, and
    just after, before Materialize has recorded the progress.

    A failpoint holds the sink at each of the two points for long enough to
    kill it there.
    """
    change = "INSERT INTO wf_t VALUES ({a}, 'at the commit')"

    # Before the commit: the window is applied and its transaction is open.
    # Killing the sink loses the window, and the restart has to apply it.
    # The two sinks reach the failpoint at different moments, so the kill
    # waits for one of them to be held there with the change not yet visible
    # from both.
    with c.override(
        Materialized(
            propagate_crashes=False,
            environment_extra=["FAILPOINTS=pg_sink_before_commit=sleep(8000)"],
        )
    ):
        start(c, "postgres", "materialized")
        setup(c, rows=1_000)
        verify(c)
        for a in range(2_000_001, 2_000_004):
            c.sql(change.format(a=a), reuse_connection=False)
            td(
                c,
                f"""
                $ set-sql-timeout duration=300s

                $ postgres-query connection={PG_URL}
                SELECT count(*) > 0 FROM pg_stat_activity WHERE application_name = 'materialize' AND state = 'idle in transaction' AND now() - xact_start > interval '3 seconds'
                true

                $ postgres-query connection={PG_URL}
                SELECT count(*) < 2 FROM (SELECT 1 FROM pgsink_wf.keyed WHERE a = {a} UNION ALL SELECT 1 FROM pgsink_wf.keyless WHERE a = {a}) AS arrived
                true
                """,
            )
            kill_clusterd(c)
            verify(c)

    # After the commit: the window is durable in PostgreSQL and the progress
    # shard does not know. The restart has to take the progress row's word
    # and not apply the window again. The kill follows the change becoming
    # visible from one of the sinks, which is then held at the failpoint.
    with c.override(
        Materialized(
            propagate_crashes=False,
            environment_extra=["FAILPOINTS=pg_sink_after_commit=sleep(8000)"],
        )
    ):
        start(c, "postgres", "materialized")
        setup(c, rows=1_000)
        verify(c)
        for a in range(3_000_001, 3_000_004):
            c.sql(change.format(a=a), reuse_connection=False)
            td(
                c,
                f"""
                $ set-sql-timeout duration=300s

                $ postgres-query connection={PG_URL}
                SELECT count(*) > 0 FROM (SELECT 1 FROM pgsink_wf.keyed WHERE a = {a} UNION ALL SELECT 1 FROM pgsink_wf.keyless WHERE a = {a}) AS arrived
                true
                """,
            )
            kill_clusterd(c)
            verify(c)


def workflow_stale_progress_row(c: Composition, parser: WorkflowArgumentParser) -> None:
    """A new environment sinks into a database that an earlier environment
    left its progress rows in.

    Sink ids count up from the same start in every environment, so the new
    sinks have the ids of the old ones, and find progress rows under them
    that are not theirs. They have to write their snapshot all the same, and
    must not take a frontier from those rows as their own progress.
    """
    start(c, "postgres", "materialized")
    setup(c, rows=1_000)
    verify(c)
    old_ids = c.sql_query(
        "SELECT id FROM mz_sinks WHERE name LIKE 'wf_%' ORDER BY name"
    )

    c.kill("materialized")
    c.rm("materialized")
    c.rm_volumes("mzdata")
    c.up("materialized")

    setup(c, rows=500, schema="pgsink_wf_second", keep_progress=True)
    new_ids = c.sql_query(
        "SELECT id FROM mz_sinks WHERE name LIKE 'wf_%' ORDER BY name"
    )
    assert (
        old_ids == new_ids
    ), f"the new environment did not reuse the sink ids, so this tested nothing: {old_ids} then {new_ids}"

    # Once each sink has either written its snapshot or halted, Materialize
    # has to come back from a restart, and the targets have to hold the new
    # table's rows.
    td(
        c,
        """
        $ set-sql-timeout duration=300s

        > SELECT count(*)
          FROM mz_sinks s
          WHERE s.name LIKE 'wf_%'
            AND (
              EXISTS (SELECT 1 FROM mz_internal.mz_sink_statistics st WHERE st.id = s.id AND st.messages_committed > 0)
              OR EXISTS (SELECT 1 FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = s.id AND h.status = 'stalled')
            )
        2
        """,
    )
    c.kill("materialized")
    c.up("materialized")
    verify(c, schema="pgsink_wf_second")
