# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""
Functional tests which require separate clusterd containers (instead of the
usual clusterd included in the materialized container).
"""

import json
import random
import re
import socket
import struct
import time
from collections.abc import Callable, Collection
from contextlib import ExitStack
from copy import copy
from datetime import UTC, datetime, timedelta
from statistics import quantiles
from textwrap import dedent
from threading import Event, Thread
from uuid import uuid4

import psycopg
import requests
import websocket
from psycopg import Cursor, sql
from psycopg.errors import (
    DatabaseError,
    DivisionByZero,
    InternalError_,
    OperationalError,
    QueryCanceled,
)

from materialize import buildkite, ui
from materialize.mzcompose import cluster_replica_size_map, sanitizer_enabled
from materialize.mzcompose.composition import (
    Composition,
    Service,
    WorkflowArgumentParser,
)
from materialize.mzcompose.services.clusterd import Clusterd, native_catalog_options
from materialize.mzcompose.services.kafka import Kafka
from materialize.mzcompose.services.localstack import Localstack
from materialize.mzcompose.services.materialized import Materialized
from materialize.mzcompose.services.minio import Minio, minio_blob_uri
from materialize.mzcompose.services.mz import Mz
from materialize.mzcompose.services.persistcli import Persistcli
from materialize.mzcompose.services.postgres import Postgres
from materialize.mzcompose.services.redpanda import Redpanda
from materialize.mzcompose.services.schema_registry import SchemaRegistry
from materialize.mzcompose.services.testdrive import Testdrive
from materialize.mzcompose.services.toxiproxy import Toxiproxy
from materialize.util import PropagatingThread

SERVICES = [
    Kafka(),
    SchemaRegistry(),
    Localstack(),
    Clusterd(name="clusterd1", workers=2),
    Clusterd(name="clusterd2", workers=2),
    Clusterd(name="clusterd3", workers=2),
    Clusterd(name="clusterd4", workers=2),
    Mz(app_password=""),
    Minio(),
    Materialized(
        # We use mz_panic() in some test scenarios, so environmentd must stay up.
        propagate_crashes=False,
        external_metadata_store=True,
        additional_system_parameter_defaults={
            "unsafe_enable_unsafe_functions": "true",
            "unsafe_enable_unorchestrated_cluster_replicas": "true",
        },
        support_external_clusterd=True,
    ),
    Postgres(),
    Redpanda(),
    Toxiproxy(),
    Persistcli(),
    Testdrive(name="adapter-loss-testdrive"),
    Testdrive(
        volume_workdir="../testdrive:/workdir/testdrive",
        volumes_extra=[".:/workdir/smoke"],
        materialize_params={"cluster": "cluster1"},
    ),
]


def workflow_default(c: Composition, parser: WorkflowArgumentParser) -> None:
    parser.add_argument("--slow-only", action="store_true")
    args = parser.parse_args()

    slow_tests = [
        "crash-on-replica-expiration-index",
        "test-incident-70",
        "test-refresh-mv-restart",
        "test-slow-seqno-hold",
    ]

    def process(name: str) -> None:
        # incident-70, crash-on-replica-expiration-index, refresh-mv-restart
        # and slow-seqno-hold are slow, run in separate CI step
        # adapter-loss has its own native acceptance job and reclamation budget.
        # concurrent-connections is too flaky
        # TODO: Reenable test-memory-limiter when database-issues/9502 is fixed
        if name in (
            "default",
            "adapter-loss",
            "test-concurrent-connections",
            "test-memory-limiter",
        ):
            return

        if (args.slow_only and name not in slow_tests) or (
            not args.slow_only and name in slow_tests
        ):
            return

        # The profiling endpoints this exercises are backed by jemalloc, which
        # sanitizer builds drop, so there is nothing to fetch there.
        if name == "test-profile-fetch" and sanitizer_enabled():
            ui.warn(f"Skipping {name} under a sanitizer: build has no jemalloc")
            return

        # A failed workflow must not leave readers attached when the next one
        # changes metadata backends or initializes a new catalog history.
        try:
            with c.test_case(name):
                c.workflow(name)
        finally:
            c.down()

    files = buildkite.shard_list(list(c.workflows.keys()), lambda workflow: workflow)
    c.test_parts(files, process)


def workflow_test_smoke(c: Composition, parser: WorkflowArgumentParser) -> None:
    """Run testdrive in a variety of cluster configurations."""

    parser.add_argument(
        "glob",
        nargs="*",
        default=["smoke/*.td"],
        help="run against the specified files",
    )
    args = parser.parse_args()

    with ExitStack() as stack:
        c.up("kafka", "schema-registry", "localstack")
        c.up("materialized")

        # Make sure cluster1 is owned by the system so it doesn't get dropped
        # between testdrive runs.
        c.sql(
            """
            ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;

            CREATE CLUSTER cluster1 REPLICAS (
                replica1 (
                    STORAGECTL ADDRESSES ['clusterd1:2100', 'clusterd2:2100'],
                    STORAGE ADDRESSES ['clusterd1:2103', 'clusterd2:2103'],
                    COMPUTECTL ADDRESSES ['clusterd1:2101', 'clusterd2:2101'],
                    COMPUTE ADDRESSES ['clusterd1:2102', 'clusterd2:2102'],
                    WORKERS 2
                )
            );

            GRANT ALL ON CLUSTER cluster1 TO materialize;
            """,
            port=6877,
            user="mz_system",
        )

        catalog_options = native_catalog_options(c)
        [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
            FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
            WHERE c.name = 'cluster1' AND r.name = 'replica1'""")
        for name in ("clusterd1", "clusterd2"):
            stack.enter_context(
                c.override(
                    Clusterd(
                        name=name,
                        workers=2,
                        process_names=["clusterd1", "clusterd2"],
                        options=[
                            f"--catalog-cluster-id={cluster_id}",
                            f"--catalog-replica-id={replica_id}",
                            *catalog_options,
                        ],
                    )
                )
            )
        c.up("clusterd1", "clusterd2")
        c.run_testdrive_files(*args.glob)

        # Add a replica to that cluster and verify that tests still pass.
        c.sql(
            """
            ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;

            CREATE CLUSTER REPLICA cluster1.replica2
                STORAGECTL ADDRESSES ['clusterd3:2100', 'clusterd4:2100'],
                STORAGE ADDRESSES ['clusterd3:2103', 'clusterd4:2103'],
                COMPUTECTL ADDRESSES ['clusterd3:2101', 'clusterd4:2101'],
                COMPUTE ADDRESSES ['clusterd3:2102', 'clusterd4:2102'],
                WORKERS 2;
        """,
            port=6877,
            user="mz_system",
        )
        [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
            FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
            WHERE c.name = 'cluster1' AND r.name = 'replica2'""")
        for name in ("clusterd3", "clusterd4"):
            stack.enter_context(
                c.override(
                    Clusterd(
                        name=name,
                        workers=2,
                        process_names=["clusterd3", "clusterd4"],
                        options=[
                            f"--catalog-cluster-id={cluster_id}",
                            f"--catalog-replica-id={replica_id}",
                            *catalog_options,
                        ],
                    )
                )
            )
        c.up("clusterd3", "clusterd4")
        c.run_testdrive_files(*args.glob)

        # Kill one of the nodes in the first replica of the compute cluster and
        # verify that tests still pass.
        c.kill("clusterd1")
        c.run_testdrive_files(*args.glob)

        # Leave only replica 2 up and verify that tests still pass.
        c.sql("DROP CLUSTER REPLICA cluster1.replica1", port=6877, user="mz_system")
        c.run_testdrive_files(*args.glob)

        c.sql("DROP CLUSTER cluster1 CASCADE", port=6877, user="mz_system")


def workflow_test_github_3553(c: Composition) -> None:
    """Test that clients do not wait indefinitely for a crashed resource."""

    c.up("materialized")

    c.sql("""
        CREATE TABLE IF NOT EXISTS log_table (f1 TEXT);
        CREATE TABLE IF NOT EXISTS panic_table (f1 TEXT);
        INSERT INTO panic_table VALUES ('forced panic');
        """)

    start_time = time.time()
    try:
        c.sql("""
            SET statement_timeout = '1 s';
            -- Crash loop the cluster.
            INSERT INTO log_table SELECT mz_unsafe.mz_panic(f1) FROM panic_table;
            """)
    except QueryCanceled as e:
        # Ensure we received the correct error message
        assert "statement timeout" in str(e)
        # Ensure the statement_timeout setting is ~honored
        elapsed = time.time() - start_time
        assert elapsed < 2, f"statement_timeout not respected ({elapsed=})"
    else:
        raise RuntimeError("unexpected success in test_github_3553")

    # Ensure we can select from tables after cancellation.
    c.sql("SELECT * FROM log_table;")


# How many dataflows `test_github_4443` tolerates as not yet compacted out of a
# command history. Compaction is asynchronous, so a sample can catch dataflows
# the history has already dropped but not yet collapsed.
MAX_LINGERING_DATAFLOWS = 5


def workflow_test_github_4443(c: Composition) -> None:
    """
    Test that compute command history does not leak peek commands.

    Regression test for https://github.com/MaterializeInc/database-issues/issues/4443.
    """

    with c.override(Clusterd(name="clusterd1", workers=1)):
        c.up("materialized", "clusterd1")

        # helper function to get command history metrics
        def find_command_history_metrics(c: Composition) -> tuple[int, int, int, int]:
            controller_metrics = c.exec(
                "materialized", "curl", "localhost:6878/metrics", capture=True
            ).stdout
            replica_metrics = c.exec(
                "clusterd1", "curl", "localhost:6878/metrics", capture=True
            ).stdout
            metrics = controller_metrics + replica_metrics

            controller_command_count, controller_command_count_found = 0, False
            controller_dataflow_count, controller_dataflow_count_found = 0, False
            replica_command_count, replica_command_count_found = 0, False
            replica_dataflow_count, replica_dataflow_count_found = 0, False
            for metric in metrics.splitlines():
                if (
                    metric.startswith("mz_compute_controller_history_command_count")
                    and 'instance_id="u2"' in metric
                ):
                    controller_command_count += int(metric.split()[1])
                    controller_command_count_found = True
                elif (
                    metric.startswith("mz_compute_controller_history_dataflow_count")
                    and 'instance_id="u2"' in metric
                ):
                    controller_dataflow_count += int(metric.split()[1])
                    controller_dataflow_count_found = True
                elif metric.startswith("mz_compute_replica_history_command_count"):
                    replica_command_count += int(metric.split()[1])
                    replica_command_count_found = True
                elif metric.startswith("mz_compute_replica_history_dataflow_count"):
                    replica_dataflow_count += int(metric.split()[1])
                    replica_dataflow_count_found = True

            assert (
                controller_command_count_found
            ), "command count not found in controller metrics"
            assert (
                controller_dataflow_count_found
            ), "dataflow count not found in controller metrics"
            assert (
                replica_command_count_found
            ), "command count not found in replica metrics"
            assert (
                replica_dataflow_count_found
            ), "dataflow count not found in replica metrics"

            return (
                controller_command_count,
                controller_dataflow_count,
                replica_command_count,
                replica_dataflow_count,
            )

        c.sql(
            "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
            port=6877,
            user="mz_system",
        )

        # Set up a cluster with an indexed table and an unindexed one.
        c.sql("""
            CREATE CLUSTER cluster1 REPLICAS (replica1 (
                STORAGECTL ADDRESSES ['clusterd1:2100'],
                STORAGE ADDRESSES ['clusterd1:2103'],
                COMPUTECTL ADDRESSES ['clusterd1:2101'],
                COMPUTE ADDRESSES ['clusterd1:2102'],
                WORKERS 1
            ));
            SET cluster = cluster1;
            -- table for fast-path peeks
            CREATE TABLE t (a int);
            CREATE DEFAULT INDEX ON t;
            INSERT INTO t VALUES (42);
            -- table for slow-path peeks
            CREATE TABLE t2 (a int);
            INSERT INTO t2 VALUES (84);

            -- Wait for the cluster to be ready.
            SELECT * FROM t;
            SELECT * FROM t2;
            """)

        # Wait a bit to let the metrics refresh.
        time.sleep(2)

        # Obtain initial history size and dataflow count.
        # Dataflow count can plausibly be more than 1, if compaction is delayed.
        (
            initial_controller_command_count,
            controller_dataflow_count,
            initial_replica_command_count,
            replica_dataflow_count,
        ) = find_command_history_metrics(c)

        # Curated metric sinks install one dataflow per definition on every replica,
        # so they add to the aggregate history dataflow counts above. That metric
        # carries no per-dataflow label to filter on, so subtract the live count of
        # curated sink dataflows rather than hardcoding it, keeping the bounds
        # correct as the CURATED set grows. Read the count off cluster1's own
        # replica, the one whose history the metrics above describe.
        with c.sql_cursor() as cursor:
            cursor.execute(b"SET cluster = cluster1")
            cursor.execute(
                b"SELECT count(*) FROM mz_introspection.mz_dataflows"
                b" WHERE name LIKE '%metric-sink-%'"
            )
            metric_sink_dataflows = int(cursor.fetchall()[0][0])

        assert (
            initial_controller_command_count > 0
        ), "controller history cannot be empty"
        assert (
            controller_dataflow_count > 0
        ), "at least one dataflow expected in controller history"
        assert (
            controller_dataflow_count - metric_sink_dataflows <= MAX_LINGERING_DATAFLOWS
        ), "more dataflows than expected in controller history"
        assert initial_replica_command_count > 0, "replica history cannot be empty"
        assert (
            replica_dataflow_count > 0
        ), "at least one dataflow expected in replica history"
        assert (
            replica_dataflow_count - metric_sink_dataflows <= MAX_LINGERING_DATAFLOWS
        ), "more dataflows than expected in replica history"

        # execute 400 fast- and slow-path peeks
        for _ in range(20):
            c.sql("""
                SELECT * FROM t;
                SELECT * FROM t2;
                SELECT * FROM t;
                SELECT * FROM t2;
                SELECT * FROM t;
                SELECT * FROM t2;
                SELECT * FROM t;
                SELECT * FROM t2;
                SELECT * FROM t;
                SELECT * FROM t2;
                SELECT * FROM t;
                SELECT * FROM t2;
                SELECT * FROM t;
                SELECT * FROM t2;
                SELECT * FROM t;
                SELECT * FROM t2;
                SELECT * FROM t;
                SELECT * FROM t2;
                SELECT * FROM t;
                SELECT * FROM t2;
                """)

        # Wait a bit to let the metrics refresh.
        time.sleep(2)

        # Check that history size and dataflow count are well-behaved.
        # Dataflow count can plausibly be more than 1, if compaction is delayed.
        (
            controller_command_count,
            controller_dataflow_count,
            replica_command_count,
            replica_dataflow_count,
        ) = find_command_history_metrics(c)
        # `ComputeCommandHistory` compacts only once the command count exceeds twice the count
        # left by the previous compaction, so a healthy history oscillates between the compacted
        # size and twice it. Both samples are drawn at an unknown point of that cycle, so the
        # second can legitimately be twice the first. On top of that sits an allowance for the
        # lingering dataflows the bounds below tolerate, each of which holds a `CreateDataflow`,
        # a `Schedule`, and an `AllowCompaction` command. Bounding the second sample that way
        # still catches a history that grows per peek, which is what this test is about: 400
        # peeks that fail to retire land orders of magnitude above it. A fixed bound would
        # instead need retuning whenever the object count installed at boot changes.
        lingering_dataflow_commands = 3 * MAX_LINGERING_DATAFLOWS
        assert (
            controller_command_count
            <= 2 * initial_controller_command_count + lingering_dataflow_commands
        ), (
            "controller history grew more than expected after peeks, got"
            f" {controller_command_count}, started at {initial_controller_command_count}"
        )
        assert (
            controller_dataflow_count > 0
        ), f"at least one dataflow expected in controller history, got {controller_dataflow_count}"
        assert (
            controller_dataflow_count - metric_sink_dataflows <= MAX_LINGERING_DATAFLOWS
        ), f"more dataflows than expected in controller history, got {controller_dataflow_count}"
        assert (
            replica_command_count
            <= 2 * initial_replica_command_count + lingering_dataflow_commands
        ), (
            "replica history grew more than expected after peeks, got"
            f" {replica_command_count}, started at {initial_replica_command_count}"
        )
        assert (
            replica_dataflow_count > 0
        ), f"at least one dataflow expected in replica history, got {replica_dataflow_count}"
        assert (
            replica_dataflow_count - metric_sink_dataflows <= MAX_LINGERING_DATAFLOWS
        ), f"more dataflows than expected in replica history, got {replica_dataflow_count}"


def workflow_test_github_4444(c: Composition) -> None:
    """
    Test that compute reconciliation does not produce empty frontiers.

    Regression test for https://github.com/MaterializeInc/database-issues/issues/4444.
    """

    c.up("materialized")

    c.sql(
        "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
        port=6877,
        user="mz_system",
    )

    # Set up a dataflow on clusterd.
    c.sql("""
        CREATE CLUSTER cluster1 REPLICAS (replica1 (
            STORAGECTL ADDRESSES ['clusterd1:2100'],
            STORAGE ADDRESSES ['clusterd1:2103'],
            COMPUTECTL ADDRESSES ['clusterd1:2101'],
            COMPUTE ADDRESSES ['clusterd1:2102'],
            WORKERS 2
        ));
        """)

    [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
           FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
           WHERE c.name = 'cluster1' AND r.name = 'replica1'""")
    catalog_options = native_catalog_options(c)
    with c.override(
        Clusterd(
            name="clusterd1",
            workers=2,
            options=[
                f"--catalog-cluster-id={cluster_id}",
                f"--catalog-replica-id={replica_id}",
                *catalog_options,
            ],
        ),
    ):
        c.up("clusterd1")

        c.sql("""
            SET cluster = cluster1;
            CREATE TABLE t (a int);
            CREATE MATERIALIZED VIEW mv AS SELECT * FROM t;
            -- wait for the dataflow to be ready
            SELECT * FROM mv;
            """)

        # Restart environmentd to trigger a reconciliation on clusterd.
        c.kill("materialized")
        c.up("materialized")

        print("Sleeping to wait for frontier updates")
        time.sleep(10)

        def extract_frontiers(output: str) -> tuple[int, int]:
            j = json.loads(output)
            (upper,) = j["determination"]["upper"]["elements"]
            (since,) = j["determination"]["since"]["elements"]
            return (upper, since)

        # Verify that there are no empty frontiers.
        output = c.sql_query("EXPLAIN TIMESTAMP AS JSON FOR SELECT * FROM mv")
        mv_since, mv_upper = extract_frontiers(output[0][0])
        output = c.sql_query("EXPLAIN TIMESTAMP AS JSON FOR SELECT * FROM t")
        t_since, t_upper = extract_frontiers(output[0][0])

        assert mv_since, "mv has empty since frontier"
        assert mv_upper, "mv has empty upper frontier"
        assert t_since, "t has empty since frontier"
        assert t_upper, "t has empty upper frontier"


def workflow_test_github_4545(c: Composition) -> None:
    """
    Test that querying introspection sources on a replica does not
    crash other replicas in the same cluster that have introspection disabled.

    Regression test for https://github.com/MaterializeInc/database-issues/issues/4545.
    """

    c.up("materialized")

    c.sql(
        "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
        port=6877,
        user="mz_system",
    )

    c.sql("""
        CREATE CLUSTER cluster1 REPLICAS (
            logging_on (
                STORAGECTL ADDRESSES ['clusterd1:2100'],
                STORAGE ADDRESSES ['clusterd1:2103'],
                COMPUTECTL ADDRESSES ['clusterd1:2101'],
                COMPUTE ADDRESSES ['clusterd1:2102'],
                WORKERS 2
            ),
            logging_off (
                STORAGECTL ADDRESSES ['clusterd2:2100'],
                STORAGE ADDRESSES ['clusterd2:2103'],
                COMPUTECTL ADDRESSES ['clusterd2:2101'],
                COMPUTE ADDRESSES ['clusterd2:2102'],
                WORKERS 2,
                INTROSPECTION INTERVAL 0
            )
        );
        """)

    catalog_options = native_catalog_options(c)
    with ExitStack() as stack:
        for service, replica in (
            ("clusterd1", "logging_on"),
            ("clusterd2", "logging_off"),
        ):
            [(cluster_id, replica_id)] = c.sql_query(f"""SELECT c.id, r.id
                   FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
                   WHERE c.name = 'cluster1' AND r.name = '{replica}'""")
            stack.enter_context(
                c.override(
                    Clusterd(
                        name=service,
                        workers=2,
                        options=[
                            f"--catalog-cluster-id={cluster_id}",
                            f"--catalog-replica-id={replica_id}",
                            *catalog_options,
                        ],
                    ),
                )
            )
        c.up("clusterd1", "clusterd2")

        c.sql("""
            SET cluster = cluster1;

            -- query the introspection sources on the replica with logging enabled
            SET cluster_replica = logging_on;
            SELECT * FROM mz_introspection.mz_active_peeks, mz_introspection.mz_compute_exports;

            -- verify that the other replica has not crashed and still responds
            SET cluster_replica = logging_off;
            SELECT * FROM mz_tables, mz_sources;
            """)


def workflow_test_github_4587(c: Composition) -> None:
    """
    Test that triggering reconciliation does not wedge the
    mz_compute_frontiers_per_worker introspection source.

    Regression test for https://github.com/MaterializeInc/database-issues/issues/4587.
    """

    with c.override(Testdrive(no_reset=True)), ExitStack() as stack:
        c.up("materialized", Service("testdrive", idle=True))

        c.sql(
            "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
            port=6877,
            user="mz_system",
        )

        c.sql("""
            CREATE CLUSTER cluster1 REPLICAS (
                logging_on (
                    STORAGECTL ADDRESSES ['clusterd1:2100'],
                    STORAGE ADDRESSES ['clusterd1:2103'],
                    COMPUTECTL ADDRESSES ['clusterd1:2101'],
                    COMPUTE ADDRESSES ['clusterd1:2102'],
                    WORKERS 2
                )
            );
            """)

        [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
               FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
               WHERE c.name = 'cluster1' AND r.name = 'logging_on'""")
        catalog_options = native_catalog_options(c)
        stack.enter_context(
            c.override(
                Clusterd(
                    name="clusterd1",
                    workers=2,
                    options=[
                        f"--catalog-cluster-id={cluster_id}",
                        f"--catalog-replica-id={replica_id}",
                        *catalog_options,
                    ],
                ),
            )
        )
        c.up("clusterd1")

        # verify that we can query the introspection source
        c.testdrive(input=dedent("""
            > SET cluster = cluster1;
            > SELECT 1 FROM mz_introspection.mz_compute_frontiers_per_worker LIMIT 1;
            1
                """))

        # Restart environmentd to trigger a reconciliation on clusterd.
        c.kill("materialized")
        c.up("materialized")

        # verify again that we can query the introspection source
        c.testdrive(input=dedent("""
            > SET cluster = cluster1;
            > SELECT 1 FROM mz_introspection.mz_compute_frontiers_per_worker LIMIT 1;
            1
                """))

        c.sql("""
            SET cluster = cluster1;
            -- now let's give it another go with user-defined objects
            CREATE TABLE t (a int);
            CREATE DEFAULT INDEX ON t;
            INSERT INTO t VALUES (42);
            """)

        cursor = c.sql_cursor()
        cursor.execute("SET cluster = cluster1;")
        cursor.execute("BEGIN;")
        cursor.execute("DECLARE c CURSOR FOR SUBSCRIBE t;")
        cursor.execute("FETCH ALL c;")

        # Restart environmentd to trigger yet another reconciliation on clusterd.
        c.kill("materialized")
        c.up("materialized")

        # Verify yet again that we can query the introspection source and now the table.
        # The subscribe should have been dropped during reconciliation, so we expect to not find a
        # frontier entry for it.
        c.testdrive(input=dedent("""
            > SET cluster = cluster1;
            > SELECT 1 FROM mz_introspection.mz_compute_frontiers_per_worker LIMIT 1;
            1
            > SELECT * FROM t;
            42
                """))


def workflow_test_github_4433(c: Composition) -> None:
    """
    Test that a reduce collation over a source with an invalid accumulation does not
    panic, but rather logs errors, when soft assertions are turned off.

    Regression test for https://github.com/MaterializeInc/database-issues/issues/4433.
    """

    with c.override(Testdrive(no_reset=True)), ExitStack() as stack:
        c.up("materialized", Service("testdrive", idle=True))

        c.sql(
            "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
            port=6877,
            user="mz_system",
        )

        c.sql(
            "ALTER SYSTEM SET enable_repeat_row = true;",
            port=6877,
            user="mz_system",
        )

        # set up a test cluster and run a testdrive regression script
        c.sql("""
            CREATE CLUSTER cluster1 REPLICAS (
                r1 (
                    STORAGECTL ADDRESSES ['clusterd1:2100'],
                    STORAGE ADDRESSES ['clusterd1:2103'],
                    COMPUTECTL ADDRESSES ['clusterd1:2101'],
                    COMPUTE ADDRESSES ['clusterd1:2102'],
                    WORKERS 2
                )
            );
            """)

        [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
               FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
               WHERE c.name = 'cluster1' AND r.name = 'r1'""")
        catalog_options = native_catalog_options(c)
        stack.enter_context(
            c.override(
                Clusterd(
                    name="clusterd1",
                    environment_extra=[
                        "MZ_SOFT_ASSERTIONS=0",
                    ],
                    workers=2,
                    options=[
                        f"--catalog-cluster-id={cluster_id}",
                        f"--catalog-replica-id={replica_id}",
                        *catalog_options,
                    ],
                ),
            )
        )
        c.up("clusterd1")

        c.sql("""
            -- Set data for test up.
            SET cluster = cluster1;
            CREATE TABLE base (data bigint, diff bigint);
            CREATE MATERIALIZED VIEW data AS SELECT data FROM base, repeat_row(diff);
            INSERT INTO base VALUES (1, 1);
            INSERT INTO base VALUES (1, -1), (1, -1);

            -- Create a materialized view to ensure non-monotonic rendering.
            -- Note that we employ below a query hint to hit the case of not yet
            -- generating a SQL-level error, given the partial fix to bucketed
            -- aggregates introduced in PR materialize#17918.
            CREATE MATERIALIZED VIEW sum_and_max AS
            SELECT SUM(data), MAX(data) FROM data OPTIONS (AGGREGATE INPUT GROUP SIZE = 1);
            """)
        c.testdrive(dedent("""
            > SET cluster = cluster1;

            # Run a query that would generate a panic before the fix.
            ! SELECT * FROM sum_and_max;
            contains:Non-positive accumulation in ReduceMinsMaxes
            """))

        # ensure that an error was put into the logs
        c1 = c.invoke("logs", "clusterd1", capture=True)
        assert "Non-positive accumulation in ReduceMinsMaxes" in c1.stdout


def workflow_test_github_4966(c: Composition) -> None:
    """
    Test that an accumulable reduction over a source with an invalid accumulation not only
    emits errors to the logs when soft assertions are turned off, but also produces a clean
    query-level error.

    Regression test for https://github.com/MaterializeInc/database-issues/issues/4966.
    """

    with c.override(Testdrive(no_reset=True)), ExitStack() as stack:
        c.up("materialized", Service("testdrive", idle=True))

        c.sql(
            "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
            port=6877,
            user="mz_system",
        )

        # set up a test cluster and run a testdrive regression script
        c.sql("""
            CREATE CLUSTER cluster1 REPLICAS (
                r1 (
                    STORAGECTL ADDRESSES ['clusterd1:2100'],
                    STORAGE ADDRESSES ['clusterd1:2103'],
                    COMPUTECTL ADDRESSES ['clusterd1:2101'],
                    COMPUTE ADDRESSES ['clusterd1:2102'],
                    WORKERS 2
                )
            );
            """)

        [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
               FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
               WHERE c.name = 'cluster1' AND r.name = 'r1'""")
        catalog_options = native_catalog_options(c)
        stack.enter_context(
            c.override(
                Clusterd(
                    name="clusterd1",
                    workers=2,
                    options=[
                        f"--catalog-cluster-id={cluster_id}",
                        f"--catalog-replica-id={replica_id}",
                        *catalog_options,
                    ],
                ),
            )
        )
        c.up("clusterd1")

        c.testdrive(dedent("""
            $[version>=5500] postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
            ALTER SYSTEM SET enable_repeat_row  = true;

            # Set data for test up
            > SET cluster = cluster1;

            > CREATE TABLE base (data float, diff bigint);

            > CREATE MATERIALIZED VIEW data AS SELECT data FROM base, repeat_row(diff);

            > INSERT INTO base VALUES (1.00, 1);

            > INSERT INTO base VALUES (1.01, -1);

            # The query below would not fail previously, but now should produce
            # a SQL-level error that is observable by users.
            ! SELECT SUM(data) FROM data;
            contains:Invalid data in source, saw net-zero records for key

            # It should be possible to fix the data in the source and make the error
            # go away.
            > INSERT INTO base VALUES (1.01, 1);

            > SELECT SUM(data) FROM data;
            1
            """))

        # ensure that an error was put into the logs
        c1 = c.invoke("logs", "clusterd1", capture=True)
        assert (
            "Net-zero records with non-zero accumulation in ReduceAccumulable"
            in c1.stdout
        )


def workflow_test_github_5087(c: Composition) -> None:
    """
    Test that sum aggregations over uint2 and uint4 types do not produce a panic
    when soft assertions are turned off, but rather a SQL-level error when faced
    with invalid accumulations due to too many retractions in a source. Additionally,
    we verify that in these cases, an adequate error message is written to the logs.

    Regression test for https://github.com/MaterializeInc/database-issues/issues/5087.
    """

    with c.override(Testdrive(no_reset=True)), ExitStack() as stack:
        c.up("materialized", Service("testdrive", idle=True))

        c.sql(
            "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
            port=6877,
            user="mz_system",
        )

        c.sql(
            "ALTER SYSTEM SET enable_repeat_row = true;",
            port=6877,
            user="mz_system",
        )

        # set up a test cluster and run a testdrive regression script
        c.sql("""
            CREATE CLUSTER cluster1 REPLICAS (
                r1 (
                    STORAGECTL ADDRESSES ['clusterd1:2100'],
                    STORAGE ADDRESSES ['clusterd1:2103'],
                    COMPUTECTL ADDRESSES ['clusterd1:2101'],
                    COMPUTE ADDRESSES ['clusterd1:2102'],
                    WORKERS 2
                )
            );
            """)

        [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
               FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
               WHERE c.name = 'cluster1' AND r.name = 'r1'""")
        catalog_options = native_catalog_options(c)
        stack.enter_context(
            c.override(
                Clusterd(
                    name="clusterd1",
                    workers=2,
                    options=[
                        f"--catalog-cluster-id={cluster_id}",
                        f"--catalog-replica-id={replica_id}",
                        *catalog_options,
                    ],
                ),
            )
        )
        c.up("clusterd1")

        c.sql("""
            -- Set data for test up
            SET cluster = cluster1;
            CREATE TABLE base (data2 uint2, data4 uint4, data8 uint8, diff bigint);
            CREATE MATERIALIZED VIEW data AS
              SELECT data2, data4, data8
              FROM base, repeat_row(diff);
            CREATE MATERIALIZED VIEW sum_types AS
              SELECT SUM(data2) AS sum2, SUM(data4) AS sum4, SUM(data8) AS sum8
              FROM data;
            INSERT INTO base VALUES (1, 1, 1, 1);
            INSERT INTO base VALUES (1, 1, 1, -1), (1, 1, 1, -1);
            CREATE MATERIALIZED VIEW constant_sums AS
              SELECT SUM(data2) AS sum2, SUM(data4) AS sum4, SUM(data8) AS sum8
              FROM (
                  SELECT * FROM (
                      VALUES (1::uint2, 1::uint4, 1::uint8, 1),
                          (1::uint2, 1::uint4, 1::uint8, -1),
                          (1::uint2, 1::uint4, 1::uint8, -1)
                  ) AS base (data2, data4, data8, diff),
                  repeat_row(diff)
              );
            """)
        c.testdrive(dedent("""
            > SET cluster = cluster1;

            # Run a queries that would generate panics before the fix.
            ! SELECT SUM(data2) FROM data;
            contains:Invalid data in source, saw negative accumulation with unsigned type for key

            ! SELECT SUM(data4) FROM data;
            contains:Invalid data in source, saw negative accumulation with unsigned type for key

            ! SELECT * FROM constant_sums;
            contains:constant folding encountered reduce on collection with non-positive multiplicities

            # The following statement verifies that the behavior introduced in PR materialize#6122
            # is now rectified, i.e., instead of wrapping to a negative number, we produce
            # an error upon seeing invalid multiplicities.
            ! SELECT SUM(data8) FROM data;
            contains:Invalid data in source, saw negative accumulation with unsigned type for key

            # Test repairs
            > INSERT INTO base VALUES (1, 1, 1, 1), (1, 1, 1, 1);

            > SELECT SUM(data2) FROM data;
            1

            > SELECT SUM(data4) FROM data;
            1

            > SELECT SUM(data8) FROM data;
            1

            # Ensure that the output types for uint sums are unaffected.
            > SELECT c.name, c.type
              FROM mz_materialized_views mv
                   JOIN mz_columns c USING (id)
              WHERE mv.name = 'sum_types'
              ORDER BY c.type, c.name;
            sum8 numeric
            sum2 uint8
            sum4 uint8

            > SELECT c.name, c.type
              FROM mz_materialized_views mv
                   JOIN mz_columns c USING (id)
              WHERE mv.name = 'constant_sums'
              ORDER BY c.type, c.name;
            sum8 numeric
            sum2 uint8
            sum4 uint8

            # Test wraparound behaviors
            > INSERT INTO base VALUES (1, 1, 1, -1);

            >[version<14000] INSERT INTO base VALUES (2, 2, 2, 9223372036854775807);

            >[version<14000] SELECT sum(data2) FROM data;
            18446744073709551614

            >[version<14000] SELECT sum(data4) FROM data;
            18446744073709551614

            >[version<14000] SELECT sum(data8) FROM data;
            18446744073709551614

            > INSERT INTO base VALUES (1, 1, 1, 1), (1, 1, 1, 1), (1, 1, 1, 1);

            # This causes a panic starting with v0.140.0, but not before.
            >[version<14000] SELECT SUM(data2) FROM data;
            1

            # This causes a panic starting with v0.140.0, but not before.
            >[version<14000] SELECT SUM(data4) FROM data;
            1

            # This causes a panic starting with v0.140.0, but not before.
            >[version<14000] SELECT SUM(data8) FROM data;
            18446744073709551617
            """))

        # ensure that an error was put into the logs
        c1 = c.invoke("logs", "clusterd1", capture=True)
        assert "Invalid negative unsigned aggregation in ReduceAccumulable" in c1.stdout


def workflow_test_github_5086(c: Composition) -> None:
    """
    Test that a bucketed hierarchical reduction over a source with an invalid accumulation produces
    a clean error when an arrangement hierarchy is built, in addition to logging an error, when soft
    assertions are turned off.

    This is a partial regression test for https://github.com/MaterializeInc/database-issues/issues/5086.
    The checks here are extended by opting into a smaller group size with a query hint (e.g.,
    OPTIONS (AGGREGATE INPUT GROUP SIZE = 1)) in workflow test-github-4433. This scenario was
    initially not covered, but eventually got supported as well.
    """

    with c.override(Testdrive(no_reset=True)), ExitStack() as stack:
        c.up("materialized", Service("testdrive", idle=True))

        c.sql(
            "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
            port=6877,
            user="mz_system",
        )

        c.sql(
            "ALTER SYSTEM SET enable_repeat_row = true;",
            port=6877,
            user="mz_system",
        )

        # set up a test cluster and run a testdrive regression script
        c.sql("""
            CREATE CLUSTER cluster1 REPLICAS (
                r1 (
                    STORAGECTL ADDRESSES ['clusterd1:2100'],
                    STORAGE ADDRESSES ['clusterd1:2103'],
                    COMPUTECTL ADDRESSES ['clusterd1:2101'],
                    COMPUTE ADDRESSES ['clusterd1:2102'],
                    WORKERS 2
                )
            );
            """)

        [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
               FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
               WHERE c.name = 'cluster1' AND r.name = 'r1'""")
        catalog_options = native_catalog_options(c)
        stack.enter_context(
            c.override(
                Clusterd(
                    name="clusterd1",
                    environment_extra=[
                        "MZ_SOFT_ASSERTIONS=0",
                    ],
                    workers=2,
                    options=[
                        f"--catalog-cluster-id={cluster_id}",
                        f"--catalog-replica-id={replica_id}",
                        *catalog_options,
                    ],
                ),
            )
        )
        c.up("clusterd1")

        c.sql("""
            -- Set data for test up.
            SET cluster = cluster1;
            CREATE TABLE base (data bigint, diff bigint);
            CREATE MATERIALIZED VIEW data AS SELECT data FROM base, repeat_row(diff);
            INSERT INTO base VALUES (1, 1);
            INSERT INTO base VALUES (1, -1), (1, -1);

            -- Create materialized views to ensure non-monotonic rendering.
            CREATE MATERIALIZED VIEW max_data AS
            SELECT MAX(data) FROM data;
            CREATE MATERIALIZED VIEW max_group_by_data AS
            SELECT data, MAX(data) FROM data GROUP BY data;
            """)
        c.testdrive(dedent("""
            > SET cluster = cluster1;

            # The query below would return a null previously, but now fails cleanly.
            ! SELECT * FROM max_data;
            contains:Invalid data in source, saw non-positive accumulation for key

            ! SELECT * FROM max_group_by_data;
            contains:Invalid data in source, saw non-positive accumulation for key

            # Repairing the error must be possible.
            > INSERT INTO base VALUES (1, 2), (2, 1);

            > SELECT * FROM max_data;
            2

            > SELECT * FROM max_group_by_data;
            1 1
            2 2
            """))

        # ensure that an error was put into the logs
        c1 = c.invoke("logs", "clusterd1", capture=True)
        assert "Non-positive accumulation in MinsMaxesHierarchical" in c1.stdout
        assert "Negative accumulation in ReduceMinsMaxes" not in c1.stdout


def workflow_test_github_5831(c: Composition) -> None:
    """
    Test that a monotonic one-shot SELECT will perform consolidation without error on valid data.
    We introduce data that results in a multiset and compute min/max. In a monotonic one-shot
    evaluation strategy, we must consolidate and subsequently assert monotonicity.

    This is a regression test for https://github.com/MaterializeInc/database-issues/issues/5831, where
    we observed a performance regression caused by a correctness issue. Here, we validate that the
    underlying correctness issue has been fixed.
    """

    with c.override(Testdrive(no_reset=True)), ExitStack() as stack:
        c.up("materialized", Service("testdrive", idle=True))

        c.sql(
            "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
            port=6877,
            user="mz_system",
        )

        c.sql(
            "ALTER SYSTEM SET enable_repeat_row = true;",
            port=6877,
            user="mz_system",
        )

        # set up a test cluster and run a testdrive regression script
        c.sql("""
            CREATE CLUSTER cluster1 REPLICAS (
                r1 (
                    STORAGECTL ADDRESSES ['clusterd1:2100'],
                    STORAGE ADDRESSES ['clusterd1:2103'],
                    COMPUTECTL ADDRESSES ['clusterd1:2101'],
                    COMPUTE ADDRESSES ['clusterd1:2102'],
                    WORKERS 4
                )
            );
            """)

        [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
               FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
               WHERE c.name = 'cluster1' AND r.name = 'r1'""")
        catalog_options = native_catalog_options(c)
        stack.enter_context(
            c.override(
                Clusterd(
                    name="clusterd1",
                    environment_extra=[
                        "MZ_PERSIST_COMPACTION_DISABLED=true",
                    ],
                    workers=4,
                    options=[
                        f"--catalog-cluster-id={cluster_id}",
                        f"--catalog-replica-id={replica_id}",
                        *catalog_options,
                    ],
                ),
            )
        )
        c.up("clusterd1")

        c.sql("""
            -- Set data for test up.
            SET cluster = cluster1;
            CREATE TABLE base (data bigint, diff bigint);
            CREATE MATERIALIZED VIEW data AS SELECT data FROM base, repeat_row(diff);
            INSERT INTO base VALUES (1, 6);
            INSERT INTO base VALUES (1, -3), (1, -2);
            INSERT INTO base VALUES (2, 3), (2, 2);
            INSERT INTO base VALUES (2, -1), (2, -1);
            INSERT INTO base VALUES (3, 3), (3, 2);
            INSERT INTO base VALUES (3, -3), (3, -2);
            INSERT INTO base VALUES (4, 1), (4, 2);
            INSERT INTO base VALUES (4, -1), (4, -2);
            INSERT INTO base VALUES (5, 5), (5, 6);
            INSERT INTO base VALUES (5, -5), (5, -6);
            """)
        c.testdrive(dedent("""
            > SET cluster = cluster1;

            # Computing min/max with a monotonic one-shot SELECT requires
            # consolidation. We test here that consolidation works correctly,
            # since we assert monotonicity right after consolidating.
            # Note that we employ a cursor to avoid testdrive retries.
            # Hash functions used for exchanges in consolidation may be
            # nondeterministic and produce the correct output by chance.
            > BEGIN
            > DECLARE cur CURSOR FOR SELECT min(data), max(data) FROM data;
            > FETCH ALL cur;
            1 2
            > COMMIT;

            # To reduce the chance of a (un)lucky strike of the hash function,
            # let's do the same a few times.
            > BEGIN
            > DECLARE cur CURSOR FOR SELECT min(data), max(data) FROM data;
            > FETCH ALL cur;
            1 2
            > COMMIT;

            > BEGIN
            > DECLARE cur CURSOR FOR SELECT min(data), max(data) FROM data;
            > FETCH ALL cur;
            1 2
            > COMMIT;

            > BEGIN
            > DECLARE cur CURSOR FOR SELECT min(data), max(data) FROM data;
            > FETCH ALL cur;
            1 2
            > COMMIT;
            """))


def workflow_test_single_time_monotonicity_enforcers(c: Composition) -> None:
    """
    Test that a monotonic one-shot SELECT where a single-time monotonicity enforcer is present
    can process a subsequent computation where consolidation can be turned off without error.
    We introduce data that results in a multiset, process these data with an enforcer, and then
    compute min/max subsequently. In a monotonic one-shot evaluation strategy, we can toggle the
    must_consolidate flag off for min/max due to the enforcer, but still use internally an
    ensure_monotonic operator to subsequently assert monotonicity. Note that Constant is already
    checked as an enforcer in test/transform/relax_must_consolidate.slt, so we focus on TopK,
    Reduce, Get, and Threshold here. This test conservatively employs cursors to avoid testdrive's
    behavior of performing repetitions to see if the output matches.
    """

    with c.override(Testdrive(no_reset=True)), ExitStack() as stack:
        c.up("materialized", Service("testdrive", idle=True))

        c.sql(
            "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
            port=6877,
            user="mz_system",
        )

        c.sql(
            "ALTER SYSTEM SET enable_repeat_row = true;",
            port=6877,
            user="mz_system",
        )

        # set up a test cluster and run a testdrive regression script
        c.sql("""
            CREATE CLUSTER cluster1 REPLICAS (
                r1 (
                    STORAGECTL ADDRESSES ['clusterd1:2100'],
                    STORAGE ADDRESSES ['clusterd1:2103'],
                    COMPUTECTL ADDRESSES ['clusterd1:2101'],
                    COMPUTE ADDRESSES ['clusterd1:2102'],
                    WORKERS 4
                )
            );
            """)

        [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
               FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
               WHERE c.name = 'cluster1' AND r.name = 'r1'""")
        catalog_options = native_catalog_options(c)
        stack.enter_context(
            c.override(
                Clusterd(
                    name="clusterd1",
                    environment_extra=[
                        "MZ_PERSIST_COMPACTION_DISABLED=true",
                    ],
                    workers=4,
                    options=[
                        f"--catalog-cluster-id={cluster_id}",
                        f"--catalog-replica-id={replica_id}",
                        *catalog_options,
                    ],
                ),
            )
        )
        c.up("clusterd1")

        c.sql("""
            -- Set data for test up.
            SET cluster = cluster1;
            CREATE TABLE base (data bigint, diff bigint);
            CREATE MATERIALIZED VIEW data AS SELECT data FROM base, repeat_row(diff);
            INSERT INTO base VALUES (1, 6);
            INSERT INTO base VALUES (1, -3), (1, -2);
            INSERT INTO base VALUES (2, 3), (2, 2);
            INSERT INTO base VALUES (2, -1), (2, -1);
            INSERT INTO base VALUES (3, 3), (3, 2);
            INSERT INTO base VALUES (3, -3), (3, -2);
            INSERT INTO base VALUES (4, 1), (4, 2);
            INSERT INTO base VALUES (4, -1), (4, -2);
            INSERT INTO base VALUES (5, 5), (5, 6);
            INSERT INTO base VALUES (5, -5), (5, -6);
            """)
        c.testdrive(dedent("""
            > SET cluster = cluster1;

            # Check TopK as an enforcer
            > BEGIN
            > DECLARE cur CURSOR FOR
                SELECT MIN(data), MAX(data)
                FROM (SELECT data FROM data ORDER BY data LIMIT 5);
            > FETCH ALL cur;
            1 2
            > COMMIT;

            # Check Get and Reduce as enforcers
            > CREATE VIEW reduced_data AS
                SELECT data % 2 AS evenodd, SUM(data) AS data
                FROM data GROUP BY data % 2;

            > BEGIN
            > DECLARE cur CURSOR FOR
                SELECT MIN(data), MAX(data)
                FROM (
                    SELECT * FROM reduced_data WHERE evenodd + 1 = 1
                    UNION ALL
                    SELECT * FROM reduced_data WHERE data + 1 = 2);
            > FETCH ALL cur;
            1 6
            > COMMIT;

            # Check Threshold as enforcer
            > BEGIN
            > DECLARE cur CURSOR FOR
                SELECT MIN(data), MAX(data)
                FROM (
                    SELECT * FROM data WHERE data % 2 = 0
                    EXCEPT ALL
                    SELECT * FROM data WHERE data + 1 = 2);
            > FETCH ALL cur;
            2 2
            > COMMIT;
            """))


def workflow_test_github_7645(c: Composition) -> None:
    """Regression test for database-issues#7645"""

    with c.override(
        Testdrive(no_reset=True, consistent_seed=True),
    ):
        c.up(
            "materialized",
        )

        c.run_testdrive_files("github-7645/01-create-source.td")

        latency = c.sql_query("""
            SELECT
                (u.rehydration_latency)::text
            FROM mz_sources s
            JOIN mz_internal.mz_source_statistics u ON s.id = u.id
            WHERE s.name IN ('count')
            """)[0][0]

        c.kill("materialized")
        c.up("materialized")

        c.run_testdrive_files(
            f"--var=rehydration-latency={latency}",
            "github-7645/02-after-environmentd-restart.td",
        )


def workflow_test_notice_drop_restart(c: Composition) -> None:
    """
    Test optimizer notice cleanup on DROP ... CASCADE and across an envd
    restart.

    This exercises the code path that moves dataflow plans and optimizer
    notice bookkeeping onto catalog objects and drops them during
    `apply_updates`:

    1. Create a duplicate index that triggers an
       "An identical index already exists" optimizer notice.
    2. Verify the notice is visible in `mz_internal.mz_optimizer_notices`
       and `mz_internal.mz_notices`.
    3. Restart envd; verify the notice is re-generated on bootstrap
       (optimizer notices are not persisted, but they are recomputed
       when dataflow plans are rebuilt at startup).
    4. `DROP SCHEMA ... CASCADE` (so the index with the notice is
       dropped indirectly via cascade).
    5. Verify the notice was retracted from the builtin table.
    """

    with c.override(Materialized()):
        c.up("materialized")

        c.sql(
            "ALTER SYSTEM SET enable_mz_notices TO true",
            port=6877,
            user="mz_system",
        )
        c.sql(
            "ALTER SYSTEM SET enable_rbac_checks TO false",
            port=6877,
            user="mz_system",
        )

        c.sql("""
            CREATE SCHEMA notice_drop_restart;
            SET SCHEMA = notice_drop_restart;
            CREATE TABLE t (a int, b int);
            CREATE INDEX t_idx1 ON t(a + 7);
            CREATE INDEX t_idx2 ON t(a + 7);
            """)

        def notice_count() -> int:
            rows = c.sql_query("""
                SELECT count(*)
                FROM mz_internal.mz_optimizer_notices
                WHERE notice_type = 'An identical index already exists'
                """)
            return int(rows[0][0])

        assert notice_count() == 1, "expected the duplicate-index notice"

        # Also check via the join-based view.
        rows = c.sql_query("""
            SELECT count(*)
            FROM mz_internal.mz_notices n
            JOIN mz_catalog.mz_indexes idx ON (n.object_id = idx.id)
            WHERE idx.name = 't_idx2'
            """)
        assert int(rows[0][0]) == 1, "expected notice joined to t_idx2"

        # Restart envd. Optimizer notices are not persisted, but they
        # are regenerated when dataflow plans are rebuilt during
        # bootstrap, so the count should still be 1 after the restart.
        c.kill("materialized")
        c.up("materialized")

        assert (
            notice_count() == 1
        ), "expected the duplicate-index notice to be regenerated after restart"

        # Drop the schema with CASCADE: the index with the notice is
        # dropped indirectly. The notice should be retracted.
        c.sql("DROP SCHEMA notice_drop_restart CASCADE")

        assert (
            notice_count() == 0
        ), "expected the notice to be retracted after DROP SCHEMA ... CASCADE"


def workflow_test_billed_as_size_removed(c: Composition) -> None:
    """
    A replica whose BILLED AS size later disappears from the replica size
    map must still be droppable, and other cluster DDL must keep working
    (SQL-658). The size map is process configuration, so the removal is a
    restart with a smaller map. Soft assertions are off for the restarted
    process: the tolerant credit lookup soft-panics on the stale size by
    design, and the production behavior is what is under test.
    """
    c.up("materialized")

    c.sql(
        """
        CREATE CLUSTER billed_as_test SIZE 'scale=1,workers=1', REPLICATION FACTOR 0;
        CREATE CLUSTER REPLICA billed_as_test.unbilled
            SIZE 'scale=1,workers=1', INTERNAL, BILLED AS 'scale=2,workers=4';
        """,
        port=6877,
        user="mz_system",
    )

    sizes = cluster_replica_size_map()
    del sizes["scale=2,workers=4"]
    with c.override(
        Materialized(
            propagate_crashes=False,
            external_metadata_store=True,
            additional_system_parameter_defaults={
                "unsafe_enable_unsafe_functions": "true",
                "unsafe_enable_unorchestrated_cluster_replicas": "true",
            },
            support_external_clusterd=True,
            cluster_replica_size=sizes,
            soft_assertions=False,
        )
    ):
        c.kill("materialized")
        c.up("materialized")

        rows = c.sql_query("""
            SELECT r.name, r.size
            FROM mz_cluster_replicas r
            JOIN mz_clusters cl ON r.cluster_id = cl.id
            WHERE cl.name = 'billed_as_test'
            """)
        assert len(rows) == 1 and tuple(rows[0]) == (
            "unbilled",
            "scale=1,workers=1",
        ), rows

        # Every cluster DDL sums the credit rate of all existing replicas,
        # including the one with the stale billing size.
        c.sql(
            """
            CREATE CLUSTER billed_as_other SIZE 'scale=1,workers=1';
            DROP CLUSTER REPLICA billed_as_test.unbilled;
            CREATE CLUSTER REPLICA billed_as_test.unbilled2 SIZE 'scale=1,workers=1', INTERNAL;
            DROP CLUSTER billed_as_other;
            """,
            port=6877,
            user="mz_system",
        )
        rows = c.sql_query("""
            SELECT r.name
            FROM mz_cluster_replicas r
            JOIN mz_clusters cl ON r.cluster_id = cl.id
            WHERE cl.name = 'billed_as_test'
            """)
        assert [tuple(r) for r in rows] == [("unbilled2",)], rows


def workflow_test_upsert(c: Composition) -> None:
    """Test creating upsert sources and continuing to ingest them after a restart."""
    with c.override(
        Testdrive(default_timeout="30s", no_reset=True, consistent_seed=True),
    ):
        c.up("materialized", "kafka", "schema-registry")

        c.run_testdrive_files("upsert/01-create-sources.td")
        # Sleep to make sure the errors have made it to persist.
        # This isn't necessary for correctness,
        # as we should be able to crash at any point and re-start.
        # But if we don't sleep here, then we might be ingesting the errored
        # records in the new process, and so we won't actually be testing
        # the ability to retract error values that make it to persist.
        print("Sleeping for ten seconds")
        time.sleep(10)
        c.exec("materialized", "bash", "-c", "kill -9 `pidof clusterd`")
        c.run_testdrive_files("upsert/02-after-clusterd-restart.td")


def workflow_test_remote_storage(c: Composition) -> None:
    """Test creating sources in a remote clusterd process."""

    with (
        c.override(
            Testdrive(no_reset=True, consistent_seed=True),
        ),
        ExitStack() as stack,
    ):
        c.up("materialized", "kafka", "schema-registry")
        c.sql(
            """
            ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;
            ALTER SYSTEM SET storage_statistics_collection_interval = 1000;
            ALTER SYSTEM SET storage_statistics_interval = 2000;
            """,
            user="mz_system",
            port=6877,
        )
        c.sql("""
            CREATE CLUSTER storage_cluster REPLICAS (
                r1 (
                    STORAGECTL ADDRESSES ['clusterd1:2100', 'clusterd2:2100'],
                    STORAGE ADDRESSES ['clusterd1:2103', 'clusterd2:2103'],
                    COMPUTECTL ADDRESSES ['clusterd1:2101', 'clusterd2:2101'],
                    COMPUTE ADDRESSES ['clusterd1:2102', 'clusterd2:2102'],
                    WORKERS 4
                )
            );
            """)
        [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
            FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
            WHERE c.name = 'storage_cluster' AND r.name = 'r1'""")
        catalog_options = native_catalog_options(c)
        for name in ("clusterd1", "clusterd2"):
            stack.enter_context(
                c.override(
                    Clusterd(
                        name=name,
                        workers=4,
                        process_names=["clusterd1", "clusterd2"],
                        options=[
                            f"--catalog-cluster-id={cluster_id}",
                            f"--catalog-replica-id={replica_id}",
                            *catalog_options,
                        ],
                    )
                )
            )
        c.up("clusterd1", "clusterd2")

        c.run_testdrive_files("storage/01-create-sources.td")

        c.kill("materialized")
        c.up("materialized")
        c.kill("clusterd1")
        c.up("clusterd1", "clusterd2")
        c.run_testdrive_files("storage/02-after-environmentd-restart.td")

        # just kill one of the clusterd's and make sure we can recover.
        # `clusterd2` will die on its own.
        c.kill("clusterd1")
        c.run_testdrive_files("storage/03-while-clusterd-down.td")

        # Bring back both clusterd's
        c.up("clusterd1", "clusterd2")
        c.run_testdrive_files("storage/04-after-clusterd-restart.td")


def workflow_test_drop_quickstart_cluster(c: Composition) -> None:
    """Test that the quickstart cluster can be dropped"""

    c.up("materialized")

    c.sql("DROP CLUSTER quickstart CASCADE", user="mz_system", port=6877)
    c.sql(
        "CREATE CLUSTER quickstart REPLICAS (quickstart (SIZE 'scale=1,workers=1'))",
        user="mz_system",
        port=6877,
    )


def workflow_test_resource_limits(c: Composition) -> None:
    """Test resource limits in Materialize."""

    with c.override(
        Testdrive(),
        Materialized(),
    ):
        c.up("materialized", "postgres")

        c.run_testdrive_files("resources/resource-limits.td")


def configure_storage_fault_replica(c: Composition) -> list[str]:
    """Declare the external storage replica and return its native startup options."""
    c.sql(
        "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
        user="mz_system",
        port=6877,
    )
    c.sql("""
        CREATE CLUSTER storage REPLICAS (
            r1 (
                STORAGECTL ADDRESSES ['clusterd1:2100'],
                STORAGE ADDRESSES ['clusterd1:2103'],
                COMPUTECTL ADDRESSES ['clusterd1:2101'],
                COMPUTE ADDRESSES ['clusterd1:2102'],
                WORKERS 4
            )
        );
        """)
    [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
        FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
        WHERE c.name = 'storage' AND r.name = 'r1'""")
    return [
        f"--catalog-cluster-id={cluster_id}",
        f"--catalog-replica-id={replica_id}",
        *native_catalog_options(c),
    ]


def workflow_pg_snapshot_resumption(c: Composition) -> None:
    """Test PostgreSQL snapshot resumption."""

    with c.override(Testdrive(no_reset=True)), ExitStack() as stack:
        c.up("materialized", "postgres")
        options = configure_storage_fault_replica(c)
        stack.enter_context(
            c.override(
                Clusterd(
                    name="clusterd1",
                    environment_extra=["FAILPOINTS=pg_snapshot_failure=return"],
                    workers=4,
                    options=options,
                )
            )
        )
        c.up("clusterd1")

        c.run_testdrive_files("pg-snapshot-resumption/01-configure-postgres.td")
        c.run_testdrive_files("pg-snapshot-resumption/02-create-sources.td")
        c.run_testdrive_files("pg-snapshot-resumption/03-ensure-source-down.td")

        # Temporarily disabled because it is timing out.
        # TODO: Reenable when https://github.com/MaterializeInc/database-issues/issues/4145 is fixed
        # # clusterd should crash
        # c.run_testdrive_files("pg-snapshot-resumption/04-while-clusterd-down.td")

        with c.override(
            # turn off the failpoint
            Clusterd(name="clusterd1", workers=4, options=options)
        ):
            c.up("clusterd1")
            c.run_testdrive_files("pg-snapshot-resumption/05-verify-data.td")


def workflow_sink_failure(c: Composition) -> None:
    """Test specific sink failure scenarios"""

    with c.override(Testdrive(no_reset=True)), ExitStack() as stack:
        c.up("materialized", "kafka", "schema-registry")
        options = configure_storage_fault_replica(c)
        stack.enter_context(
            c.override(
                Clusterd(
                    name="clusterd1",
                    environment_extra=["FAILPOINTS=kafka_sink_creation_error=return"],
                    workers=4,
                    options=options,
                )
            )
        )
        c.up("clusterd1")

        c.run_testdrive_files("sink-failure/01-configure-sinks.td")
        c.run_testdrive_files("sink-failure/02-ensure-sink-down.td")

        with c.override(
            # turn off the failpoint
            Clusterd(name="clusterd1", workers=4, options=options)
        ):
            c.up("clusterd1")
            c.run_testdrive_files("sink-failure/03-verify-data.td")


def workflow_test_bootstrap_vars(c: Composition) -> None:
    """Test default system vars values passed with a CLI option."""

    with c.override(
        Testdrive(no_reset=True),
        Materialized(
            options=[
                "--system-parameter-default=allowed_cluster_replica_sizes='1', '2', 'oops'"
            ],
        ),
    ):
        c.up("materialized")

        c.run_testdrive_files("resources/bootstrapped-system-vars.td")

    with c.override(
        Testdrive(no_reset=True),
        Materialized(
            additional_system_parameter_defaults={
                "allowed_cluster_replica_sizes": "'1', '2', 'oops'"
            },
        ),
    ):
        c.up("materialized")
        c.run_testdrive_files("resources/bootstrapped-system-vars.td")


def workflow_test_replica_availability_zone_catalog(c: Composition) -> None:
    """Regression test for the public mz_cluster_replicas.availability_zone
    catalog column.

    That column is a BuiltinMaterializedView that reaches into the durable
    ClusterReplica JSON. The durable Managed location stores an
    `availability_zones` list, and the column surfaces it as a comma-separated
    string: the provisioned AVAILABILITY ZONES pool for a managed cluster, the
    single AVAILABILITY ZONE pin for an unmanaged one. A wrong JSON key silently
    NULLs the column for every replica.
    test/sqllogictest/singlereplica_mz_cluster_replicas.slt cannot catch this:
    its environment has no availability zones configured, so any user-specified
    AVAILABILITY ZONE is rejected and the column never goes non-NULL there. Boot
    environmentd with a configured availability-zone pool so the pin is
    accepted."""

    materialized = Materialized(
        options=[
            "--availability-zone=us-east-1a",
            "--availability-zone=us-east-1b",
            "--availability-zone=us-east-1c",
        ],
        additional_system_parameter_defaults={
            "enable_managed_cluster_availability_zones": "true",
        },
    )

    with c.override(materialized, Testdrive()):
        c.up("materialized")
        c.run_testdrive_files("resources/replica-availability-zone.td")
        c.kill("materialized")

    # Restart and re-assert: the column is recomputed from durable state on
    # boot, exercising the rebuild-from-durable concretization path too.
    with c.override(materialized, Testdrive(no_reset=True)):
        c.up("materialized")
        c.run_testdrive_files("resources/replica-availability-zone-after-restart.td")


def workflow_test_system_table_indexes(c: Composition) -> None:
    """Test system table indexes."""

    with c.override(
        Testdrive(),
        Materialized(),
    ):
        c.up("materialized", Service("testdrive", idle=True))
        c.testdrive(input=dedent("""
        $ postgres-execute connection=postgres://mz_system@materialized:6877/materialize
        SET CLUSTER TO DEFAULT;
        DROP VIEW IF EXISTS v_mz_views;
        CREATE VIEW v_mz_views AS SELECT \
            id, \
            oid, \
            schema_id, \
            name, \
            definition, \
            owner_id, \
            privileges, \
            create_sql, \
            redacted_create_sql \
        FROM mz_views;
        CREATE DEFAULT INDEX ON v_mz_views;

        > SELECT id FROM mz_indexes WHERE id like 'u%';
        u2
    """))
        c.kill("materialized")

    with c.override(
        Testdrive(no_reset=True),
        Materialized(),
    ):
        c.up("materialized", Service("testdrive", idle=True))
        c.testdrive(input=dedent("""
        > SELECT id FROM mz_indexes WHERE id like 'u%';
        u2
    """))


def workflow_test_timestamp_interval_catalog_persistence(c: Composition) -> None:
    """Test that a source with a timestamp interval that falls outside the
    current system bounds can still be loaded from the catalog on restart."""

    with c.override(
        Testdrive(),
        Materialized(),
    ):
        c.up("materialized", Service("testdrive", idle=True))
        c.testdrive(input=dedent("""
        $ postgres-execute connection=postgres://mz_system@materialized:6877/materialize
        ALTER SYSTEM SET min_timestamp_interval = '500ms';
        ALTER SYSTEM SET max_timestamp_interval = '2s';

        > CREATE SOURCE counter_750ms
          IN CLUSTER quickstart
          FROM LOAD GENERATOR COUNTER WITH (TIMESTAMP INTERVAL '750ms')

        > SELECT name FROM mz_sources WHERE name = 'counter_750ms'
        counter_750ms

        $ postgres-execute connection=postgres://mz_system@materialized:6877/materialize
        ALTER SYSTEM SET min_timestamp_interval = '1s';
    """))
        c.kill("materialized")

    # Restart materialized. The source has a 750ms timestamp interval but the
    # minimum is now 1s. Materialize should still boot successfully.
    with c.override(
        Testdrive(no_reset=True),
        Materialized(),
    ):
        c.up("materialized", Service("testdrive", idle=True))
        c.testdrive(input=dedent("""
        > SELECT name FROM mz_sources WHERE name = 'counter_750ms'
        counter_750ms
    """))


def workflow_test_replica_targeted_subscribe_abort(c: Composition) -> None:
    """
    Test that a replica-targeted SUBSCRIBE is aborted when the target
    replica disconnects.
    """

    c.up("materialized", "clusterd1", "clusterd2")

    c.sql(
        "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
        port=6877,
        user="mz_system",
    )

    c.sql("""
        CREATE CLUSTER cluster1 REPLICAS (
            replica1 (
                STORAGECTL ADDRESSES ['clusterd1:2100'],
                STORAGE ADDRESSES ['clusterd1:2103'],
                COMPUTECTL ADDRESSES ['clusterd1:2101'],
                COMPUTE ADDRESSES ['clusterd1:2102'],
                WORKERS 2
            ),
            replica2 (
                STORAGECTL ADDRESSES ['clusterd2:2100'],
                STORAGE ADDRESSES ['clusterd2:2103'],
                COMPUTECTL ADDRESSES ['clusterd2:2101'],
                COMPUTE ADDRESSES ['clusterd2:2102'],
                WORKERS 2
            )
        );
        CREATE TABLE t (a int);
        """)

    def drop_replica_with_delay() -> None:
        time.sleep(2)
        c.sql("DROP CLUSTER REPLICA cluster1.replica1;")

    dropper = Thread(target=drop_replica_with_delay)
    dropper.start()

    try:
        c.sql("""
            SET cluster = cluster1;
            SET cluster_replica = replica1;
            BEGIN;
            DECLARE c CURSOR FOR SUBSCRIBE t;
            FETCH c WITH (timeout = '5s');
            """)
    except InternalError_ as e:
        assert (
            e.diag.message_primary
            and "target replica failed or was dropped" in e.diag.message_primary
        ), e
    else:
        raise RuntimeError("SUBSCRIBE didn't return the expected error")

    dropper.join()

    def kill_replica_with_delay() -> None:
        time.sleep(2)
        c.kill("clusterd2")

    killer = Thread(target=kill_replica_with_delay)
    killer.start()

    try:
        c.sql(
            """
            SET cluster = cluster1;
            SET cluster_replica = replica2;
            BEGIN;
            DECLARE c CURSOR FOR SUBSCRIBE t;
            FETCH c WITH (timeout = '5s');
            """,
            reuse_connection=False,
        )
    except InternalError_ as e:
        assert (
            e.diag.message_primary
            and "target replica failed or was dropped" in e.diag.message_primary
        ), e
    else:
        raise RuntimeError("SUBSCRIBE didn't return the expected error")

    killer.join()


def workflow_test_replica_targeted_select_abort(c: Composition) -> None:
    """
    Test that a replica-targeted SELECT is aborted when the target
    replica disconnects.
    """

    c.up("materialized", "clusterd1", "clusterd2")

    c.sql(
        "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
        port=6877,
        user="mz_system",
    )

    c.sql("""
        CREATE CLUSTER cluster1 REPLICAS (
            replica1 (
                STORAGECTL ADDRESSES ['clusterd1:2100'],
                STORAGE ADDRESSES ['clusterd1:2103'],
                COMPUTECTL ADDRESSES ['clusterd1:2101'],
                COMPUTE ADDRESSES ['clusterd1:2102'],
                WORKERS 2
            ),
            replica2 (
                STORAGECTL ADDRESSES ['clusterd2:2100'],
                STORAGE ADDRESSES ['clusterd2:2103'],
                COMPUTECTL ADDRESSES ['clusterd2:2101'],
                COMPUTE ADDRESSES ['clusterd2:2102'],
                WORKERS 2
            )
        );
        CREATE TABLE t (a int);
        """)

    def drop_replica_with_delay() -> None:
        time.sleep(2)
        c.sql("DROP CLUSTER REPLICA cluster1.replica1;")

    dropper = Thread(target=drop_replica_with_delay)
    dropper.start()

    try:
        c.sql("""
            SET cluster = cluster1;
            SET cluster_replica = replica1;
            SELECT * FROM t AS OF 18446744073709551615;
            """)
    except InternalError_ as e:
        assert (
            e.diag.message_primary
            and "target replica failed or was dropped" in e.diag.message_primary
        ), e
    else:
        raise RuntimeError("SELECT didn't return the expected error")

    dropper.join()

    def kill_replica_with_delay() -> None:
        time.sleep(2)
        c.kill("clusterd2")

    killer = Thread(target=kill_replica_with_delay)
    killer.start()

    try:
        c.sql("""
            SET cluster = cluster1;
            SET cluster_replica = replica2;
            SELECT * FROM t AS OF 18446744073709551615;
            """)
    except InternalError_ as e:
        assert (
            e.diag.message_primary
            and "target replica failed or was dropped" in e.diag.message_primary
        ), e
    else:
        raise RuntimeError("SELECT didn't return the expected error")

    killer.join()


def workflow_test_compute_reconciliation_reuse(c: Composition) -> None:
    """
    Test that compute reconciliation reuses existing dataflows.
    """

    with c.override(
        Clusterd(name="clusterd1", workers=1),
        Clusterd(name="clusterd2", workers=1),
    ):
        c.up("materialized", "clusterd1", "clusterd2")

        c.sql(
            """
            ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;
            ALTER SYSTEM SET enable_introspection_subscribes = false;
            """,
            port=6877,
            user="mz_system",
        )

        # Helper function to get reconciliation metrics for clusterd.
        def fetch_reconciliation_metrics(process: str) -> tuple[int, int]:
            metrics = c.exec(
                process, "curl", "localhost:6878/metrics", capture=True
            ).stdout

            reused = 0
            replaced = 0
            for metric in metrics.splitlines():
                if metric.startswith(
                    "mz_compute_reconciliation_reused_dataflows_count_total"
                ):
                    reused += int(metric.split()[1])
                elif metric.startswith(
                    "mz_compute_reconciliation_replaced_dataflows_count_total"
                ):
                    replaced += int(metric.split()[1])

            return reused, replaced

        # Run a slow-path SELECT to allocate a transient ID. This ensures that
        # after the restart dataflows get different internal transient IDs
        # assigned, which is something we want reconciliation to be able to handle.
        c.sql("SELECT * FROM mz_views JOIN mz_indexes USING (id)")

        # Set up a cluster and a number of dataflows that can be reconciled.
        c.sql("""
            CREATE CLUSTER cluster1 REPLICAS (replica1 (
                STORAGECTL ADDRESSES ['clusterd1:2100'],
                STORAGE ADDRESSES ['clusterd1:2103'],
                COMPUTECTL ADDRESSES ['clusterd1:2101'],
                COMPUTE ADDRESSES ['clusterd1:2102'],
                WORKERS 1
            ));
            SET cluster = cluster1;

            -- index on table
            CREATE TABLE t1 (a int);
            CREATE DEFAULT INDEX ON t1;

            -- index on index
            CREATE VIEW v1 AS SELECT a + 1 AS a FROM t1;
            CREATE DEFAULT INDEX ON v1;

            -- index on index on index
            CREATE VIEW v2 AS SELECT a + 1 AS a FROM v1;
            CREATE DEFAULT INDEX ON v2;

            -- materialized view on table
            CREATE TABLE t2 (a int);
            CREATE MATERIALIZED VIEW mv1 AS SELECT a + 1 AS a FROM t2;

            -- materialized view on index
            CREATE MATERIALIZED VIEW mv2 AS SELECT a + 1 AS a FROM t1;

            -- materialized view on index on index
            CREATE MATERIALIZED VIEW mv3 AS SELECT a + 1 AS a FROM v1;

            -- materialized view on index on index on index
            CREATE MATERIALIZED VIEW mv4 AS SELECT a + 1 AS a FROM v2;

            -- REFRESH materialized view on table
            CREATE MATERIALIZED VIEW rmv1 WITH (REFRESH EVERY '1m') AS SELECT a + 1 AS a FROM t2;

            -- REFRESH materialized view on index
            CREATE MATERIALIZED VIEW rmv2 WITH (REFRESH EVERY '1m') AS SELECT a + 1 AS a FROM t1;

            -- REFRESH materialized view on index on index
            CREATE MATERIALIZED VIEW rmv3 WITH (REFRESH EVERY '1m') AS SELECT a + 1 AS a FROM v1;

            -- REFRESH materialized view on index on index on index
            CREATE MATERIALIZED VIEW rmv4 WITH (REFRESH EVERY '1m') AS SELECT a + 1 AS a FROM v2;

            -- REFRESH materialized view on materialized view
            CREATE MATERIALIZED VIEW rmv5 WITH (REFRESH EVERY '1m') AS SELECT a + 1 AS a FROM mv1;

            -- REFRESH materialized view on REFRESH materialized view
            CREATE MATERIALIZED VIEW rmv6 WITH (REFRESH EVERY '1m') AS SELECT a + 1 AS a FROM rmv1;

            -- materialized view on REFRESH materialized view
            CREATE MATERIALIZED VIEW mv5 AS SELECT a + 1 AS a FROM rmv1;

            -- index on REFRESH materialized view
            CREATE DEFAULT INDEX ON rmv1;
            """)

        # Replace the `mz_catalog_server` replica with an unorchestrated one so we
        # can test reconciliation of system indexes too.
        c.sql(
            """
            ALTER CLUSTER mz_catalog_server SET (MANAGED = false);
            DROP CLUSTER REPLICA mz_catalog_server.r1;
            CREATE CLUSTER REPLICA mz_catalog_server.r1 (
                STORAGECTL ADDRESSES ['clusterd2:2100'],
                STORAGE ADDRESSES ['clusterd2:2103'],
                COMPUTECTL ADDRESSES ['clusterd2:2101'],
                COMPUTE ADDRESSES ['clusterd2:2102'],
                WORKERS 1
            );
            """,
            port=6877,
            user="mz_system",
        )

        # Give the dataflows some time to make progress and get compacted.
        # This is done to trigger the bug described in database-issues#5113.
        time.sleep(10)

        # Restart environmentd to trigger a reconciliation.
        c.kill("materialized")
        c.up("materialized")

        # Perform queries to ensure reconciliation has finished.
        c.sql("""
            SET cluster = cluster1;
            SELECT * FROM v1; -- cluster1
            SHOW INDEXES;     -- mz_catalog_server
            """)

        reused, replaced = fetch_reconciliation_metrics("clusterd1")
        assert reused == 15 and replaced == 0, f"{reused=}, {replaced=}"

        reused, replaced = fetch_reconciliation_metrics("clusterd2")
        assert reused > 10 and replaced == 0, f"{reused=}, {replaced=}"


def workflow_test_compute_reconciliation_replace(c: Composition) -> None:
    """
    Test that compute reconciliation replaces changed dataflows, as well as
    dataflows transitively depending on them.

    Regression test for database-issues#8444.
    """

    with c.override(
        Clusterd(name="clusterd1", workers=1),
    ):
        c.up("materialized", "clusterd1")

        c.sql(
            """
            ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;
            ALTER SYSTEM SET enable_introspection_subscribes = false;
            """,
            port=6877,
            user="mz_system",
        )

        # Helper function to get reconciliation metrics for clusterd.
        def fetch_reconciliation_metrics(process: str) -> tuple[int, int]:
            metrics = c.exec(
                process, "curl", "localhost:6878/metrics", capture=True
            ).stdout

            reused = 0
            replaced = 0
            for metric in metrics.splitlines():
                if metric.startswith(
                    "mz_compute_reconciliation_reused_dataflows_count_total"
                ):
                    reused += int(metric.split()[1])
                elif metric.startswith(
                    "mz_compute_reconciliation_replaced_dataflows_count_total"
                ):
                    replaced += int(metric.split()[1])

            return reused, replaced

        # Set up a cluster and a number of dataflows that can be reconciled.
        c.sql("""
            CREATE CLUSTER cluster1 REPLICAS (replica1 (
                STORAGECTL ADDRESSES ['clusterd1:2100'],
                STORAGE ADDRESSES ['clusterd1:2103'],
                COMPUTECTL ADDRESSES ['clusterd1:2101'],
                COMPUTE ADDRESSES ['clusterd1:2102'],
                WORKERS 1
            ));
            SET cluster = cluster1;

            CREATE TABLE t (a int);
            CREATE INDEX idx ON t (a);

            CREATE MATERIALIZED VIEW mv AS SELECT * FROM t;

            CREATE VIEW v1 AS SELECT a + 1 AS b FROM t;
            CREATE INDEX idx1 ON v1 (b);
            CREATE VIEW v2 AS SELECT b + 1 AS c FROM v1;
            CREATE INDEX idx2 ON v2 (c);
            CREATE VIEW v3 AS SELECT c + 1 AS d FROM v2;
            CREATE INDEX idx3 ON v3 (d);

            SELECT * FROM v3;
            """)

        # Drop the index on the base table. This will change the plan of `mv1` the
        # next time it is replanned, which should cause reconciliation to replace
        # it, as well as the other dataflows that depend on `mv1`.
        c.sql("DROP INDEX idx")

        # Restart environmentd to trigger a replanning and reconciliation.
        c.kill("materialized")
        c.up("materialized")

        # Perform queries to ensure reconciliation has finished.
        c.sql("""
            SET cluster = cluster1;
            SELECT * FROM v3;
            """)

        reused, replaced = fetch_reconciliation_metrics("clusterd1")
        assert reused == 0 and replaced == 4, f"{reused=}, {replaced=}"


def workflow_test_compute_reconciliation_no_errors(c: Composition) -> None:
    """
    Test that no errors are logged during or after compute
    reconciliation.

    This is generally useful to find unknown issues, and specifically
    to verify that replicas don't send unexpected compute responses
    in the process of reconciliation.
    """

    c.up("materialized", "clusterd1")

    c.sql(
        "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
        port=6877,
        user="mz_system",
    )

    # Set up a cluster and a number of dataflows that can be reconciled.
    c.sql("""
        CREATE CLUSTER cluster1 REPLICAS (replica1 (
            STORAGECTL ADDRESSES ['clusterd1:2100'],
            STORAGE ADDRESSES ['clusterd1:2103'],
            COMPUTECTL ADDRESSES ['clusterd1:2101'],
            COMPUTE ADDRESSES ['clusterd1:2102'],
            WORKERS 2
        ));
        SET cluster = cluster1;

        -- index on table
        CREATE TABLE t1 (a int);
        CREATE DEFAULT INDEX on t1;

        -- index on view
        CREATE VIEW v AS SELECT a + 1 FROM t1;
        CREATE DEFAULT INDEX on v;

        -- materialized view on table
        CREATE TABLE t2 (a int);
        CREATE MATERIALIZED VIEW mv1 AS SELECT a + 1 FROM t2;

        -- materialized view on index
        CREATE MATERIALIZED VIEW mv2 AS SELECT a + 1 FROM t1;
        """)

    # Set up a subscribe dataflow that will be dropped during reconciliation.
    cursor = c.sql_cursor()
    cursor.execute("SET cluster = cluster1")
    cursor.execute("INSERT INTO t1 VALUES (1)")
    cursor.execute("BEGIN")
    cursor.execute("DECLARE c CURSOR FOR SUBSCRIBE t1")
    cursor.execute("FETCH 1 c")

    # Perform a query to ensure dataflows have been installed.
    c.sql("""
        SET cluster = cluster1;
        SELECT * FROM t1, v, mv1, mv2;
        """)

    # We don't have much control over compute reconciliation from here. We
    # drop a dataflow and immediately kill environmentd, in hopes of maybe
    # provoking an interesting race that way.
    c.sql("DROP MATERIALIZED VIEW mv2")

    # Restart environmentd to trigger a reconciliation.
    c.kill("materialized")
    c.up("materialized")

    # Perform a query to ensure reconciliation has finished.
    c.sql("""
        SET cluster = cluster1;
        SELECT * FROM v;
        """)

    # Verify the absence of logged errors.
    for service in ("materialized", "clusterd1"):
        p = c.invoke("logs", service, capture=True)
        for line in p.stdout.splitlines():
            assert (
                " ERROR " not in line or "repr type error" in line
            ), f"found non-repr-type ERROR in service {service}: {line}"


def workflow_test_drop_during_reconciliation(c: Composition) -> None:
    """
    Test that dropping storage and compute objects during reconciliation works.

    Regression test for database-issues#8399.
    """

    with c.override(
        Materialized(
            additional_system_parameter_defaults={
                "unsafe_enable_unsafe_functions": "true",
                "unsafe_enable_unorchestrated_cluster_replicas": "true",
            },
            support_external_clusterd=True,
        ),
        Testdrive(
            no_reset=True,
            default_timeout="30s",
        ),
    ):
        c.up(
            "materialized",
            "toxiproxy",
            Service("testdrive", idle=True),
        )

        # Set up toxi-proxies for clusterd GRPC endpoints.
        toxi_url = "http://toxiproxy:8474/proxies"
        for port in (2100, 2101):
            c.testdrive(dedent(f"""
                    $ http-request method=POST url={toxi_url} content-type=application/json
                    {{
                      "name": "clusterd_{port}",
                      "listen": "0.0.0.0:{port}",
                      "upstream": "clusterd1:{port}"
                    }}
                    """))

        # Set up a cluster with storage and compute objects that can be dropped
        # during reconciliation.
        c.sql("""
            CREATE CLUSTER cluster1 REPLICAS (replica1 (
                STORAGECTL ADDRESSES ['toxiproxy:2100'],
                STORAGE ADDRESSES ['clusterd1:2103'],
                COMPUTECTL ADDRESSES ['toxiproxy:2101'],
                COMPUTE ADDRESSES ['clusterd1:2102'],
                WORKERS 1
            ));
            """)

        [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
               FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
               WHERE c.name = 'cluster1' AND r.name = 'replica1'""")
        catalog_options = native_catalog_options(c)
        with c.override(
            Clusterd(
                name="clusterd1",
                options=[
                    f"--catalog-cluster-id={cluster_id}",
                    f"--catalog-replica-id={replica_id}",
                    *catalog_options,
                ],
                environment_extra=[
                    # Disable GRPC host checking. We are connecting through a
                    # proxy, so the host in the request URI doesn't match
                    # clusterd's fqdn.
                    "CLUSTERD_GRPC_HOST=",
                ],
            ),
        ):
            c.up("clusterd1")

            c.sql("""
                SET cluster = cluster1;

                CREATE SOURCE s FROM LOAD GENERATOR COUNTER;
                CREATE TABLE s_tbl FROM SOURCE s;
                CREATE DEFAULT INDEX on s_tbl;
                CREATE MATERIALIZED VIEW mv AS SELECT * FROM s_tbl;
                """)

            # Wait for objects to be installed on the cluster.
            c.sql("SELECT * FROM mv")

            # Sever the connection between envd and clusterd.
            for port in (2100, 2101):
                c.testdrive(dedent(f"""
                        $ http-request method=POST url={toxi_url}/clusterd_{port} content-type=application/json
                        {{"enabled": false}}
                        """))

            # Drop all objects installed on the cluster.
            c.sql("DROP SOURCE s CASCADE")

            # Restore the connection between envd and clusterd, causing a
            # reconciliation.
            for port in (2100, 2101):
                c.testdrive(dedent(f"""
                        $ http-request method=POST url={toxi_url}/clusterd_{port} content-type=application/json
                        {{"enabled": true}}
                        """))

            # Confirm the cluster is still healthy and the compute objects have
            # been dropped. We can't verify the dropping of storage objects due to
            # the lack of introspection for storage dataflows.
            c.testdrive(dedent("""
                    > SET cluster = cluster1;
                    > SELECT * FROM mz_introspection.mz_compute_exports WHERE export_id LIKE 'u%';
                    """))


def workflow_test_mz_subscriptions(c: Composition) -> None:
    """
    Test that in-progress subscriptions are reflected in
    mz_subscriptions.
    """

    c.up("materialized", "clusterd1")

    c.sql(
        "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
        port=6877,
        user="mz_system",
    )

    c.sql("""
        CREATE CLUSTER cluster1 REPLICAS (r (
            STORAGECTL ADDRESSES ['clusterd1:2100'],
            STORAGE ADDRESSES ['clusterd1:2103'],
            COMPUTECTL ADDRESSES ['clusterd1:2101'],
            COMPUTE ADDRESSES ['clusterd1:2102'],
            WORKERS 2
        ));

        CREATE TABLE t1 (a int);
        CREATE TABLE t2 (a int);
        CREATE TABLE t3 (a int);
        INSERT INTO t1 VALUES (1);
        INSERT INTO t2 VALUES (1);
        INSERT INTO t3 VALUES (1);
        """)

    def start_subscribe(table: str, cluster: str) -> Cursor:
        """Start a subscribe on the given table and cluster."""
        cursor = c.sql_cursor()
        cursor.execute(f"SET cluster = {cluster}".encode())
        cursor.execute("BEGIN")
        cursor.execute(f"DECLARE c CURSOR FOR SUBSCRIBE {table}".encode())
        cursor.execute("FETCH 1 c")
        return cursor

    def stop_subscribe(cursor: Cursor) -> None:
        """Stop a susbscribe started with `start_subscribe`."""
        cursor.execute("ROLLBACK")

    def check_mz_subscriptions(expected: list) -> None:
        """
        Check that the expected subscribes exist in mz_subscriptions.
        We identify subscribes by user, cluster, and target table only.
        We explicitly don't check the `GlobalId`, as how that is
        allocated is an implementation detail and might change in the
        future.
        """
        output = c.sql_query("""
            SELECT r.name, c.name, t.name
            FROM mz_internal.mz_subscriptions s
              JOIN mz_internal.mz_sessions e ON (e.id = s.session_id)
              JOIN mz_roles r ON (r.id = e.role_id)
              JOIN mz_clusters c ON (c.id = s.cluster_id)
              JOIN mz_tables t ON (t.id = s.referenced_object_ids[1])
            ORDER BY s.created_at
            """)
        assert output == expected, f"expected: {expected}, got: {output}"

    subscribe1 = start_subscribe("t1", "quickstart")
    check_mz_subscriptions([("materialize", "quickstart", "t1")])

    subscribe2 = start_subscribe("t2", "cluster1")
    check_mz_subscriptions(
        [
            ("materialize", "quickstart", "t1"),
            ("materialize", "cluster1", "t2"),
        ]
    )

    stop_subscribe(subscribe1)
    check_mz_subscriptions([("materialize", "cluster1", "t2")])

    subscribe3 = start_subscribe("t3", "quickstart")
    check_mz_subscriptions(
        [
            ("materialize", "cluster1", "t2"),
            ("materialize", "quickstart", "t3"),
        ]
    )

    stop_subscribe(subscribe3)
    check_mz_subscriptions([("materialize", "cluster1", "t2")])

    stop_subscribe(subscribe2)
    check_mz_subscriptions([])


def workflow_test_mv_source_sink(c: Composition) -> None:
    """
    Test that compute materialized view's "since" timestamp is at least as large as source table's "since" timestamp.

    Regression test for https://github.com/MaterializeInc/database-issues/issues/5676
    """

    c.up("materialized")

    c.sql(
        "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
        port=6877,
        user="mz_system",
    )

    # Set up a dataflow on clusterd.
    c.sql("""
        CREATE CLUSTER cluster1 REPLICAS (replica1 (
            STORAGECTL ADDRESSES ['clusterd1:2100'],
            STORAGE ADDRESSES ['clusterd1:2103'],
            COMPUTECTL ADDRESSES ['clusterd1:2101'],
            COMPUTE ADDRESSES ['clusterd1:2102'],
            WORKERS 2
        ));
        SET cluster = cluster1;
        """)

    [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
        FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
        WHERE c.name = 'cluster1' AND r.name = 'replica1'""")
    catalog_options = native_catalog_options(c)
    with c.override(
        Clusterd(
            name="clusterd1",
            workers=2,
            options=[
                f"--catalog-cluster-id={cluster_id}",
                f"--catalog-replica-id={replica_id}",
                *catalog_options,
            ],
        )
    ):
        c.up("clusterd1")

    def extract_since_ts(output: str) -> int:
        j = json.loads(output)
        (since,) = j["determination"]["since"]["elements"]
        return int(since)

    cursor = c.sql_cursor()
    cursor.execute("CREATE TABLE t (a int)")
    # Verify that there are no empty frontiers.
    cursor.execute("EXPLAIN TIMESTAMP AS JSON FOR SELECT * FROM t")
    t_since = extract_since_ts(cursor.fetchall()[0][0])

    cursor.execute("CREATE MATERIALIZED VIEW mv AS SELECT * FROM t")
    cursor.execute("EXPLAIN TIMESTAMP AS JSON FOR SELECT * FROM mv")
    mv_since = extract_since_ts(cursor.fetchall()[0][0])

    assert (
        mv_since >= t_since
    ), f'"since" timestamp of mv ({mv_since}) is less than "since" timestamp of its source table ({t_since})'


def workflow_test_query_without_default_cluster(c: Composition) -> None:
    """Test queries without a default cluster in Materialize."""

    with c.override(
        Testdrive(),
        Materialized(),
    ):
        c.up("materialized", "postgres")

        c.run_testdrive_files(
            "query-without-default-cluster/query-without-default-cluster.td",
        )


def workflow_test_clusterd_death_detection(c: Composition) -> None:
    """
    Test that environmentd notices when a clusterd becomes disconnected.

    Regression test for https://github.com/MaterializeInc/database-issues/issues/6095
    """

    with c.override(
        Clusterd(
            name="clusterd1",
            environment_extra=[
                # Disable GRPC host checking. We are connecting through a
                # proxy, so the host in the request URI doesn't match
                # clusterd's fqdn.
                "CLUSTERD_GRPC_HOST=",
            ],
        ),
    ):
        c.up(
            "materialized",
            "clusterd1",
            "toxiproxy",
            Service("testdrive", idle=True),
        )

        c.testdrive(input=dedent("""
                $ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
                ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true

                $ http-request method=POST url=http://toxiproxy:8474/proxies content-type=application/json
                {
                  "name": "clusterd1",
                  "listen": "0.0.0.0:2100",
                  "upstream": "clusterd1:2100",
                  "enabled": true
                }

                $ http-request method=POST url=http://toxiproxy:8474/proxies content-type=application/json
                {
                  "name": "clusterd2",
                  "listen": "0.0.0.0:2101",
                  "upstream": "clusterd1:2101",
                  "enabled": true
                }

                > CREATE CLUSTER cluster1 REPLICAS (replica1 (
                    STORAGECTL ADDRESSES ['toxiproxy:2100'],
                    STORAGE ADDRESSES ['clusterd1:2103'],
                    COMPUTECTL ADDRESSES ['toxiproxy:2101'],
                    COMPUTE ADDRESSES ['clusterd1:2102'],
                    WORKERS 1));

                $ sleep-is-probably-flaky-i-have-justified-my-need-with-a-comment duration="1s"

                $ http-request method=POST url=http://toxiproxy:8474/proxies/clusterd1/toxics content-type=application/json
                {
                  "name": "clusterd1",
                  "type": "timeout",
                  "attributes": {"timeout": 0}
                }

                $ http-request method=POST url=http://toxiproxy:8474/proxies/clusterd2/toxics content-type=application/json
                {
                  "name": "clusterd2",
                  "type": "timeout",
                  "attributes": {"timeout": 0}
                }
            """))
        # Should detect broken connection after a few seconds.
        time.sleep(10)
        envd = c.invoke("logs", "materialized", capture=True)
        print(envd.stdout)
        assert "replica task failed: recv error: timed out" in envd.stdout


class Metrics:
    metrics: dict[str, str]

    def __init__(self, raw: str) -> None:
        self.metrics = {}
        for line in raw.splitlines():
            key, value = line.split(maxsplit=1)
            self.metrics[key] = value

    def for_instance(self, id: str) -> "Metrics":
        new = copy(self)
        new.metrics = {
            k: v for k, v in self.metrics.items() if f'instance_id="{id}"' in k
        }
        return new

    def with_name(self, metric_name: str) -> dict[str, float]:
        items = {}
        for key, value in self.metrics.items():
            if key.startswith(metric_name):
                items[key] = float(value)
        return items

    def get_value(self, metric_name: str) -> float:
        metrics = self.with_name(metric_name)
        values = list(metrics.values())
        assert len(values) == 1
        return values[0]

    def get_summed_value(self, metric_name: str) -> float:
        metrics = self.with_name(metric_name)
        return sum(metrics.values())

    def get_command_count(self, metric: str, command_type: str) -> float:
        metrics = self.with_name(metric)
        values = [
            v for k, v in metrics.items() if f'command_type="{command_type}"' in k
        ]
        assert len(values) == 1
        return values[0]

    def get_response_count(self, metric: str, response_type: str) -> float:
        metrics = self.with_name(metric)
        values = [
            v for k, v in metrics.items() if f'response_type="{response_type}"' in k
        ]
        assert len(values) == 1
        return values[0]

    def get_replica_history_command_count(self, command_type: str) -> float:
        return self.get_command_count(
            "mz_compute_replica_history_command_count", command_type
        )

    def get_compute_controller_history_command_count(self, command_type: str) -> float:
        return self.get_command_count(
            "mz_compute_controller_history_command_count", command_type
        )

    def get_storage_controller_history_command_count(self, command_type: str) -> float:
        return self.get_command_count(
            "mz_storage_controller_history_command_count", command_type
        )

    def get_compute_commands_total(self, command_type: str) -> float:
        return self.get_command_count("mz_compute_commands_total", command_type)

    def get_compute_responses_total(self, response_type: str) -> float:
        return self.get_response_count("mz_compute_responses_total", response_type)

    def get_storage_commands_total(self, command_type: str) -> float:
        return self.get_command_count("mz_storage_commands_total", command_type)

    def get_storage_responses_total(self, response_type: str) -> float:
        return self.get_response_count("mz_storage_responses_total", response_type)

    def get_peeks_total(self, result: str) -> float:
        metrics = self.with_name("mz_compute_peeks_total")
        values = [v for k, v in metrics.items() if f'result="{result}"' in k]
        assert len(values) == 1
        return values[0]

    def get_wallclock_lag_count(self, collection_id: str) -> float | None:
        metrics = self.with_name("mz_dataflow_wallclock_lag_seconds_count")
        values = [
            v for k, v in metrics.items() if f'collection_id="{collection_id}"' in k
        ]
        assert len(values) <= 1
        return next(iter(values), None)

    def get_e2e_optimization_time(self, object_type: str) -> float:
        metrics = self.with_name("mz_optimizer_e2e_optimization_time_seconds_sum")
        values = [v for k, v in metrics.items() if f'object_type="{object_type}"' in k]
        assert len(values) == 1
        return values[0]

    def get_pgwire_message_processing_seconds(self, message_type: str) -> float:
        metrics = self.with_name("mz_pgwire_message_processing_seconds_sum")
        values = [
            v for k, v in metrics.items() if f'message_type="{message_type}"' in k
        ]
        assert len(values) == 1
        return values[0]

    def get_result_rows_first_to_last_byte_seconds(self, statement_type: str) -> float:
        metrics = self.with_name("mz_result_rows_first_to_last_byte_seconds_sum")
        values = [
            v for k, v in metrics.items() if f'statement_type="{statement_type}"' in k
        ]
        assert len(values) == 1
        return values[0]

    def get_result_rows_first_to_last_byte_seconds_count(
        self, statement_type: str
    ) -> float:
        metrics = self.with_name("mz_result_rows_first_to_last_byte_seconds_count")
        values = [
            v for k, v in metrics.items() if f'statement_type="{statement_type}"' in k
        ]
        assert len(values) == 1
        return values[0]

    def get_last_command_received(self, server_name: str) -> float:
        metrics = self.with_name("mz_cluster_server_last_command_received")
        values = [v for k, v in metrics.items() if server_name in k]
        assert len(values) == 1
        return values[0]

    def get_compute_collection_count(self, type_: str, hydrated: str) -> float:
        metrics = self.with_name("mz_compute_collection_count")
        values = [
            v
            for k, v in metrics.items()
            if f'type="{type_}"' in k and f'hydrated="{hydrated}"' in k
        ]
        assert len(values) == 1
        return values[0]


def workflow_test_replica_metrics(c: Composition) -> None:
    """Test metrics exposed by replicas."""

    with c.override(Clusterd(name="clusterd1", workers=1)):
        c.up("materialized", "clusterd1")

        def fetch_metrics() -> Metrics:
            resp = c.exec(
                "clusterd1", "curl", "localhost:6878/metrics", capture=True
            ).stdout
            return Metrics(resp)

        c.sql(
            "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
            port=6877,
            user="mz_system",
        )

        metrics = fetch_metrics()

        # The cluster should not report the time that the last command was received
        # as 0 until environmentd connects.
        assert metrics.get_last_command_received("compute") == 0
        assert metrics.get_last_command_received("storage") == 0

        before_connection_time = time.time()

        # Set up a cluster with a couple dataflows.
        c.sql("""
            CREATE CLUSTER cluster1 REPLICAS (replica1 (
                STORAGECTL ADDRESSES ['clusterd1:2100'],
                STORAGE ADDRESSES ['clusterd1:2103'],
                COMPUTECTL ADDRESSES ['clusterd1:2101'],
                COMPUTE ADDRESSES ['clusterd1:2102'],
                WORKERS 1
            ));
            SET cluster = cluster1;

            CREATE TABLE t (a int);
            INSERT INTO t SELECT generate_series(1, 10);

            CREATE INDEX idx ON t (a);
            CREATE MATERIALIZED VIEW mv AS SELECT * FROM t;

            SELECT * FROM t;
            SELECT * FROM mv;
            """)

        # Can take a few seconds, don't request the metrics too quickly
        time.sleep(2)
        # Check that expected metrics exist and have sensible values.
        metrics = fetch_metrics()

        count = metrics.get_replica_history_command_count("hello")
        assert count == 0, f"unexpected hello count: {count}"
        count = metrics.get_replica_history_command_count("create_instance")
        assert count == 1, f"unexpected create_instance count: {count}"
        count = metrics.get_replica_history_command_count("allow_compaction")
        assert count > 0, f"unexpected allow_compaction count: {count}"
        count = metrics.get_replica_history_command_count("create_dataflow")
        assert count > 0, f"unexpected create_dataflow count: {count}"
        count = metrics.get_replica_history_command_count("peek")
        assert count <= 2, f"unexpected peek count: {count}"
        count = metrics.get_replica_history_command_count("cancel_peek")
        assert count <= 2, f"unexpected cancel_peek count: {count}"
        count = metrics.get_replica_history_command_count("initialization_complete")
        assert count == 0, f"unexpected initialization_complete count: {count}"
        count = metrics.get_replica_history_command_count("update_configuration")
        assert count == 1, f"unexpected update_configuration count: {count}"

        count = metrics.get_value("mz_compute_replica_history_dataflow_count")
        assert count >= 2, f"unexpected dataflow count: {count}"

        maintenance = metrics.get_value("mz_arrangement_maintenance_seconds_total")
        assert (
            maintenance > 0
        ), f"unexpected arrangement maintenance time: {maintenance}"

        mv_correction_insertions = metrics.get_value(
            "mz_persist_sink_correction_insertions_total"
        )
        assert (
            mv_correction_insertions > 0
        ), f"unexpected persist sink correction insertions: {mv_correction_insertions}"
        mv_correction_cap_increases = metrics.get_value(
            "mz_persist_sink_correction_capacity_increases_total"
        )
        assert (
            mv_correction_cap_increases > 0
        ), f"unexpected persist sink correction capacity increases: {mv_correction_cap_increases}"
        mv_correction_max_len_per_worker = metrics.get_value(
            "mz_persist_sink_correction_max_per_sink_worker_len_updates"
        )
        assert (
            mv_correction_max_len_per_worker > 0
        ), f"unexpected persist max correction len per worker: {mv_correction_max_len_per_worker}"
        mv_correction_max_cap_per_worker = metrics.get_value(
            "mz_persist_sink_correction_max_per_sink_worker_capacity_updates"
        )
        assert (
            mv_correction_max_cap_per_worker > 0
        ), f"unexpected persist sink max correction capacity per worker: {mv_correction_max_cap_per_worker}"

        assert metrics.get_last_command_received("compute") >= before_connection_time

        # The metric must stay fresh on a healthy but idle connection, kept current by CTP
        # keepalives even when no commands are flowing. Otherwise the
        # `clusterd-not-receiving-commands` alert false-positives on healthy clusters (CLU-103).
        idle_seconds = 10
        time.sleep(idle_seconds)
        metrics = fetch_metrics()
        for server in ("compute", "storage"):
            staleness = time.time() - metrics.get_last_command_received(server)
            assert staleness < idle_seconds, (
                f"{server} last_command_received is stale ({staleness:.1f}s old) on an idle "
                "but healthy connection; keepalives should keep it fresh"
            )

        count = metrics.get_compute_collection_count("log", "0")
        assert count == 0, "unexpected number of unhydrated log collections"
        count = metrics.get_compute_collection_count("log", "1")
        assert count > 0, "unexpected number of hydrated log collections"
        count = metrics.get_compute_collection_count("user", "0")
        assert count == 0, "unexpected number of unhydrated user collections"
        count = metrics.get_compute_collection_count("user", "1")
        assert count == 2, "unexpected number of hydrated user collections"

        # Check that collection metrics update when collections are dropped.
        c.sql("""
            DROP INDEX idx;
            DROP MATERIALIZED VIEW mv;
            """)

        time.sleep(2)
        metrics = fetch_metrics()

        count = metrics.get_compute_collection_count("user", "0")
        assert count == 0, "unexpected number of unhydrated user collections"
        count = metrics.get_compute_collection_count("user", "1")
        assert count == 0, "unexpected number of hydrated user collections"


def workflow_test_compute_controller_metrics(c: Composition) -> None:
    """Test metrics exposed by the compute controller."""

    c.up("materialized", Service("testdrive", idle=True))

    def fetch_metrics() -> Metrics:
        resp = c.exec(
            "materialized", "curl", "localhost:6878/metrics", capture=True
        ).stdout
        return Metrics(resp).for_instance("u2")

    # Set up a cluster with a couple dataflows.
    c.sql("""
        CREATE CLUSTER test MANAGED, SIZE 'scale=1,workers=1';
        SET cluster = test;

        CREATE TABLE t (a int);
        INSERT INTO t SELECT generate_series(1, 10);

        CREATE INDEX idx ON t (a);
        CREATE MATERIALIZED VIEW mv AS SELECT * FROM t;

        SELECT * FROM t;
        SELECT * FROM mv;
        """)

    index_id = c.sql_query("SELECT id FROM mz_indexes WHERE name = 'idx'")[0][0]
    mv_id = c.sql_query("SELECT id FROM mz_materialized_views WHERE name = 'mv'")[0][0]

    # Wait a bit to let the controller refresh its metrics.
    time.sleep(2)

    # Check that expected metrics exist and have sensible values.
    metrics = fetch_metrics()

    # mz_compute_commands_total
    count = metrics.get_compute_commands_total("hello")
    assert count == 1, f"got {count}"
    count = metrics.get_compute_commands_total("create_instance")
    assert count == 1, f"got {count}"
    count = metrics.get_compute_commands_total("allow_compaction")
    assert count > 0, f"got {count}"
    count = metrics.get_compute_commands_total("create_dataflow")
    assert count >= 3, f"got {count}"
    count = metrics.get_compute_commands_total("peek")
    assert count == 2, f"got {count}"
    count = metrics.get_compute_commands_total("cancel_peek")
    assert count == 2, f"got {count}"
    count = metrics.get_compute_commands_total("initialization_complete")
    assert count == 1, f"got {count}"
    count = metrics.get_compute_commands_total("update_configuration")
    assert count == 1, f"got {count}"
    count = metrics.get_compute_commands_total("schedule")
    assert count > 0, f"got {count}"
    count = metrics.get_compute_commands_total("allow_writes")
    assert count >= 1, f"got {count}"

    # mz_compute_responses_total
    count = metrics.get_compute_responses_total("frontiers")
    assert count > 0, f"got {count}"
    count = metrics.get_compute_responses_total("peek_response")
    assert count == 2, f"got {count}"
    count = metrics.get_compute_responses_total("subscribe_response")
    assert count >= 0, f"got {count}"
    count = metrics.get_compute_responses_total("status")
    assert count == 0, f"got {count}"

    count = metrics.get_value("mz_compute_command_message_bytes_total")
    assert count > 0, f"got {count}"
    count = metrics.get_value("mz_compute_response_message_bytes_total")
    assert count > 0, f"got {count}"
    count = metrics.get_value("mz_compute_controller_replica_count")
    assert count == 1, f"got {count}"
    count = metrics.get_value("mz_compute_controller_collection_count")
    assert count > 0, f"got {count}"
    count = metrics.get_value("mz_compute_controller_collection_unscheduled_count")
    assert count == 0, f"got {count}"
    count = metrics.get_value("mz_compute_controller_peek_count")
    assert count == 0, f"got {count}"
    count = metrics.get_value("mz_compute_controller_subscribe_count")
    assert count > 0, f"got {count}"
    count = metrics.get_value("mz_compute_controller_command_queue_size")
    assert count < 10, f"got {count}"
    send_count = metrics.get_value("mz_compute_controller_response_send_count")
    assert send_count > 10, f"got {send_count}"
    recv_count = metrics.get_value("mz_compute_controller_response_recv_count")
    assert recv_count > 10, f"got {recv_count}"
    # recv within 50% of send: channel invariant gives recv <= send, and we
    # want the controller to have drained at least half of what was sent.
    assert recv_count >= send_count / 2, f"got {send_count}, {recv_count}"
    count = metrics.get_value("mz_compute_controller_hydration_queue_size")
    assert count == 0, f"got {count}"

    # mz_compute_controller_history_command_count
    count = metrics.get_compute_controller_history_command_count("hello")
    assert count == 1, f"got {count}"
    count = metrics.get_compute_controller_history_command_count("create_instance")
    assert count == 1, f"got {count}"
    count = metrics.get_compute_controller_history_command_count("allow_compaction")
    assert count > 0, f"got {count}"
    count = metrics.get_compute_controller_history_command_count("create_dataflow")
    assert count > 0, f"got {count}"
    count = metrics.get_compute_controller_history_command_count("peek")
    assert count <= 2, f"got {count}"
    count = metrics.get_compute_controller_history_command_count("cancel_peek")
    assert count <= 2, f"got {count}"
    count = metrics.get_compute_controller_history_command_count(
        "initialization_complete"
    )
    assert count == 1, f"got {count}"
    count = metrics.get_compute_controller_history_command_count("update_configuration")
    assert count == 1, f"got {count}"
    count = metrics.get_compute_controller_history_command_count("allow_writes")
    assert count > 0, f"got {count}"

    count = metrics.get_value("mz_compute_controller_history_dataflow_count")
    assert count >= 2, f"got {count}"

    # mz_compute_peeks_total
    count = metrics.get_peeks_total("rows") + metrics.get_peeks_total("rows_stashed")
    assert count == 2, f"got {count}"
    count = metrics.get_peeks_total("error")
    assert count == 0, f"got {count}"
    count = metrics.get_peeks_total("canceled")
    assert count == 0, f"got {count}"

    count = metrics.get_value("mz_compute_controller_connected_replica_count")
    assert count == 1, f"got {count}"
    count = metrics.get_value("mz_compute_controller_replica_connects_total")
    assert count == 1, f"got {count}"
    duration = metrics.get_value(
        "mz_compute_controller_replica_connect_wait_time_seconds_total"
    )
    assert duration > 0, f"got {duration}"

    # mz_dataflow_wallclock_lag_seconds_count
    count = metrics.get_wallclock_lag_count(index_id)
    assert count, f"got {count}"
    count = metrics.get_wallclock_lag_count(mv_id)
    assert count, f"got {count}"

    # Drop the dataflows.
    c.sql("""
        DROP INDEX idx;
        DROP MATERIALIZED VIEW mv;
        """)

    # Wait for the controller to asynchronously drop the dataflows and update
    # metrics. We can inspect the controller's view of things in
    # `mz_frontiers`, which is updated at the same time as these metrics are.
    c.testdrive(input=dedent("""
            > SELECT *
              FROM mz_internal.mz_frontiers
              WHERE object_id LIKE 'u%'
            """))

    # Check that the per-collection metrics have been cleaned up.
    metrics = fetch_metrics()
    assert metrics.get_wallclock_lag_count(index_id) is None
    assert metrics.get_wallclock_lag_count(mv_id) is None


def workflow_test_response_count_survives_replica_replacement(
    c: Composition,
) -> None:
    """Test that response_{send,recv}_count metrics survive replica drops."""

    c.up("materialized")

    def fetch_metrics() -> Metrics:
        resp = c.exec(
            "materialized", "curl", "localhost:6878/metrics", capture=True
        ).stdout
        return Metrics(resp).for_instance("u2")

    c.sql("""
        CREATE CLUSTER test MANAGED, SIZE 'scale=1,workers=1';
        SET cluster = test;
        CREATE TABLE t (a int);
        INSERT INTO t SELECT generate_series(1, 10);
        CREATE INDEX idx ON t (a);
        SELECT * FROM t;
        """)
    time.sleep(2)

    metrics = fetch_metrics()
    send_before = metrics.get_value("mz_compute_controller_response_send_count")
    recv_before = metrics.get_value("mz_compute_controller_response_recv_count")
    assert send_before > 0, f"got {send_before}"
    assert recv_before > 0, f"got {recv_before}"

    c.sql("ALTER CLUSTER test SET (SIZE 'scale=1,workers=2')")
    time.sleep(2)

    metrics = fetch_metrics()
    assert len(metrics.with_name("mz_compute_controller_response_send_count")) > 0
    assert len(metrics.with_name("mz_compute_controller_response_recv_count")) > 0

    c.sql("""
        SET cluster = test;
        INSERT INTO t SELECT generate_series(11, 20);
        SELECT * FROM t;
        """)
    time.sleep(2)

    metrics = fetch_metrics()
    send_after = metrics.get_value("mz_compute_controller_response_send_count")
    recv_after = metrics.get_value("mz_compute_controller_response_recv_count")
    assert send_after > send_before, f"got {send_before} -> {send_after}"
    assert recv_after > recv_before, f"got {recv_before} -> {recv_after}"

    c.sql("DROP CLUSTER test CASCADE")


def workflow_test_storage_controller_metrics(c: Composition) -> None:
    """Test metrics exposed by the storage controller."""

    c.up(
        "materialized",
        "kafka",
        "schema-registry",
        Service("testdrive", idle=True),
    )

    def fetch_metrics() -> Metrics:
        resp = c.exec(
            "materialized", "curl", "localhost:6878/metrics", capture=True
        ).stdout
        return Metrics(resp)

    # Set up a cluster with a couple storage objects.
    c.testdrive(dedent("""
            $ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
            ALTER SYSTEM SET enable_alter_table_add_column = true

            > CREATE CLUSTER test SIZE 'scale=1,workers=1'
            > SET cluster = test

            > CREATE TABLE t (a int)
            > INSERT INTO t VALUES (1)

            > CREATE TABLE t_alter (a int)
            > INSERT INTO t_alter VALUES (1)
            > ALTER TABLE t_alter ADD COLUMN b int

            > CREATE MATERIALIZED VIEW mv AS SELECT * FROM t

            > CREATE SOURCE src FROM LOAD GENERATOR COUNTER
            > CREATE TABLE src_tbl FROM SOURCE src

            > CREATE CONNECTION kafka_conn
                TO KAFKA (BROKER '${testdrive.kafka-addr}', SECURITY PROTOCOL PLAINTEXT)
            > CREATE CONNECTION csr_conn
                TO CONFLUENT SCHEMA REGISTRY (URL '${testdrive.schema-registry-url}')
            > CREATE SINK snk FROM t
                INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-snk-${testdrive.seed}')
                FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
                ENVELOPE DEBEZIUM

            > SELECT count(*) > 0 FROM t
            true
            > SELECT count(*) > 0 FROM t_alter
            true
            > SELECT count(*) > 0 FROM mv
            true
            > SELECT count(*) > 0 FROM src_tbl
            true
            """))

    table1_id = c.sql_query("SELECT id FROM mz_tables WHERE name = 't'")[0][0]
    table2_id = c.sql_query("SELECT id FROM mz_tables WHERE name = 't_alter'")[0][0]
    mv_id = c.sql_query("SELECT id FROM mz_materialized_views WHERE name = 'mv'")[0][0]
    source_id = c.sql_query("SELECT id FROM mz_sources WHERE name = 'src'")[0][0]
    sink_id = c.sql_query("SELECT id FROM mz_sinks WHERE name = 'snk'")[0][0]

    # Wait a bit to let the controller refresh its metrics.
    time.sleep(2)

    # Check that expected metrics exist and have sensible values.
    metrics = fetch_metrics()
    metrics_u2 = metrics.for_instance("u2")
    metrics_ux = metrics.for_instance("")

    # mz_storage_commands_total
    count = metrics_u2.get_storage_commands_total("hello")
    assert count == 1, f"got {count}"
    count = metrics_u2.get_storage_commands_total("initialization_complete")
    assert count == 1, f"got {count}"
    count = metrics_u2.get_storage_commands_total("allow_writes")
    assert count == 1, f"got {count}"
    count = metrics_u2.get_storage_commands_total("update_configuration")
    assert count == 1, f"got {count}"
    count = metrics_u2.get_storage_commands_total("run_ingestion")
    assert count == 2, f"got {count}"
    count = metrics_u2.get_storage_commands_total("allow_compaction")
    assert count > 0, f"got {count}"
    count = metrics_u2.get_storage_commands_total("run_sink")
    assert count == 1, f"got {count}"

    # mz_storage_responses_total
    count = metrics_u2.get_storage_responses_total("frontier_upper")
    assert count > 0, f"got {count}"
    count = metrics_u2.get_storage_responses_total("status_update")
    assert count > 0, f"got {count}"

    count = metrics_u2.get_value("mz_storage_command_message_bytes_total")
    assert count > 0, f"got {count}"
    count = metrics_u2.get_value("mz_storage_response_message_bytes_total")
    assert count > 0, f"got {count}"

    # mz_storage_controller_history_command_count
    count = metrics_u2.get_storage_controller_history_command_count("hello")
    assert count == 1, f"got {count}"
    count = metrics_u2.get_storage_controller_history_command_count("allow_compaction")
    assert count > 0, f"got {count}"
    count = metrics_u2.get_storage_controller_history_command_count("run_ingestion")
    assert count == 1, f"got {count}"
    count = metrics_u2.get_storage_controller_history_command_count("run_sink")
    assert count == 1, f"got {count}"
    count = metrics_u2.get_storage_controller_history_command_count(
        "initialization_complete"
    )
    assert count == 1, f"got {count}"
    count = metrics_u2.get_storage_controller_history_command_count(
        "update_configuration"
    )
    assert count == 1, f"got {count}"
    count = metrics_u2.get_storage_controller_history_command_count("allow_writes")
    assert count == 1, f"got {count}"

    count = metrics_u2.get_value("mz_storage_controller_connected_replica_count")
    assert count == 1, f"got {count}"
    count = metrics_u2.get_value("mz_storage_controller_replica_connects_total")
    assert count == 1, f"got {count}"
    duration = metrics_u2.get_value(
        "mz_storage_controller_replica_connect_wait_time_seconds_total"
    )
    assert duration > 0, f"got {duration}"

    # mz_dataflow_wallclock_lag_seconds_count
    count = metrics_ux.get_wallclock_lag_count(table1_id)
    assert count, f"got {count}"
    count = metrics_ux.get_wallclock_lag_count(table2_id)
    assert count, f"got {count}"
    count = metrics_ux.get_wallclock_lag_count(mv_id)
    assert count, f"got {count}"
    count = metrics_u2.get_wallclock_lag_count(source_id)
    assert count, f"got {count}"
    count = metrics_u2.get_wallclock_lag_count(sink_id)
    assert count, f"got {count}"

    # Drop the storage objects.
    c.sql("""
        DROP sink snk;
        DROP SOURCE src CASCADE;
        DROP MATERIALIZED VIEW mv;
        DROP TABLE t;
        DROP TABLE t_alter;
        """)

    # Wait a bit to let the controller refresh its metrics.
    time.sleep(2)

    # Check that the per-collection metrics have been cleaned up.
    metrics = fetch_metrics()
    metrics_u2 = metrics.for_instance("u2")
    metrics_ux = metrics.for_instance("")

    assert metrics_ux.get_wallclock_lag_count(table1_id) is None
    assert metrics_ux.get_wallclock_lag_count(table2_id) is None
    assert metrics_ux.get_wallclock_lag_count(mv_id) is None
    assert metrics_u2.get_wallclock_lag_count(source_id) is None
    assert metrics_u2.get_wallclock_lag_count(sink_id) is None


def workflow_test_optimizer_metrics(c: Composition) -> None:
    """Test metrics exposed by the optimizer."""

    c.up("materialized")

    def fetch_metrics() -> Metrics:
        resp = c.exec(
            "materialized", "curl", "localhost:6878/metrics", capture=True
        ).stdout
        return Metrics(resp)

    # Run optimizations for different object types.
    c.sql("""
        CREATE TABLE t (a int);

        -- view
        CREATE VIEW v AS SELECT a + 1 FROM t;
        -- index
        CREATE INDEX i ON t (a);
        -- materialized view
        CREATE MATERIALIZED VIEW m AS SELECT a + 1 FROM t;
        -- fast-path peek
        SELECT * FROM t;
        -- slow-path peek;
        SELECT count(*) FROM t JOIN v ON (true);
        -- subscribe
        SUBSCRIBE (SELECT 1);
        """)

    # Check that expected metrics exist and have sensible values.
    metrics = fetch_metrics()

    # mz_optimizer_e2e_optimization_time_seconds
    time = metrics.get_e2e_optimization_time("view")
    assert 0 < time < 10, f"got {time}"
    time = metrics.get_e2e_optimization_time("index")
    assert 0 < time < 10, f"got {time}"
    time = metrics.get_e2e_optimization_time("materialized_view")
    assert 0 < time < 10, f"got {time}"
    time = metrics.get_e2e_optimization_time("peek:fast_path")
    assert 0 < time < 10, f"got {time}"
    time = metrics.get_e2e_optimization_time("peek:slow_path")
    assert 0 < time < 10, f"got {time}"
    time = metrics.get_e2e_optimization_time("subscribe")
    assert 0 < time < 10, f"got {time}"


def workflow_test_pgwire_metrics(c: Composition) -> None:
    """Test metrics collected in the Adapter frontend, i.e., `pgwire.rs`"""

    def fetch_metrics() -> Metrics:
        resp = c.exec(
            "materialized", "curl", "localhost:6878/metrics", capture=True
        ).stdout
        return Metrics(resp)

    with c.override(
        Testdrive(no_reset=True),
    ):
        c.up("materialized", Service("testdrive", idle=True))

        c.sql("""
            CREATE TABLE t (a int);
            INSERT INTO t VALUES (7);

            SELECT * FROM t;

            CREATE INDEX i ON t (a);

            SELECT * FROM t;
            """)
        metrics = fetch_metrics()

        # `c.sql` above uses the Simple Query protocol.
        time = metrics.get_pgwire_message_processing_seconds("query")
        assert 0 < time < 10, f"got {time}"

        # Testdrive uses the Extended Query protocol.
        c.testdrive(input=dedent("""
                > SELECT * FROM t;
                7
                """))
        metrics = fetch_metrics()

        time = metrics.get_pgwire_message_processing_seconds("parse")
        assert 0 < time < 10, f"got {time}"
        time = metrics.get_pgwire_message_processing_seconds("bind")
        assert 0 < time < 10, f"got {time}"
        time = metrics.get_pgwire_message_processing_seconds("execute")
        assert 0 < time < 10, f"got {time}"

        time = metrics.get_value("mz_parse_seconds_sum")
        assert 0 < time < 10, f"got {time}"

        rrftlbs_select_1 = metrics.get_result_rows_first_to_last_byte_seconds("select")
        assert 0 < rrftlbs_select_1 < 10, f"got {time}"

        # We run a SELECT (as a Simple Query), and then expect the metric to have increased.
        c.sql("""
            SELECT * FROM t;
            """)
        metrics = fetch_metrics()
        rrftlbs_select_2 = metrics.get_result_rows_first_to_last_byte_seconds("select")
        assert rrftlbs_select_2 > rrftlbs_select_1, f"got {rrftlbs_select_2}"

        # We run a SELECT (as an Extended Query via Testdrive), and then expect the metric to have increased.
        c.testdrive(input=dedent("""
                > SELECT * FROM t;
                7
                """))
        metrics = fetch_metrics()
        rrftlbs_select_3 = metrics.get_result_rows_first_to_last_byte_seconds("select")
        assert rrftlbs_select_3 > rrftlbs_select_2, f"got {rrftlbs_select_3}"

        c.sql("""
            INSERT INTO t VALUES (8);
            """)

        # Declare a cursor and fetch 1 row. The SELECT will have 2 result rows in total, so the metric should _not_
        # change after fetching just 1 row.
        c.sql("""
            BEGIN;
            DECLARE c1 CURSOR FOR (SELECT * FROM t);
            FETCH 1 c1;
            """)
        metrics = fetch_metrics()
        rrftlbs_select_4 = metrics.get_result_rows_first_to_last_byte_seconds("select")
        assert (
            rrftlbs_select_4 == rrftlbs_select_3
        ), f"got {rrftlbs_select_4} vs. {rrftlbs_select_3}"

        # Still no change after one more FETCH, because we need to read _past_ the last row.
        # (This is a separate session.)
        c.sql("""
            BEGIN;
            DECLARE c2 CURSOR FOR (SELECT * FROM t);
            FETCH 1 c2;
            FETCH 1 c2;
            """)
        metrics = fetch_metrics()
        rrftlbs_select_5 = metrics.get_result_rows_first_to_last_byte_seconds("select")
        assert (
            rrftlbs_select_5 == rrftlbs_select_4
        ), f"got {rrftlbs_select_5} vs. {rrftlbs_select_4}"

        # Now it should change, because we consume all the rows, and then try to consume one more, so the cursor ends.
        c.sql("""
            BEGIN;
            DECLARE c3 CURSOR FOR (SELECT * FROM t);
            FETCH 1 c3;
            FETCH 1 c3;
            FETCH 1 c3;
            """)
        metrics = fetch_metrics()
        rrftlbs_select_6 = metrics.get_result_rows_first_to_last_byte_seconds("select")
        assert (
            rrftlbs_select_6 > rrftlbs_select_5
        ), f"got {rrftlbs_select_6} vs. {rrftlbs_select_5}"

        # FETCH ALL
        c.sql("""
            BEGIN;
            DECLARE c4 CURSOR FOR (SELECT * FROM t);
            FETCH ALL c4;
            """)
        metrics = fetch_metrics()
        rrftlbs_select_7 = metrics.get_result_rows_first_to_last_byte_seconds("select")
        assert (
            rrftlbs_select_7 > rrftlbs_select_6
        ), f"got {rrftlbs_select_7} vs. {rrftlbs_select_6}"

        # Regression: extra FETCHes on an already-exhausted cursor must NOT re-observe the metric.
        # Before the fix, each extra FETCH would record an additional observation with an
        # ever-growing duration (wall-clock time since the original first row).
        count_before = metrics.get_result_rows_first_to_last_byte_seconds_count(
            "select"
        )
        c.sql("""
            BEGIN;
            DECLARE c4b CURSOR FOR (SELECT * FROM t);
            FETCH 1 c4b;
            FETCH 1 c4b;
            FETCH 1 c4b;
            FETCH 1 c4b;
            FETCH 1 c4b;
            """)
        metrics = fetch_metrics()
        count_after = metrics.get_result_rows_first_to_last_byte_seconds_count("select")
        assert count_after == count_before + 1, (
            f"extra FETCHes on exhausted cursor should add exactly 1 observation, "
            f"got {count_after - count_before}"
        )

        # SUBSCRIBE should show up if it's on a constant collection.
        # We need two FETCHes, because the first one won't observe that there are no more rows, due to
        # `ExecuteTimeout::WaitOnce`.
        c.sql(
            """
            CREATE VIEW v1 AS SELECT 3;
            BEGIN;
            DECLARE c5 CURSOR FOR SUBSCRIBE (SELECT * FROM v1);
            FETCH ALL c5;
            FETCH ALL c5;
            """,
            reuse_connection=False,
        )
        metrics = fetch_metrics()
        rrftlbs_subscribe_1 = metrics.get_result_rows_first_to_last_byte_seconds(
            "subscribe"
        )
        assert 0 < rrftlbs_subscribe_1 < 10, f"got {rrftlbs_subscribe_1}"

        # ... and should increase
        c.sql(
            """
            BEGIN;
            DECLARE c6 CURSOR FOR SUBSCRIBE (SELECT * FROM v1);
            FETCH ALL c6;
            FETCH ALL c6;
            """,
            reuse_connection=False,
        )
        metrics = fetch_metrics()
        rrftlbs_subscribe_2 = metrics.get_result_rows_first_to_last_byte_seconds(
            "subscribe"
        )
        assert (
            rrftlbs_subscribe_2 > rrftlbs_subscribe_1
        ), f"got {rrftlbs_subscribe_2} vs. {rrftlbs_subscribe_1}"

        # Regression: a third FETCH ALL on a constant SUBSCRIBE that's already exhausted
        # should not re-observe the metric.
        subscribe_count_before = (
            metrics.get_result_rows_first_to_last_byte_seconds_count("subscribe")
        )
        c.sql(
            """
            BEGIN;
            DECLARE c6b CURSOR FOR SUBSCRIBE (SELECT * FROM v1);
            FETCH ALL c6b;
            FETCH ALL c6b;
            FETCH ALL c6b;
            """,
            reuse_connection=False,
        )
        metrics = fetch_metrics()
        subscribe_count_after = (
            metrics.get_result_rows_first_to_last_byte_seconds_count("subscribe")
        )
        assert subscribe_count_after == subscribe_count_before + 1, (
            f"extra FETCH ALL on exhausted SUBSCRIBE should add exactly 1 observation, "
            f"got {subscribe_count_after - subscribe_count_before}"
        )

        # Re-capture baseline after c6b added an observation to the histogram sum.
        rrftlbs_subscribe_2 = metrics.get_result_rows_first_to_last_byte_seconds(
            "subscribe"
        )

        # Shouldn't increase for a non-const SUBSCRIBE, because there is no last row, ever.
        c.sql(
            """
            BEGIN;
            DECLARE c7 CURSOR FOR SUBSCRIBE (SELECT * FROM t);
            FETCH ALL c7;
            FETCH ALL c7 WITH (TIMEOUT = INTERVAL '1500 milliseconds');
            """,
            reuse_connection=False,
        )
        metrics = fetch_metrics()
        rrftlbs_subscribe_3 = metrics.get_result_rows_first_to_last_byte_seconds(
            "subscribe"
        )
        assert (
            rrftlbs_subscribe_3 == rrftlbs_subscribe_2
        ), f"got {rrftlbs_subscribe_3} vs. {rrftlbs_subscribe_2}"


def workflow_test_metrics_retention_across_restart(c: Composition) -> None:
    """
    Test that sinces of retained-metrics objects are held back across
    restarts of environmentd.
    """

    # There are three kinds of retained-metrics objects currently:
    #  * tables (like `mz_cluster_replicas`)
    #  * indexes (like `mz_cluster_replicas_ind`)

    # Generally, metrics tables are indexed in `mz_catalog_server` and
    # not indexed in the `quickstart` cluster, so we can use that to
    # collect the `since` frontiers we want.
    def collect_sinces() -> tuple[int, int]:
        with c.sql_cursor() as cur:
            cur.execute("SET cluster = default;")
            cur.execute("EXPLAIN TIMESTAMP FOR SELECT * FROM mz_cluster_replicas;")
            explain = cur.fetchall()[0][0]
        table_since = parse_since_from_explain(explain)

        with c.sql_cursor() as cur:
            cur.execute("SET cluster = mz_catalog_server;")
            cur.execute("EXPLAIN TIMESTAMP FOR SELECT * FROM mz_cluster_replicas;")
            explain = cur.fetchall()[0][0]
        index_since = parse_since_from_explain(explain)

        return table_since, index_since

    def parse_since_from_explain(explain: str) -> int:
        since_line = re.compile(r"\s*read frontier:\[(?P<since>\d+) \(.+\)\]")
        for line in explain.splitlines():
            if match := since_line.match(line):
                return int(match.group("since"))

        raise AssertionError(f"since not found in explain: {explain}")

    def validate_since(since: int, name: str) -> None:
        now = datetime.now(UTC)
        dt = datetime.fromtimestamp(since / 1000.0, UTC)
        diff = now - dt

        # This env was just created, so the since should be recent.
        assert (
            diff.days < 30
        ), f"{name} greater than expected (since={since}, diff={diff})"

    c.up("materialized")

    table_since1, index_since1 = collect_sinces()
    validate_since(table_since1, "table_since1")
    validate_since(index_since1, "index_since1")

    # Restart Materialize.
    c.kill("materialized")
    c.up("materialized")

    # The env has been up for less than 30d, so the since should not have
    # changed.
    table_since2, index_since2 = collect_sinces()
    assert (
        table_since1 == table_since2
    ), f"table sinces did not match {table_since1} vs {table_since2})"
    assert (
        index_since1 == index_since2
    ), f"index sinces did not match {index_since1} vs {index_since2})"


def find_proxy_port(logs: str, cluster_id: str, port_name: str) -> int | None:
    """Extract a proxy port from the given logs."""

    RE_PROXY_LINE = re.compile(
        rf".*INFO mz_orchestrator_process: cluster-{cluster_id}-replica-.*:"
        rf" {port_name} tcp proxy listening on 0.0.0.0:(?P<port>\d+)"
    )

    for line in logs.splitlines():
        if match := RE_PROXY_LINE.match(line):
            return int(match.group("port"))

    return None


def workflow_test_workload_class_in_metrics(c: Composition) -> None:
    """
    Test that setting the cluster workload class correctly reflects in metrics
    exposed by envd and clusterd.
    """

    RE_WORKLOAD_CLASS_LABEL = re.compile(r'workload_class="(?P<value>\w+)"')

    c.up("materialized")

    # Create a cluster and wait for it to come up.
    c.sql("""
        CREATE CLUSTER test SIZE 'scale=1,workers=1';
        SET cluster = test;
        SELECT * FROM mz_introspection.mz_dataflow_operators;
        """)

    # Find the internal-http port of the test cluster.
    cluster_id = c.sql_query("SELECT id FROM mz_clusters WHERE name = 'test'")[0][0]
    logs = c.invoke("logs", "materialized", capture=True).stdout
    clusterd_port = find_proxy_port(logs, cluster_id, "internal-http")

    def check_workload_class(expected: str | None):
        """
        Assert that metrics on both envd and clusterd are labeled with the
        given expected workload class.
        """

        # Sleep a bit to give workload class changes time to propagate.
        time.sleep(1)

        envd_metrics = c.exec(
            "materialized", "curl", "localhost:6878/metrics", capture=True
        ).stdout
        clusterd_metrics = c.exec(
            "materialized", "curl", f"localhost:{clusterd_port}/metrics", capture=True
        ).stdout

        envd_classes = {
            m.group("value") for m in RE_WORKLOAD_CLASS_LABEL.finditer(envd_metrics)
        }
        clusterd_classes = {
            m.group("value") for m in RE_WORKLOAD_CLASS_LABEL.finditer(clusterd_metrics)
        }

        if expected is None:
            assert (
                not envd_classes
            ), f"envd: expected no workload classes, found {envd_classes}"
            assert (
                not clusterd_classes
            ), f"clusterd: expected no workload classes, found {clusterd_classes}"
        else:
            assert envd_classes == {
                expected
            }, f"envd: expected workload class '{expected}', found {envd_classes}"
            assert clusterd_classes == {
                expected
            }, f"clusterd: expected workload class '{expected}', found {clusterd_classes}"

    check_workload_class(None)

    c.sql(
        "ALTER CLUSTER test SET (WORKLOAD CLASS 'production')",
        port=6877,
        user="mz_system",
    )

    check_workload_class("production")

    c.sql(
        "ALTER CLUSTER test SET (WORKLOAD CLASS 'staging')",
        port=6877,
        user="mz_system",
    )

    check_workload_class("staging")

    c.sql(
        "ALTER CLUSTER test RESET (WORKLOAD CLASS)",
        port=6877,
        user="mz_system",
    )

    check_workload_class(None)


def workflow_test_cluster_http_proxy(c: Composition) -> None:
    """
    Test that the HTTP proxy in environmentd correctly forwards requests to clusterd.

    This test verifies that metrics fetched through the environmentd HTTP proxy
    match metrics fetched directly from clusterd's internal HTTP endpoint.
    """

    c.up("materialized")

    # Create a managed cluster and wait for it to come up.
    c.sql("""
        CREATE CLUSTER test SIZE 'scale=1,workers=1';
        SET cluster = test;
        SELECT * FROM mz_introspection.mz_dataflow_operators;
        """)

    # Get cluster_id and replica_id from SQL.
    cluster_id = c.sql_query("SELECT id FROM mz_clusters WHERE name = 'test'")[0][0]
    replica_id = c.sql_query(
        f"SELECT id FROM mz_cluster_replicas WHERE cluster_id = '{cluster_id}'"
    )[0][0]

    # Find the internal-http port of the test cluster from logs.
    logs = c.invoke("logs", "materialized", capture=True).stdout
    clusterd_port = find_proxy_port(logs, cluster_id, "internal-http")
    assert (
        clusterd_port is not None
    ), f"Could not find internal-http port for {cluster_id}"

    # Wait a bit to let the replica fully start.
    time.sleep(2)

    # Fetch metrics directly from clusterd.
    direct_metrics = c.exec(
        "materialized", "curl", f"localhost:{clusterd_port}/metrics", capture=True
    ).stdout

    # Fetch metrics through the environmentd HTTP proxy.
    # The proxy is accessible on port 6878 (internal HTTP) at:
    # /api/cluster/{cluster_id}/replica/{replica_id}/process/{process}/*path
    proxy_url = f"localhost:6878/api/cluster/{cluster_id}/replica/{replica_id}/process/0/metrics"
    proxy_metrics = c.exec("materialized", "curl", proxy_url, capture=True).stdout

    # Verify that both return metrics data (non-empty).
    assert len(direct_metrics) > 0, "Direct metrics fetch returned empty response"
    assert len(proxy_metrics) > 0, "Proxy metrics fetch returned empty response"

    # Parse metrics into dictionaries for comparison.
    def parse_metrics(text: str) -> dict[str, str]:
        """Parse Prometheus metrics text into a dict of metric_name -> full_line."""
        result = {}
        for line in text.splitlines():
            if line and not line.startswith("#"):
                # Extract metric name (everything before the first space or {)
                name = line.split("{")[0].split(" ")[0]
                result[name] = line
        return result

    direct_parsed = parse_metrics(direct_metrics)
    proxy_parsed = parse_metrics(proxy_metrics)

    # Verify that we got a reasonable number of metrics.
    assert len(direct_parsed) > 10, f"Too few direct metrics: {len(direct_parsed)}"
    assert len(proxy_parsed) > 10, f"Too few proxy metrics: {len(proxy_parsed)}"

    # Verify that key metrics are present in both.
    # We don't check for overall equality as we're not guaranteed to capture
    # the exact same snapshot of metrics through both methods.
    key_metrics = [
        "mz_compute_replica_history_command_count",
        "mz_arrangement_maintenance_seconds_total",
    ]
    for metric in key_metrics:
        assert metric in direct_parsed, f"Missing metric {metric} in direct fetch"
        assert metric in proxy_parsed, f"Missing metric {metric} in proxy fetch"


def workflow_test_clusters_page(c: Composition) -> None:
    """
    Test that the /clusters page displays expected replica information.

    This test verifies that the clusters overview page correctly shows
    cluster and replica names, IDs, and process links.
    """

    c.up("materialized")

    # Create a managed cluster with a custom replica name.
    c.sql("""
        CREATE CLUSTER test_cluster REPLICAS (test_replica (SIZE 'scale=1,workers=1'));
        SET cluster = test_cluster;
        SELECT * FROM mz_introspection.mz_dataflow_operators;
        """)

    # Get cluster_id and replica_id from SQL.
    cluster_id = c.sql_query("SELECT id FROM mz_clusters WHERE name = 'test_cluster'")[
        0
    ][0]
    replica_id = c.sql_query(
        f"SELECT id FROM mz_cluster_replicas WHERE cluster_id = '{cluster_id}'"
    )[0][0]

    # Wait a bit to let the replica fully start and register with the locator.
    time.sleep(2)

    # Fetch the clusters page.
    clusters_page = c.exec(
        "materialized", "curl", "localhost:6878/clusters", capture=True
    ).stdout

    # Verify that the page contains expected content.
    assert "Cluster Replicas" in clusters_page, "Page title not found"
    assert "test_cluster" in clusters_page, "Cluster name not found in page"
    assert "test_replica" in clusters_page, "Replica name not found in page"
    assert cluster_id in clusters_page, f"Cluster ID {cluster_id} not found in page"
    assert replica_id in clusters_page, f"Replica ID {replica_id} not found in page"

    # Verify process links are present (the replica has scale=1, so process 0).
    expected_link = f"/api/cluster/{cluster_id}/replica/{replica_id}/process/0/"
    assert expected_link in clusters_page, f"Process link {expected_link} not found"

    # Verify the process link is clickable (check for href attribute).
    assert f'href="{expected_link}"' in clusters_page, "Process link not clickable"

    # Verify that following the process link returns content (not 404).
    process_root_url = f"localhost:6878{expected_link}"
    process_root_page = c.exec(
        "materialized",
        "curl",
        "-s",
        "-w",
        "%{http_code}",
        process_root_url,
        capture=True,
    ).stdout
    # The response should end with 200 status code.
    assert process_root_page.endswith(
        "200"
    ), f"Process root URL returned non-200: {process_root_page[-20:]}"


def workflow_test_concurrent_connections(c: Composition) -> None:
    """
    Run many concurrent connections, measure their p50 and p99 latency, make
    sure database-issues#6537 does not regress.
    """
    num_conns = 2000
    p50_limit = 10.0
    p99_limit = 20.0

    runtimes: list[float] = [float("inf")] * num_conns

    def worker(c: Composition, i: int) -> None:
        start_time = time.time()
        c.sql("SELECT 1", print_statement=False)
        end_time = time.time()
        runtimes[i] = end_time - start_time

    c.up("materialized")

    c.sql(
        f"ALTER SYSTEM SET max_connections = {num_conns + 4};",
        port=6877,
        user="mz_system",
    )

    for i in range(3):
        threads = []
        for j in range(num_conns):
            thread = Thread(name=f"worker_{j}", target=worker, args=(c, j))
            threads.append(thread)

        for thread in threads:
            thread.start()

        for thread in threads:
            thread.join()

        p = quantiles(runtimes, n=100)
        print(
            f"min: {min(runtimes):.2f}s, p50: {p[49]:.2f}s, p99: {p[98]:.2f}s, max: {max(runtimes):.2f}s"
        )

        p50 = p[49]
        p99 = p[98]
        if p50 < p50_limit and p99 < p99_limit:
            return
        if i < 2:
            print("retry...")
            continue
        assert (
            p50 < p50_limit
        ), f"p50 is {p50:.2f}s, should be less than {p50_limit:.2f}s"
        assert (
            p99 < p99_limit
        ), f"p99 is {p99:.2f}s, should be less than {p99_limit:.2f}s"


def workflow_test_connection_limit_tracks_committed_vars(c: Composition) -> None:
    """
    Assert that the connection limit enforced when a connection is established
    tracks the committed values of `max_connections` and
    `superuser_reserved_connections`.

    Both are mirrored into the connection counter by `SystemVars` callbacks that
    the catalog fires once per committed transaction that changed a system var,
    so this covers every catalog op that can change them (`ALTER SYSTEM SET`,
    `RESET` and `RESET ALL`), plus a rejected `ALTER SYSTEM SET`, which must
    leave both the committed value and the enforced limit alone.
    """
    c.up("materialized")

    def alter_system(statement: str) -> None:
        # Internal users are exempt from the connection limit, so this keeps
        # working while the limit is exhausted.
        c.sql(statement, port=6877, user="mz_system")

    def assert_committed(name: str, expected: str) -> None:
        actual = c.sql_query(f"SHOW {name}", port=6877, user="mz_system")[0][0]
        assert actual == expected, f"{name} is {actual}, expected {expected}"

    def assert_connection_allowed() -> None:
        with c.sql_connection(reuse_connection=False) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                assert cur.fetchone() == (1,)

    def assert_connection_refused() -> None:
        try:
            conn = c.sql_connection(reuse_connection=False)
        except OperationalError as e:
            assert "creating connection would violate max_connections limit" in str(
                e
            ), f"Unexpected error: {e}"
        else:
            conn.close()
            raise AssertionError("connecting succeeded, expected it to be refused")

    alter_system("ALTER SYSTEM SET superuser_reserved_connections = 0")
    alter_system("ALTER SYSTEM SET max_connections = 100")

    # Held open for the rest of the test so that a limit of 1 is exhausted.
    held_connection = c.sql_connection(reuse_connection=False)

    try:
        # Op::UpdateSystemConfiguration.
        alter_system("ALTER SYSTEM SET max_connections = 1")
        assert_committed("max_connections", "1")
        assert_connection_refused()

        # A mirror stuck on the previous value would keep refusing here.
        alter_system("ALTER SYSTEM SET max_connections = 100")
        assert_connection_allowed()

        # Op::ResetSystemConfiguration.
        alter_system("ALTER SYSTEM SET max_connections = 1")
        assert_connection_refused()
        alter_system("ALTER SYSTEM RESET max_connections")
        assert_connection_allowed()

        # Op::ResetAllSystemConfiguration.
        alter_system("ALTER SYSTEM SET max_connections = 1")
        assert_connection_refused()
        alter_system("ALTER SYSTEM RESET ALL")
        assert_connection_allowed()

        # The same callback mirrors `superuser_reserved_connections`, so
        # reserving every connection leaves none for a non-superuser.
        alter_system("ALTER SYSTEM SET max_connections = 100")
        alter_system("ALTER SYSTEM SET superuser_reserved_connections = 100")
        assert_connection_refused()
        alter_system("ALTER SYSTEM SET superuser_reserved_connections = 0")
        assert_connection_allowed()

        # A rejected `ALTER SYSTEM SET` commits nothing, so neither the
        # committed value nor the enforced limit may move.
        alter_system("ALTER SYSTEM SET max_connections = 1")
        assert_connection_refused()
        try:
            alter_system("ALTER SYSTEM SET max_connections = 'not-a-number'")
        except DatabaseError as e:
            assert 'parameter "max_connections" requires' in str(
                e
            ), f"Unexpected error: {e}"
        else:
            raise AssertionError("ALTER SYSTEM succeeded, expected it to be rejected")
        assert_committed("max_connections", "1")
        assert_connection_refused()
    finally:
        held_connection.close()


def workflow_test_profile_fetch(c: Composition) -> None:
    """
    Test fetching memory and CPU profiles via the internal HTTP
    endpoint.
    """

    c.up("materialized")
    c.sql(
        "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
        user="mz_system",
        port=6877,
    )
    c.sql("""
        CREATE CLUSTER profile_fetch REPLICAS (
            r1 (
                STORAGECTL ADDRESSES ['clusterd1:2100'],
                STORAGE ADDRESSES ['clusterd1:2103'],
                COMPUTECTL ADDRESSES ['clusterd1:2101'],
                COMPUTE ADDRESSES ['clusterd1:2102'],
                WORKERS 2
            )
        );
        """)
    [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
        FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
        WHERE c.name = 'profile_fetch' AND r.name = 'r1'""")
    with c.override(
        Clusterd(
            name="clusterd1",
            workers=2,
            options=[
                f"--catalog-cluster-id={cluster_id}",
                f"--catalog-replica-id={replica_id}",
                *native_catalog_options(c),
            ],
        )
    ):
        c.up("clusterd1")

        envd_port = c.port("materialized", 6878)
        envd_url = f"http://localhost:{envd_port}/prof/"
        clusterd_port = c.port("clusterd1", 6878)
        clusterd_url = f"http://localhost:{clusterd_port}/"

        def test_post(data: dict[str, str], check: Callable[[int, str], None]) -> None:
            resp = requests.post(envd_url, data=data)
            check(resp.status_code, resp.text)

            resp = requests.post(clusterd_url, data=data)
            check(resp.status_code, resp.text)

        def test_get(path: str, check: Callable[[int, str], None]) -> None:
            resp = requests.get(envd_url + path)
            check(resp.status_code, resp.text)

            resp = requests.get(clusterd_url + path)
            check(resp.status_code, resp.text)

        def make_check(code: int, contents: str) -> Callable[[int, str], None]:
            def check(code_: int, text: str) -> None:
                assert code_ == code, f"expected {code}, got {code_}"
                assert contents in text, f"'{contents}' not found in text: {text}"

            return check

        def make_ok_check(contents: str) -> Callable[[int, str], None]:
            return make_check(200, contents)

        def check_profiling_disabled(code: int, text: str) -> None:
            check = make_check(403, "heap profiling not activated")
            check(code, text)

        # Test fetching heap profiles. Heap profiling should be activated by default.
        test_post({"action": "dump_jeheap"}, make_ok_check("heap_v2/"))
        test_post(
            {"action": "dump_sym_mzfg"}, make_ok_check("mz_fg_version: 1\nAllocated:")
        )
        test_post(
            {"action": "mem_fg"},
            make_ok_check("mz_fg_version: 1\\ndisplay_bytes: 1\\nAllocated:"),
        )
        test_get("heap", make_ok_check(""))

        # Test fetching CPU profiles. This disables memory profiling!
        test_post(
            {"action": "time_fg", "time_secs": "1", "hz": "1"},
            make_ok_check(
                "mz_fg_version: 1\\nSampling time (s): 1\\nSampling frequency (Hz): 1\\n"
            ),
        )

        # Regression test for CLU-109: a sampling frequency of zero used to reach
        # pprof's `Timer::new`, which computes `1_000_000 / hz` and panicked with a
        # division by zero, crashing the whole process. It must now be rejected with
        # a clean error response instead. Parameter validation catches it at the
        # request boundary and returns a 400.
        test_post(
            {"action": "time_fg", "time_secs": "1", "hz": "0"},
            make_check(400, "`hz` must be greater than zero"),
        )

        # Deactivate memory profiling.
        test_post(
            {"action": "deactivate"},
            make_ok_check("Jemalloc profiling enabled but inactive"),
        )

        # Test that fetching heap profiles is forbidden.
        test_post({"action": "dump_jeheap"}, check_profiling_disabled)
        test_post({"action": "dump_sym_mzfg"}, check_profiling_disabled)
        test_post({"action": "mem_fg"}, check_profiling_disabled)
        test_get("heap", check_profiling_disabled)

        # Activate memory profiling again.
        test_post({"action": "activate"}, make_ok_check("Jemalloc profiling active"))

        # Test fetching heap profiles again.
        test_post({"action": "dump_jeheap"}, make_ok_check("heap_v2/"))
        test_post(
            {"action": "dump_sym_mzfg"}, make_ok_check("mz_fg_version: 1\nAllocated:")
        )
        test_post(
            {"action": "mem_fg"},
            make_ok_check("mz_fg_version: 1\\ndisplay_bytes: 1\\nAllocated:"),
        )
        test_get("heap", make_ok_check(""))

        # Test fetching CPU profiles again.
        test_post(
            {"action": "time_fg", "time_secs": "1", "hz": "1"},
            make_ok_check(
                "mz_fg_version: 1\\nSampling time (s): 1\\nSampling frequency (Hz): 1\\n"
            ),
        )


def workflow_test_incident_70(c: Composition) -> None:
    """
    Test incident-70.
    """
    num_conns = 1
    mv_count = 50
    persist_reader_lease_duration_in_sec = 10
    data_scale_factor = 10

    with c.override(
        Materialized(
            external_metadata_store=True,
            external_blob_store=True,
            sanity_restart=False,
        ),
        Minio(setup_materialize=True),
    ):
        c.up("minio", "materialized")

        c.sql(
            f"ALTER SYSTEM SET max_connections = {num_conns + 5};",
            port=6877,
            user="mz_system",
        )

        c.sql(
            f"ALTER SYSTEM SET persist_reader_lease_duration = '{persist_reader_lease_duration_in_sec}s';",
            port=6877,
            user="mz_system",
        )

        mz_view_create_statements = []

        for i in range(mv_count):
            mz_view_create_statements.append(
                f"CREATE MATERIALIZED VIEW mv_lineitem_count_{i + 1} AS SELECT count(*) FROM lineitem;"
            )

        mz_view_create_statements_sql = "\n".join(mz_view_create_statements)

        c.sql(dedent(f"""
                CREATE SOURCE gen FROM LOAD GENERATOR TPCH (SCALE FACTOR {data_scale_factor});

                CREATE TABLE customer FROM SOURCE gen (REFERENCE customer);
                CREATE TABLE lineitem FROM SOURCE gen (REFERENCE lineitem);
                CREATE TABLE nation FROM SOURCE gen (REFERENCE nation);
                CREATE TABLE orders FROM SOURCE gen (REFERENCE orders);
                CREATE TABLE part FROM SOURCE gen (REFERENCE part);
                CREATE TABLE partsupp FROM SOURCE gen (REFERENCE partsupp);
                CREATE TABLE region FROM SOURCE gen (REFERENCE region);
                CREATE TABLE supplier FROM SOURCE gen (REFERENCE supplier);

                {mz_view_create_statements_sql}
                """))

        start_time = datetime.now(UTC)
        end_time = start_time + timedelta(seconds=600)

        def worker(c: Composition, worker_index: int) -> None:
            print(f"Thread {worker_index} tries to acquire a cursor")
            cursor = c.sql_cursor()
            print(f"Thread {worker_index} got a cursor")

            iteration = 1
            while datetime.now(UTC) < end_time:
                if iteration % 20 == 0:
                    print(f"Thread {worker_index}, iteration {iteration}")
                cursor.execute("SELECT * FROM mv_lineitem_count_1;")
                iteration += 1
            print(f"Thread {worker_index} terminates before iteration {iteration}")

        threads = []
        for worker_index in range(num_conns):
            thread = Thread(
                name=f"worker_{worker_index}", target=worker, args=(c, worker_index)
            )
            threads.append(thread)

        for thread in threads:
            thread.start()
            # this is because of database-issues#6639
            time.sleep(0.2)

        for thread in threads:
            thread.join()


def workflow_test_github_cloud_7998(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """Regression test for MaterializeInc/cloud#7998."""

    with (
        c.override(
            Testdrive(no_reset=True),
            Materialized(
                support_external_clusterd=True,
            ),
        ),
        ExitStack() as stack,
    ):
        c.up("materialized")
        c.sql(
            "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
            user="mz_system",
            port=6877,
        )
        c.sql("""
            CREATE CLUSTER compute REPLICAS (
                r1 (
                    STORAGECTL ADDRESSES ['clusterd1:2100'],
                    COMPUTECTL ADDRESSES ['clusterd1:2101'],
                    STORAGE ADDRESSES ['clusterd1:2103'],
                    COMPUTE ADDRESSES ['clusterd1:2102'],
                    WORKERS 1
                )
            );
            """)
        [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
            FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
            WHERE c.name = 'compute' AND r.name = 'r1'""")
        catalog_options = native_catalog_options(c)
        stack.enter_context(
            c.override(
                Clusterd(
                    name="clusterd1",
                    options=[
                        f"--catalog-cluster-id={cluster_id}",
                        f"--catalog-replica-id={replica_id}",
                        *catalog_options,
                    ],
                )
            )
        )
        c.up("clusterd1")

        c.run_testdrive_files("github-cloud-7998/setup.td")

        # Make the compute cluster unavailable.
        c.kill("clusterd1")
        c.run_testdrive_files("github-cloud-7998/check.td")

        # Trigger an environment bootstrap.
        c.kill("materialized")
        c.up("materialized")
        c.run_testdrive_files("github-cloud-7998/check.td")

        # Run a second bootstrap check, just to be sure.
        c.kill("materialized")
        c.up("materialized")
        c.run_testdrive_files("github-cloud-7998/check.td")


def workflow_test_github_7000(c: Composition, parser: WorkflowArgumentParser) -> None:
    """Regression test for database-issues#7000."""

    with c.override(
        Testdrive(no_reset=True),
    ):
        c.up("materialized", Service("testdrive", idle=True))

        # Create an MV reading from an index. Make sure it doesn't produce its
        # snapshot by installing it in a cluster without replicas.
        c.sql("""
            CREATE CLUSTER test SIZE 'scale=1,workers=1', REPLICATION FACTOR 0;
            SET cluster = test;

            CREATE TABLE t (a int);
            INSERT INTO t VALUES (1);

            CREATE DEFAULT INDEX ON t;
            CREATE MATERIALIZED VIEW mv AS SELECT * FROM t;
            """)

        # Verify that the MV's upper is zero, which is what caused the bug.
        # This ensures that the test doesn't break in the future because we
        # start initializing frontiers differently.
        c.testdrive(input=dedent("""
                > SELECT write_frontier
                  FROM mz_internal.mz_frontiers
                  JOIN mz_materialized_views ON (object_id = id)
                  WHERE name = 'mv'
                0
                """))

        # Trigger an environment bootstrap, and see if envd comes up without
        # panicking.
        c.kill("materialized")
        c.up("materialized")


def _char_param_survives(host: str, port: int) -> bool:
    """Whether environmentd survives an untyped binary ``"char"`` param
    whose byte is >= 0x80 (SQL-371 regression).

    The param stays untyped (0 OIDs in Parse) so the server infers
    ``PgLegacyChar`` from the query's cast. Binary format avoids the
    text-param UTF-8 decode that would reject the byte first. This
    routes an invalid UTF-8 byte through statement-logging's param
    serialization, which used to panic and abort the process.

    Returns False if the connection drops before ReadyForQuery, True
    otherwise.
    """

    def frame(tag: bytes, body: bytes) -> bytes:
        return tag + struct.pack(">I", len(body) + 4) + body

    def drain_to_ready(s: socket.socket) -> bool:
        buf = b""
        while True:
            chunk = s.recv(4096)
            if not chunk:
                # Connection dropped: server aborted.
                return False
            buf += chunk
            while len(buf) >= 5:
                end = struct.unpack(">I", buf[1:5])[0] + 1
                if len(buf) < end:
                    break
                ready = buf[0:1] == b"Z"  # ReadyForQuery
                buf = buf[end:]
                if ready:
                    return True

    with socket.create_connection((host, port), timeout=30) as s:
        # Startup; the `materialize` user has no password in mzcompose.
        s.sendall(
            frame(
                b"",
                struct.pack(">I", 196608)
                + b"user\x00materialize\x00database\x00materialize\x00\x00",
            )
        )
        assert drain_to_ready(s), "startup failed"
        s.sendall(
            frame(b"P", b'\x00SELECT $1::"char"\x00' + struct.pack(">H", 0))
            + frame(
                b"B",
                b"\x00\x00"
                + struct.pack(">HHHi", 1, 1, 1, 1)
                + b"\xff"
                + struct.pack(">H", 0),
            )
            + frame(b"E", b"\x00" + struct.pack(">I", 0))
            + frame(b"S", b"")
        )
        return drain_to_ready(s)


def workflow_statement_logging(c: Composition, parser: WorkflowArgumentParser) -> None:
    """Statement logging test needs to run with 100% logging of tests (as opposed to the default 1% )"""

    with c.override(
        Testdrive(no_reset=True),
        Materialized(),
    ):
        c.up("materialized")

        c.sql(
            """
            ALTER SYSTEM SET statement_logging_max_sample_rate = 1.0;
            ALTER SYSTEM SET statement_logging_default_sample_rate = 1.0;
        """,
            port=6877,
            user="mz_system",
        )

        c.run_testdrive_files("statement-logging/statement-logging.td")

        # SQL-371: a `"char"` binary param with byte >= 0x80 must not
        # abort environmentd via statement logging. Sampling is forced
        # to 100% above, so this deterministically exercises the path.
        assert _char_param_survives(
            "127.0.0.1", c.port("materialized", 6875)
        ), "environmentd aborted on non-UTF-8 char param"
        assert (
            c.sql_query("SELECT 1", reuse_connection=False)[0][0] == 1
        ), "environmentd unreachable after char-param test"


def workflow_blue_green_deployment(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """Blue/Green Deployment testing, see https://www.notion.so/materialize/Testing-Plan-Blue-Green-Deployments-01528a1eec3b42c3a25d5faaff7a9bf9#f53b51b110b044859bf954afc771c63a"""
    running = True

    def selects():
        runtimes = []
        try:
            with c.sql_cursor() as cursor:
                while running:
                    total_runtime = 0
                    queries = [
                        "SELECT * FROM prod.counter_mv",
                        "SET CLUSTER = prod; SELECT max(counter) FROM counter_tbl",
                        "SELECT count(*) FROM prod.tpch_mv",
                    ]

                    for i, query in enumerate(queries):
                        start_time = time.time()
                        try:
                            cursor.execute(query.encode())
                        except DatabaseError as e:
                            # Expected
                            if "cached plan must not change result type" in str(e):
                                continue
                            raise e
                        if query.startswith("SET "):
                            cursor.nextset()
                        results = cursor.fetchone()
                        assert results
                        assert int(results[0]) > 0
                        runtime = time.time() - start_time
                        assert (
                            runtime < 5
                        ), f"query: {query}, runtime spiked to {runtime}"
                        total_runtime += runtime
                    runtimes.append(total_runtime)
        finally:
            print(f"Query runtimes: {runtimes}")

    def subscribe():
        cursor = c.sql_cursor()
        while running:
            try:
                cursor.execute("ROLLBACK")
                cursor.execute("BEGIN")
                cursor.execute(
                    "DECLARE subscribe CURSOR FOR SUBSCRIBE (SELECT * FROM prod.counter_mv)"
                )
                cursor.execute("FETCH ALL subscribe WITH (timeout='15s')")
                assert int(cursor.fetchall()[-1][2]) > 0
                cursor.execute("CLOSE subscribe")
            except DatabaseError as e:
                # Expected
                msg = str(e)
                if (
                    ("cached plan must not change result type" in msg)
                    or ("query could not complete because relation" in msg)
                    # The blue/green cleanup can DROP the relation this subscribe
                    # is bound to while a FETCH is in flight, which surfaces as a
                    # ConcurrentDependencyDrop rather than the peek-path error above.
                    or ("was dropped" in msg)
                ):
                    continue
                raise e

    with c.override(
        Testdrive(
            no_reset=True, default_timeout="300s"
        ),  # pending dataflows can take a while
        Clusterd(
            name="clusterd1",
            workers=1,
        ),
        Clusterd(
            name="clusterd2",
            workers=2,
            process_names=["clusterd2", "clusterd3"],
        ),
        Clusterd(
            name="clusterd3",
            workers=2,
            process_names=["clusterd2", "clusterd3"],
        ),
        Materialized(
            additional_system_parameter_defaults={
                "unsafe_enable_unsafe_functions": "true",
                "unsafe_enable_unorchestrated_cluster_replicas": "true",
            },
            support_external_clusterd=True,
        ),
    ):
        c.up("materialized", "clusterd1", "clusterd2", "clusterd3")
        c.run_testdrive_files("blue-green-deployment/setup.td")

        threads = [PropagatingThread(target=fn) for fn in (selects, subscribe)]
        for thread in threads:
            thread.start()
        time.sleep(10)  # some time to make sure the queries run fine
        try:
            c.run_testdrive_files("blue-green-deployment/deploy.td")
        finally:
            running = False
            for thread in threads:
                thread.join()


def workflow_test_subscribe_hydration_status(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """Test that hydration status tracking works for subscribe dataflows."""

    c.up("materialized", Service("testdrive", idle=True))

    # Start a subscribe.
    cursor = c.sql_cursor()
    cursor.execute("BEGIN")
    cursor.execute("DECLARE c CURSOR FOR SUBSCRIBE mz_tables")
    cursor.execute("FETCH 1 c")

    # Verify that the subscribe dataflow eventually shows as hydrated.
    c.testdrive(input=dedent("""
            > SET cluster = mz_catalog_server
            > SELECT DISTINCT h.time_ns IS NOT NULL
              FROM mz_internal.mz_subscriptions s,
              unnest(s.referenced_object_ids) as sroi(id)
              JOIN mz_introspection.mz_compute_hydration_times_per_worker h ON h.export_id = s.id
              JOIN mz_materialized_views t ON (t.id = sroi.id)
              WHERE t.name = 'mz_tables'
            true
            """))

    # Cancel the subscribe.
    cursor.execute("ROLLBACK")

    # Verify that the subscribe's hydration status is removed.
    c.testdrive(input=dedent("""
            > SET cluster = mz_catalog_server
            > SELECT DISTINCT h.time_ns IS NOT NULL
              FROM mz_internal.mz_subscriptions s,
              unnest(s.referenced_object_ids) as sroi(id)
              JOIN mz_introspection.mz_compute_hydration_times_per_worker h ON h.export_id = s.id
              JOIN mz_materialized_views t ON (t.id = sroi.id)
              WHERE t.name = 'mz_tables'
            """))


def workflow_test_hydration_timestamps(c: Composition) -> None:
    """
    Test that compute hydration timestamps are stamped by the replica.

    They must therefore survive an environmentd restart, which does not disturb
    the replica, and reset on a replica restart, which rebuilds the dataflows
    they describe.
    """

    c.down(destroy_volumes=True)
    c.up("materialized")

    c.sql(
        "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
        port=6877,
        user="mz_system",
    )

    c.sql("""
        CREATE CLUSTER cluster1 REPLICAS (replica1 (
            STORAGECTL ADDRESSES ['clusterd1:2100'],
            STORAGE ADDRESSES ['clusterd1:2103'],
            COMPUTECTL ADDRESSES ['clusterd1:2101'],
            COMPUTE ADDRESSES ['clusterd1:2102'],
            WORKERS 2
        ));
        """)

    [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
           FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
           WHERE c.name = 'cluster1' AND r.name = 'replica1'""")
    catalog_options = native_catalog_options(c)
    with c.override(
        Clusterd(
            name="clusterd1",
            workers=2,
            options=[
                f"--catalog-cluster-id={cluster_id}",
                f"--catalog-replica-id={replica_id}",
                *catalog_options,
            ],
        ),
    ):
        c.up("clusterd1")

        c.sql("""
            SET cluster = cluster1;
            CREATE TABLE t (a int);
            CREATE INDEX idx ON t (a);
            """)

        def collect_timestamps() -> list[tuple]:
            """Return one `(worker_id, installed_at, started_at, hydrated_at)` row per worker.

            Retries until every worker reports a complete set of timestamps, since
            dataflows take an unknown time to hydrate and the introspection
            relations are updated asynchronously.
            """
            deadline = time.time() + 120
            while True:
                with c.sql_cursor() as cursor:
                    cursor.execute("SET cluster = cluster1")
                    cursor.execute("""
                        SELECT h.worker_id, h.installed_at, h.started_at, h.hydrated_at
                        FROM mz_introspection.mz_compute_hydration_times_per_worker h
                        JOIN mz_indexes i ON (i.id = h.export_id)
                        WHERE i.name = 'idx'
                        ORDER BY h.worker_id
                        """)
                    rows = [tuple(row) for row in cursor.fetchall()]
                if len(rows) == 2 and all(
                    all(v is not None for v in row) for row in rows
                ):
                    return rows
                assert time.time() < deadline, f"idx did not hydrate, last saw: {rows}"
                time.sleep(1)

        before = collect_timestamps()
        for worker_id, installed_at, started_at, hydrated_at in before:
            assert (
                installed_at <= started_at <= hydrated_at
            ), f"worker {worker_id} timestamps out of order: {installed_at}, {started_at}, {hydrated_at}"

        # An environmentd restart triggers a reconciliation on clusterd, which
        # retains the dataflow, so the timestamps describe the same episode and must
        # not change.
        c.kill("materialized")
        c.up("materialized")

        after_environmentd_restart = collect_timestamps()
        assert before == after_environmentd_restart, (
            "hydration timestamps changed across an environmentd restart: "
            f"{before} vs {after_environmentd_restart}"
        )

        # A replica restart rebuilds the dataflow, which is a new hydration episode,
        # so every timestamp must be fresh.
        c.kill("clusterd1")
        c.up("clusterd1")

        after_replica_restart = collect_timestamps()
        for (_, before_installed, _, _), (worker_id, after_installed, _, _) in zip(
            before, after_replica_restart
        ):
            assert after_installed > before_installed, (
                f"worker {worker_id} kept its installed_at across a replica restart: "
                f"{before_installed} vs {after_installed}"
            )


def workflow_cluster_drop_concurrent(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """
    Test that dropping a cluster will close already running queries against
    that cluster, both SELECTs and SUBSCRIBEs.
    """

    def select():
        with c.sql_cursor() as cursor:
            # This should hang instantly as the timestamp is far in the future,
            # until the cluster is dropped
            cursor.execute("SELECT * FROM counter_tbl AS OF 18446744073709551615")

    def subscribe():
        cursor = c.sql_cursor()
        cursor.execute("BEGIN")
        cursor.execute(
            "DECLARE subscribe CURSOR FOR SUBSCRIBE (SELECT * FROM counter_tbl)"
        )
        # This should hang until the cluster is dropped
        cursor.execute("FETCH ALL subscribe")

    with c.override(
        Testdrive(
            no_reset=True,
        ),
        Clusterd(name="clusterd1"),
        Materialized(support_external_clusterd=True),
    ):
        c.up("materialized", "clusterd1")
        c.run_testdrive_files("cluster-drop-concurrent/setup.td")
        threads = [
            PropagatingThread(target=fn, name=name)
            for fn, name in ((select, "select"), (subscribe, "subscribe"))
        ]

        for thread in threads:
            thread.start()
        time.sleep(2)  # some time to make sure the queries are in progress
        try:
            c.run_testdrive_files("cluster-drop-concurrent/run.td")
        finally:
            for thread in threads:
                try:
                    thread.join(timeout=10)
                except InternalError_ as e:
                    assert 'query could not complete because relation "materialize.public.counter_tbl" was dropped' in str(
                        e
                    ) or 'query could not complete because relation "materialize.public.counter_tbl" was dropped' in str(
                        e
                    )
            for thread in threads:
                assert not thread.is_alive(), f"Thread {thread.name} is still running"


def workflow_test_drop_cluster_during_peeks(c: Composition) -> None:
    """Race peeks against DROP/CREATE of their target cluster; environmentd
    must not panic in `set_statement_execution_cluster`."""

    with c.override(Materialized()):
        c.up("materialized")

        c.sql(
            """
            ALTER SYSTEM SET statement_logging_max_sample_rate = 1.0;
            ALTER SYSTEM SET statement_logging_default_sample_rate = 1.0;
            """,
            port=6877,
            user="mz_system",
        )
        c.sql("CREATE CLUSTER victim SIZE 'scale=1,workers=1'")

        stop = [False]

        def peek_loop() -> None:
            while not stop[0]:
                try:
                    with c.sql_cursor() as cur:
                        cur.execute("SET auto_route_catalog_queries = false")
                        cur.execute("SET cluster = victim")
                        while not stop[0]:
                            cur.execute("SELECT 1")
                            cur.fetchone()
                except DatabaseError:
                    pass

        def churn_loop() -> None:
            while not stop[0]:
                try:
                    with c.sql_cursor() as cur:
                        cur.execute("DROP CLUSTER IF EXISTS victim CASCADE")
                        cur.execute("CREATE CLUSTER victim SIZE 'scale=1,workers=1'")
                except DatabaseError:
                    pass

        threads = [
            PropagatingThread(target=peek_loop, name=f"peek-{i}") for i in range(8)
        ] + [PropagatingThread(target=churn_loop, name="churn")]
        for t in threads:
            t.start()
        try:
            time.sleep(30)
        finally:
            stop[0] = True
            for t in threads:
                t.join(timeout=10)

        with c.sql_cursor() as cur:
            cur.execute("SELECT 1")
            assert cur.fetchone() == (1,)


def workflow_test_drop_cluster_during_registered_peeks(c: Composition) -> None:
    """Race registered *slow-path* peeks against DROP/CREATE of their target
    cluster; environmentd must survive and every statement must be ended
    exactly once.

    A bare scan of a table with no usable index becomes a `standard` slow-path
    peek (`ExecuteSlowPathPeek`) registered with the coordinator; a constant
    query like `SELECT 1` (exercised by `workflow_test_drop_cluster_during_peeks`)
    is handled inline and never registered. When a concurrent `DROP CLUSTER`
    makes the peek fail, the frontend owns the error end of statement logging
    and the coordinator must defuse its own guard instead of emitting
    `Aborted`. Two ends for one statement historically panicked and aborted
    environmentd; today the duplicate is dropped at the sink with the warning
    we assert on below.

    The fast-path variant of this race has a sub-millisecond window that brute
    force can't hit;
    `workflow_test_drop_cluster_during_registered_peeks_fast_path` covers it
    deterministically. Here we hammer several clusters in parallel, each
    churned by its own thread to get the DROP rate past the CREATE-CLUSTER
    provisioning bottleneck, with many peekers each.
    """

    num_clusters = 4
    peekers_per_cluster = 8
    duration_s = 60

    with c.override(Materialized()):
        c.up("materialized")

        c.sql(
            """
            ALTER SYSTEM SET statement_logging_max_sample_rate = 1.0;
            ALTER SYSTEM SET statement_logging_default_sample_rate = 1.0;
            """,
            port=6877,
            user="mz_system",
        )
        c.sql("CREATE TABLE t (a int); INSERT INTO t SELECT generate_series(1, 10);")
        for i in range(num_clusters):
            c.sql(f"CREATE CLUSTER victim{i} SIZE 'scale=1,workers=1'")

        stop = [False]

        def make_peek_loop(cluster: str) -> Callable[[], None]:
            def peek_loop() -> None:
                while not stop[0]:
                    try:
                        with c.sql_cursor() as cur:
                            cur.execute("SET auto_route_catalog_queries = false")
                            # `.encode()`: psycopg types `execute`'s query as
                            # `LiteralString`; an f-string with a runtime value is
                            # a plain `str`, and passing `bytes` sidesteps that.
                            cur.execute(f"SET cluster = {cluster}".encode())
                            while not stop[0]:
                                # Bare table scan, no usable index: a
                                # registered slow-path peek (see docstring).
                                cur.execute("SELECT * FROM t")
                                cur.fetchall()
                    except Exception:
                        # Chaos thread; failures are the point. Catch broadly:
                        # a downed environmentd raises UIError, not
                        # DatabaseError. The real signal is asserted below.
                        time.sleep(0.05)

            return peek_loop

        def make_churn_loop(cluster: str) -> Callable[[], None]:
            def churn_loop() -> None:
                while not stop[0]:
                    try:
                        with c.sql_cursor() as cur:
                            cur.execute(
                                f"DROP CLUSTER IF EXISTS {cluster} CASCADE".encode()
                            )
                            cur.execute(
                                f"CREATE CLUSTER {cluster} SIZE 'scale=1,workers=1'".encode()
                            )
                    except Exception:
                        # Chaos thread; failures are the point. Catch broadly:
                        # a downed environmentd raises UIError, not
                        # DatabaseError. The real signal is asserted below.
                        time.sleep(0.05)

            return churn_loop

        threads = []
        for i in range(num_clusters):
            cluster = f"victim{i}"
            threads.append(
                PropagatingThread(target=make_churn_loop(cluster), name=f"churn-{i}")
            )
            for j in range(peekers_per_cluster):
                threads.append(
                    PropagatingThread(
                        target=make_peek_loop(cluster), name=f"peek-{i}-{j}"
                    )
                )
        for t in threads:
            t.start()

        try:
            time.sleep(duration_s)
        finally:
            stop[0] = True
            for t in threads:
                t.join(timeout=30)

        # A panic on the coordinator thread aborts the entire environmentd
        # process (src/ore/src/panic.rs); with no restart policy the container
        # stays down and this fresh connection raises.
        with c.sql_cursor() as cur:
            cur.execute("SELECT 1")
            assert cur.fetchone() == (1,)

        # All the raced statements must have been ended exactly once. A
        # duplicate end is dropped at the sink, so environmentd survives it,
        # but it means the end-of-execution ownership handoff regressed.
        logs = c.invoke("logs", "materialized", capture=True)
        assert (
            "duplicate end_statement_execution" not in logs.stdout
        ), "statement execution was ended twice; end-of-execution ownership handoff regressed"


def workflow_test_drop_cluster_during_registered_peeks_fast_path(
    c: Composition,
) -> None:
    """Deterministically exercise the *fast-path* variant of the registered-peek
    teardown race (slow-path variant:
    `workflow_test_drop_cluster_during_registered_peeks`).

    A `PeekExisting` fast-path peek registers with the coordinator and only
    *then* issues `client.peek()`; registration hands ownership of
    end-of-execution logging to the coordinator. If a `DROP CLUSTER` lands in
    that window, the teardown retires the pending peek and logs its end,
    `client.peek()` fails, and the frontend's `UnregisterFrontendPeek` must be
    a no-op. Historically the frontend ended the statement itself here, and
    the double end panicked and aborted environmentd.

    The window is a sub-millisecond cross-thread gap, so we make it
    deterministic with the `peek_after_register_before_issue` failpoint: pause
    a peek right after it registers, drop its cluster while it's parked, then
    resume so `client.peek()` fails. Assert that environmentd survives and
    that no duplicate end was logged.
    """

    failpoint = "peek_after_register_before_issue"

    with c.override(Materialized()):
        c.up("materialized")

        c.sql(
            """
            ALTER SYSTEM SET statement_logging_max_sample_rate = 1.0;
            ALTER SYSTEM SET statement_logging_default_sample_rate = 1.0;
            """,
            port=6877,
            user="mz_system",
        )
        c.sql("CREATE TABLE t (a int); INSERT INTO t SELECT generate_series(1, 10);")
        c.sql("CREATE CLUSTER victim SIZE 'scale=1,workers=1'")
        # The index makes `SELECT * FROM t` on `victim` a `PeekExisting` fast path
        # (without it the bare scan would be a `standard` slow-path dataflow).
        c.sql("CREATE INDEX victim_idx IN CLUSTER victim ON t (a)")

        peeker_ready = Event()
        failpoint_armed = Event()
        peek_outcome: list[str] = []

        def peeker() -> None:
            try:
                with c.sql_cursor() as cur:
                    cur.execute("SET auto_route_catalog_queries = false")
                    cur.execute("SET cluster = victim")
                    # We connect and configure *before* the failpoint is armed so
                    # that connection-setup peeks aren't caught by it.
                    peeker_ready.set()
                    failpoint_armed.wait()
                    # `PeekExisting` fast path: this registers with the
                    # coordinator and then parks at the failpoint before issuing
                    # `client.peek()`. It fails once `victim` is dropped.
                    cur.execute("SELECT * FROM t")
                    cur.fetchall()
                    peek_outcome.append("ok")
            except Exception as e:
                peek_outcome.append(f"error: {e}")

        peek_thread = PropagatingThread(target=peeker, name="peeker")
        peek_thread.start()

        # Drive the race from a single control connection opened *before* the
        # failpoint is armed, so its own connection-setup peeks don't park and
        # deadlock it against the very failpoint it must turn off.
        with c.sql_cursor() as control:
            assert peeker_ready.wait(timeout=30), "peeker failed to connect"
            # Arm: every fast-path peek now parks right after registering.
            control.execute(f"SET failpoints = '{failpoint}=pause'")
            failpoint_armed.set()
            # Give the peeker time to issue its SELECT and park. It stays parked
            # until we turn the failpoint off, so this only has to outlast plan +
            # `RegisterFrontendPeek`, not race a narrow window.
            time.sleep(5)
            # Drop the cluster while the peek is parked: the coordinator retires
            # the pending peek and logs its end of execution.
            control.execute("DROP CLUSTER victim CASCADE")
            # Resume the peek: `client.peek()` now fails (cluster gone) and the
            # frontend asks the coordinator to retire the already-retired peek,
            # which must be a no-op.
            control.execute(f"SET failpoints = '{failpoint}=off'")

        peek_thread.join(timeout=30)

        # The parked peek must actually have failed on the dropped cluster;
        # otherwise the race didn't happen and the test is silently vacuous.
        assert peek_outcome, "peeker thread did not finish"
        assert peek_outcome[0].startswith(
            "error"
        ), f"expected the peek to fail on the dropped cluster, got: {peek_outcome[0]}"

        # A panic on the coordinator thread aborts the entire environmentd
        # process (src/ore/src/panic.rs); with no restart policy the container
        # stays down and this fresh connection raises.
        with c.sql_cursor() as cur:
            cur.execute("SELECT 1")
            assert cur.fetchone() == (1,)

        # The race must have been single-ended: the teardown logged the only
        # end. A duplicate would be dropped at the sink, so environmentd
        # survives it, but it means the ownership handoff regressed.
        logs = c.invoke("logs", "materialized", capture=True)
        assert (
            "duplicate end_statement_execution" not in logs.stdout
        ), "statement execution was ended twice; end-of-execution ownership handoff regressed"


def workflow_test_drop_index_during_subscribe_sequencing(c: Composition) -> None:
    """Deterministically exercise a dependency drop racing a SUBSCRIBE (SQL-456).

    The frontend subscribe sequencing runs on the session task: it optimizes
    the plan (binding the indexes to read through) and acquires read holds,
    then dispatches `Command::ExecuteSubscribe` to the coordinator. A `DROP
    INDEX` that lands in this window removes the index's compute collection
    (read holds hold back compaction, not drops), so shipping the subscribe
    dataflow fails with `CollectionMissing`. Historically the coordinator
    treated dataflow creation as infallible and panicked, aborting
    environmentd; it must instead return a "was dropped" error to the client.

    The window is a sub-millisecond cross-thread gap, so we make it
    deterministic with the `subscribe_before_dispatch` failpoint: pause a
    subscribe right after sequencing, drop the index it reads through while
    it's parked, then resume so the dataflow ships against the dropped index.
    Assert that the client gets a clean error, that environmentd survives, and
    that no duplicate statement-logging end was logged.
    """

    failpoint = "subscribe_before_dispatch"

    with c.override(Materialized()):
        c.up("materialized")

        c.sql(
            """
            ALTER SYSTEM SET statement_logging_max_sample_rate = 1.0;
            ALTER SYSTEM SET statement_logging_default_sample_rate = 1.0;
            """,
            port=6877,
            user="mz_system",
        )
        c.sql("CREATE TABLE t (a int); INSERT INTO t SELECT generate_series(1, 10);")
        # The subscribe reads through this index, so its dataflow imports it.
        c.sql("CREATE DEFAULT INDEX t_idx ON t")

        subscriber_ready = Event()
        failpoint_armed = Event()
        subscribe_outcome: list[str] = []

        def subscriber() -> None:
            try:
                with c.sql_cursor() as cur:
                    # We connect *before* the failpoint is armed. The failpoint
                    # only parks subscribes, but keeping the same structure as
                    # the registered-peek tests makes the ordering obvious.
                    subscriber_ready.set()
                    failpoint_armed.wait()
                    cur.execute("BEGIN")
                    cur.execute("DECLARE sub CURSOR FOR SUBSCRIBE (SELECT * FROM t)")
                    # The FETCH executes the subscribe: it sequences on the
                    # session task and parks at the failpoint before
                    # dispatching to the coordinator. It fails once t_idx is
                    # dropped.
                    cur.execute("FETCH ALL sub WITH (timeout = '30s')")
                    cur.fetchall()
                    subscribe_outcome.append("ok")
            except Exception as e:
                subscribe_outcome.append(f"error: {e}")

        subscribe_thread = PropagatingThread(target=subscriber, name="subscriber")
        subscribe_thread.start()

        with c.sql_cursor() as control:
            assert subscriber_ready.wait(timeout=30), "subscriber failed to connect"
            # Arm: every subscribe now parks right after sequencing.
            control.execute(f"SET failpoints = '{failpoint}=pause'")
            failpoint_armed.set()
            # Give the subscriber time to sequence its SUBSCRIBE and park. It
            # stays parked until we turn the failpoint off, so this only has to
            # outlast planning and optimization, not race a narrow window.
            time.sleep(5)
            # Drop the index while the subscribe is parked: the coordinator
            # removes the index's compute collection.
            control.execute("DROP INDEX t_idx")
            # Resume the subscribe: shipping its dataflow now fails on the
            # missing index collection, which must surface as an error on the
            # subscribing session, not a coordinator panic.
            control.execute(f"SET failpoints = '{failpoint}=off'")

        subscribe_thread.join(timeout=30)

        # The parked subscribe must actually have failed on the dropped index;
        # otherwise the race didn't happen and the test is silently vacuous.
        assert subscribe_outcome, "subscriber thread did not finish"
        assert subscribe_outcome[0].startswith("error") and "was dropped" in (
            subscribe_outcome[0]
        ), f"expected the subscribe to fail on the dropped index, got: {subscribe_outcome[0]}"

        # A panic on the coordinator thread aborts the entire environmentd
        # process (src/ore/src/panic.rs); with no restart policy the container
        # stays down and this fresh connection raises.
        with c.sql_cursor() as cur:
            cur.execute("SELECT 1")
            assert cur.fetchone() == (1,)

        # Statement logging must have ended the failed subscribe exactly once
        # (the frontend logs the error end; the coordinator defuses its guard).
        logs = c.invoke("logs", "materialized", capture=True)
        assert (
            "duplicate end_statement_execution" not in logs.stdout
        ), "statement execution was ended twice; end-of-execution ownership handoff regressed"


def workflow_test_occ_zero_row_write_linearization(c: Composition) -> None:
    """A read-then-write that reports zero rows must not retire before the write
    that emptied its selection is readable through the timestamp oracle.

    The OCC path linearizes only its initial `as_of`, and its internal subscribe
    follows Persist visibility, which runs ahead of the oracle: the group
    committer appends before it applies the write timestamp. A DELETE or UPDATE
    can therefore consolidate its selection to empty against state no
    oracle-timestamped read can reach yet, report zero rows through
    `NoRowsMatched`, and return. A strict-serializable read issued after that
    response then still sees the row the response said was not there, and no
    serial order explains that history.

    The `group_commit_before_apply_write` failpoint holds the winning writer
    inside that window, the same one a second `environmentd` process opens on
    its own with no ordering against local Persist visibility.

    The winner is a blind INSERT into a second table rather than a write to the
    target, because a blind write takes its timestamp from the oracle before it
    parks. Its `W` is therefore below the target the UPDATE picks, so the UPDATE
    folds the winner's effect into an empty payload and reaches its zero-row answer
    without submitting anything, while the oracle still cannot serve reads at `W`.

    A winner that took a timestamped write, an OCC `DELETE` on the target for
    instance, does not witness this. `commit_timestamped` only peeks the oracle, so
    a parked one leaves the write timestamp untouched, the UPDATE picks `W` itself,
    and its submission queues behind the parked winner on the group committer. The
    refusal then cannot come back until the winner has applied `W`, so the answer
    is only ever reached after the oracle already covers it and the assertion below
    holds whether or not the zero-row path linearizes at all.

    NOTE: The premise relies on the UPDATE's frontier reaching `W + 1` even though
    the winner wrote a different table, which holds because a txns-shard append
    advances the readable upper of every registered table. If that ever stops
    holding, the UPDATE waits for its frontier rather than for the oracle, and an
    attempt passes without witnessing anything.
    """

    # Every txns-shard write parks here while armed, including the keepalives
    # that advance table uppers, so this has to be a bounded `sleep` and not a
    # `pause`: a keepalive would take the `pause` first and the winning INSERT
    # would never get to append. The window has to outlast a peek, one subscribe
    # dataflow installation, and the UPDATE's own wait for the oracle.
    failpoint = "group_commit_before_apply_write"
    arm = f"SET failpoints = '{failpoint}=sleep(10000)'"
    disarm = f"SET failpoints = '{failpoint}=off'"

    def occ_writes() -> tuple[int, int]:
        """Session read-then-writes sequenced through OCC, and how many of their
        write attempts lost the race for their write timestamp."""
        metric = "mz_occ_read_then_write_retry_count"
        metrics = c.exec(
            "materialized", "curl", "localhost:6878/metrics", capture=True
        ).stdout
        values = {}
        for suffix in ["count", "sum"]:
            prefix = f'{metric}_{suffix}{{caller="session"}} '
            values[suffix] = next(
                (
                    int(float(line.split()[1]))
                    for line in metrics.splitlines()
                    if line.startswith(prefix)
                ),
                0,
            )
        return values["count"], values["sum"]

    def guard_rows(cur: Cursor, key: int) -> int:
        """Rows of `guard` for `key`, which is what the UPDATE's selection reads."""
        cur.execute(f"SELECT count(*) FROM guard WHERE g = {key}".encode())
        row = cur.fetchone()
        assert row is not None
        return int(row[0])

    with c.override(Materialized()):
        c.up("materialized")
        c.sql("CREATE TABLE t (k int, v int)")
        # A row here empties the UPDATE's selection. Keyed per attempt, so an
        # attempt never starts from a selection an earlier one already emptied.
        c.sql("CREATE TABLE guard (g int)")

        sequenced = occ_writes()[0]
        c.sql("UPDATE t SET v = v + 1 WHERE k = 0")
        assert occ_writes()[0] > sequenced, "empty UPDATE did not reach OCC"

        # Connections are opened before the failpoint is armed: starting a session
        # appends to `mz_sessions`, which parks like any other write.
        with (
            c.sql_cursor() as control,
            c.sql_cursor() as probe,
            c.sql_cursor() as winner_cur,
            c.sql_cursor() as session,
        ):
            # A serializable read may pick a timestamp past the oracle's read
            # timestamp, so it sees the winner's append while a strict-serializable
            # read cannot.
            probe.execute("SET transaction_isolation = 'serializable'")

            # An attempt only says something while the window is open. The
            # failpoint's `sleep` can expire first, and then the guard row is
            # readable through the oracle and the UPDATE reports zero rows for the
            # ordinary reason. The witness below tells the two apart, and an
            # attempt that lost the window is retried with a fresh key.
            for attempt in range(1, 4):
                key = attempt
                c.sql(f"INSERT INTO t VALUES ({key}, 1)")
                armed = Event()

                def guard_winner(key: int = key) -> None:
                    armed.wait()
                    # Takes its timestamp from the oracle, lands its append, then
                    # parks before applying that timestamp to the oracle.
                    winner_cur.execute(f"INSERT INTO guard VALUES ({key})".encode())

                winner = PropagatingThread(target=guard_winner, name="winner")
                winner.start()
                control.execute(arm)
                armed.set()

                # The winner's append is visible in Persist from here on ...
                deadline = time.time() + 120
                while guard_rows(probe, key) == 0:
                    assert (
                        time.time() < deadline
                    ), "the winning INSERT never became visible in Persist"
                    time.sleep(0.1)
                # ... and the oracle cannot serve reads at it yet, which is what
                # puts us inside the window. This witness says nothing about the
                # UPDATE, so it stays valid once the zero-row path waits.
                before = guard_rows(session, key)

                conflicts = occ_writes()[1]
                started = time.time()
                session.execute(
                    f"UPDATE t SET v = v + 1 WHERE k = {key} "
                    f"AND NOT EXISTS (SELECT 1 FROM guard WHERE g = {key})".encode()
                )
                matched = session.rowcount
                elapsed = time.time() - started
                after = guard_rows(session, key)
                conflicts = occ_writes()[1] - conflicts

                control.execute(disarm)
                # `off` does not interrupt a `sleep` under way, so this waits out
                # the rest of the window.
                winner.join(timeout=120)
                assert not winner.is_alive(), "the winning INSERT never finished"

                print(
                    f"attempt {attempt}: UPDATE matched {matched} row(s) in "
                    f"{elapsed:.1f}s with {conflicts} write conflict(s); "
                    f"strict-serializable reads saw {before} guard row(s) before it "
                    f"and {after} after"
                )
                assert matched == 0, (
                    f"the UPDATE matched {matched} row(s) with the guard row already "
                    "visible, so it never took the zero-row path"
                )
                if before > 0:
                    # The guard row was already readable through the oracle, so
                    # the zero-row answer needed no linearization and this attempt
                    # witnesses nothing.
                    continue

                assert conflicts == 0, (
                    f"the UPDATE lost {conflicts} write conflict(s), so it submitted "
                    "a write and its answer came back only after the parked winner "
                    "applied, which leaves the assertion below with nothing to witness"
                )

                # Without the linearization the UPDATE returns while the oracle is
                # still below the guard row's timestamp, so this read lands below it
                # too and reports 0: a statement that answered "no rows" from state
                # the following read cannot see.
                assert after == 1, (
                    "the UPDATE reported zero rows matched from state the oracle had "
                    "not applied yet, and a strict-serializable read after it saw "
                    f"{after} guard row(s): the zero-row response was not linearized "
                    "against the write that emptied the selection"
                )
                break
            else:
                raise AssertionError(
                    "no attempt ran its UPDATE while the winning INSERT was "
                    "visible in Persist but not yet through the oracle, so the "
                    "window was never observed"
                )


def workflow_test_occ_sealed_input_write_stands_alone(c: Composition) -> None:
    """A read-then-write whose selection reads persisted state must commit as
    its own transaction, including when its subscribe ends on its own.

    The OCC path stages a mutation's diffs only when the selection reads
    nothing, because only then is the statement one that may belong to a
    transaction. A selection that reads persisted state commits inside the OCC
    loop and ends the implicit transaction it opened instead of spanning the
    rest of an extended-protocol pipeline, so a later failure there cannot undo
    it.

    Which of the two happens is decided twice, and the answers differ. Before
    the dataflow runs it is `depends_on()` on the selection. Once it runs it is
    whether the subscribe closed on its own, which it also does for a sealed
    persisted input: a `REFRESH AT` materialized view past its last refresh has
    an empty write frontier, so the sink's output frontier reaches the empty
    antichain. An `INSERT ... SELECT` over such a view reads persisted state and
    still takes the closed-channel exit. Only the syntactic answer may decide
    transaction membership, or whether a statement's rows survive would turn on
    an input passing its last refresh rather than on the statement.
    """

    def rows_surviving(write: str) -> int:
        """Rows left in `dst` once `write` has succeeded and the pipeline behind
        it has failed. Leaves `dst` empty again.

        `write` is sent as one extended-protocol pipeline with a failing
        statement behind it and no `Sync` between them. A pipeline is an
        implicit transaction, so rows going missing here is exactly `write`
        having joined that transaction instead of committing on its own.
        """
        with c.sql_connection() as conn:
            try:
                # psycopg pipelines the extended protocol only, and syncs when
                # the block ends. Autocommit keeps a `BEGIN` off the front,
                # which the OCC path would refuse outright.
                with conn.cursor() as cur, conn.pipeline():
                    cur.execute(write.encode())
                    cur.execute(b"SELECT 1 / 0")
            except DivisionByZero:
                pass
            else:
                raise AssertionError(f"the statement behind {write!r} succeeded")
        rows = c.sql_query("SELECT count(*) FROM dst")[0][0]
        c.sql("DELETE FROM dst")
        return rows

    with c.override(Materialized()):
        c.up("materialized")
        c.sql(dedent("""
                CREATE TABLE src (a int);
                INSERT INTO src VALUES (1), (2), (3);
                CREATE TABLE dst (a int);
                CREATE MATERIALIZED VIEW sealed WITH (REFRESH AT CREATION) AS
                    SELECT a FROM src;
                """))

        # An empty write frontier is what closes the subscribe, and it surfaces
        # as a NULL `write_frontier`. Hydration alone is not enough, so wait for
        # the seal rather than for the first successful read.
        sealed = """SELECT f.write_frontier IS NULL
                    FROM mz_internal.mz_frontiers f
                    JOIN mz_materialized_views m ON (m.id = f.object_id)
                    WHERE m.name = 'sealed'"""
        deadline = time.time() + 120
        while c.sql_query(sealed) != [(True,)]:
            assert (
                time.time() < deadline
            ), "the REFRESH AT CREATION materialized view never sealed"
            time.sleep(0.1)

        # Control: the same pipeline over `src`, whose subscribe never ends on
        # its own. It pins the harness, since rows lost here would mean the
        # pipeline was never an open transaction to begin with.
        write = "INSERT INTO dst SELECT a FROM src"
        rows = rows_surviving(write)
        assert rows == 3, f"{write} succeeded, then lost {3 - rows} of its 3 rows"

        metrics = c.exec(
            "materialized", "curl", "localhost:6878/metrics", capture=True
        ).stdout
        assert any(
            line.startswith(
                'mz_occ_read_then_write_retry_count_count{caller="session"} '
            )
            and float(line.split()[1]) > 0
            for line in metrics.splitlines()
        ), "persisted-input writes did not reach OCC"

        write = "INSERT INTO dst SELECT a FROM sealed"
        rows = rows_surviving(write)
        assert rows == 3, f"{write} succeeded, then lost {3 - rows} of its 3 rows"


def workflow_test_optimizer_panics_are_errors(c: Composition) -> None:
    """A panic during optimization fails the statement and leaves environmentd
    running, on every sequencing path and at every optimization stage the
    path reaches.

    Each path is meant to run the optimizer through `catch_unwind_optimize`,
    which turns a panic into an internal error. A path that calls the
    optimizer directly lets the panic reach the panic hook, which aborts the
    process; the OCC read-then-write path did that (SQL-686). The
    `optimize_mir_local`, `optimize_dataflow` and `finalize_dataflow`
    failpoints sit at the start of the three stages, so a path with two
    wrapped calls gets both of them exercised.
    """
    LOCAL = "optimize_mir_local"
    GLOBAL = "optimize_dataflow"
    LIR = "finalize_dataflow"
    # Statements are expected to fail, so nothing they would create exists
    # for the next round.
    cases = [
        ("SELECT * FROM t", [LOCAL, GLOBAL, LIR]),
        ("SUBSCRIBE (SELECT * FROM t)", [LOCAL, GLOBAL, LIR]),
        ("CREATE VIEW v2 AS SELECT * FROM t", [LOCAL]),
        ("CREATE MATERIALIZED VIEW mv AS SELECT * FROM t", [LOCAL, GLOBAL, LIR]),
        ("CREATE INDEX i ON t (a)", [GLOBAL, LIR]),
        ("DELETE FROM t WHERE a IN (SELECT a FROM v)", [LOCAL, GLOBAL, LIR]),
    ]

    def check(frontend_peek: bool) -> None:
        c.sql(
            f"ALTER SYSTEM SET enable_frontend_peek_sequencing = {frontend_peek}",
            port=6877,
            user="mz_system",
        )
        # The peek flag is read when a connection is set up, so use a fresh one.
        with c.sql_cursor() as cur:
            # A SUBSCRIBE that unexpectedly succeeds would otherwise wait for
            # rows forever.
            cur.execute("SET statement_timeout = '30s'")
            for statement, failpoints in cases:
                for failpoint in failpoints:
                    cur.execute(
                        f"SET failpoints = '{failpoint}=panic(forced optimizer panic)'".encode()
                    )
                    try:
                        cur.execute(statement.encode())
                    except DatabaseError as e:
                        assert "unexpected panic during query optimization" in str(e), (
                            statement,
                            failpoint,
                            e,
                        )
                    else:
                        raise AssertionError(
                            f"{statement!r} succeeded with {failpoint} set to panic"
                        )
                    finally:
                        cur.execute(f"SET failpoints = '{failpoint}=off'".encode())
            # The statements failed on their own; the process they ran in did not.
            cur.execute("SELECT count(*) FROM t")
            assert cur.fetchall() == [(1,)]

    with c.override(Materialized()):
        c.up("materialized")
        c.sql(dedent("""
                DROP TABLE IF EXISTS t CASCADE;
                CREATE TABLE t (a int);
                INSERT INTO t VALUES (1);
                CREATE VIEW v AS SELECT a FROM t;
                """))
        for frontend_peek in (False, True):
            check(frontend_peek)


def workflow_test_refresh_mv_warmup(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """
    Test REFRESH materialized view warmup behavior after envd restarts:
    1. Regression test for https://github.com/MaterializeInc/database-issues/issues/7574
       If an MV is past its last refresh, it shouldn't get rehydrated after a restart.
    2. Regression test for https://github.com/MaterializeInc/database-issues/issues/7543
       Bootstrapping should select an `as_of` for an MV dataflow in a way that allows it to warm up before its next
       refresh.
    """

    with c.override(
        Materialized(
            additional_system_parameter_defaults={
                "enable_refresh_every_mvs": "true",
            },
            support_external_clusterd=True,
        ),
        Testdrive(no_reset=True),
    ):
        c.up("materialized", Service("testdrive", idle=True))

        c.testdrive(input=dedent("""
                > CREATE CLUSTER cluster12 SIZE 'scale=1,workers=1';
                > SET cluster = cluster12;

                ## 1. Create a materialized view that has only one refresh, and takes at least a few seconds to hydrate.
                ##    (Currently, it's ~2 seconds on a release build.)
                > CREATE TABLE t1 (a int);
                > INSERT INTO t1 VALUES (10000000);

                > CREATE MATERIALIZED VIEW mv1 WITH (REFRESH AT CREATION) AS
                  SELECT count(*) FROM (SELECT generate_series(1,a) FROM t1);

                # Let's wait for its initial refresh to complete.
                > SELECT * FROM mv1;
                10000000

                # This INSERT shouldn't be visible in mv1, because we are past its only refresh.
                > INSERT INTO t1 VALUES (10000001);

                ## 2. Create an materialized view that will have its first refresh immediately, but it's next refresh is
                ##    a long time away.
                > CREATE TABLE t2 (a int);
                > INSERT INTO t2 VALUES (100);

                > CREATE MATERIALIZED VIEW mv2 WITH (REFRESH EVERY '1 day') AS
                  SELECT count(*) FROM (SELECT generate_series(1,a) FROM t2);

                > SELECT * FROM mv2;
                100

                > INSERT INTO t2 VALUES (1000);
                """))

        # Restart environmentd
        c.kill("materialized")
        c.up("materialized")

        c.testdrive(input=dedent("""
                ## 1. We shouldn't have a dataflow for mv1.
                > SELECT * FROM mz_introspection.mz_dataflows WHERE name = 'mv1';
                $ sleep-is-probably-flaky-i-have-justified-my-need-with-a-comment duration="500ms"
                > SELECT * FROM mz_introspection.mz_dataflows WHERE name = 'mv1';
                $ sleep-is-probably-flaky-i-have-justified-my-need-with-a-comment duration="500ms"
                > SELECT * FROM mz_introspection.mz_dataflows WHERE name = 'mv1';
                $ sleep-is-probably-flaky-i-have-justified-my-need-with-a-comment duration="500ms"
                > SELECT * FROM mz_introspection.mz_dataflows WHERE name = 'mv1';
                $ sleep-is-probably-flaky-i-have-justified-my-need-with-a-comment duration="500ms"
                > SELECT * FROM mz_introspection.mz_dataflows WHERE name = 'mv1';
                $ sleep-is-probably-flaky-i-have-justified-my-need-with-a-comment duration="500ms"
                > SELECT * FROM mz_introspection.mz_dataflows WHERE name = 'mv1';

                > SELECT * FROM mv1;
                10000000

                ## 2. Check that mv2's dataflow hydrates, even though we are a long time away from the next refresh.
                > SELECT hydrated
                  FROM mz_internal.mz_compute_hydration_statuses h JOIN mz_objects o ON (h.object_id = o.id)
                  WHERE name = 'mv2';
                true

                # Check that the next refresh hasn't happened yet.
                > INSERT INTO t2 VALUES (10000);
                > SELECT * FROM mv2;
                100
                """))


def catalog_protection_snapshot(c: Composition) -> dict:
    response = requests.get(
        f"http://localhost:{c.port('materialized', 6878)}/api/catalog/dump",
        timeout=10,
    )
    response.raise_for_status()
    return response.json()


def catalog_client_incarnations(c: Composition) -> dict[str, dict]:
    return catalog_protection_snapshot(c)["client_incarnations"]


def cluster_replica_incarnation(c: Composition, cluster: str) -> str:
    """Identify the sole user replica's durable client before retiring it."""
    with c.sql_cursor() as cursor:
        cursor.execute(
            "SELECT r.id FROM mz_cluster_replicas r "
            "JOIN mz_clusters c ON c.id = r.cluster_id WHERE c.name = %s",
            (cluster,),
        )
        [(replica_id,)] = cursor.fetchall()
    assert replica_id.startswith("u"), replica_id
    incarnations = catalog_client_incarnations(c)
    matches = [
        incarnation
        for incarnation, client in incarnations.items()
        if client["realization"] == {"Replica": {"User": int(replica_id[1:])}}
    ]
    assert len(matches) == 1, (replica_id, incarnations)
    return matches[0]


def wait_for_client_retirement(
    c: Composition,
    incarnations: Collection[str],
    successors: Collection[dict] = (),
    timeout: float = 60,
) -> None:
    # Observe explicit removal before the separate, short advancement measurement.
    # Retiring the exact execution also removes its grants atomically.
    deadline = time.monotonic() + timeout
    while True:
        snapshot = catalog_protection_snapshot(c)
        clients = snapshot["client_incarnations"]
        remaining = {key: clients[key] for key in incarnations if key in clients}
        grants = [
            grant
            for grant in snapshot["client_read_requirements"]
            if str(grant[0]) in incarnations
        ]
        if not remaining:
            assert not grants, f"retired executions still own grants: {grants}"
            if all(list(clients.values()).count(owner) == 1 for owner in successors):
                return
        assert (
            time.monotonic() < deadline
        ), f"executions not retired/replaced: {remaining}, expected {successors}, got {clients}"
        time.sleep(0.5)


def check_read_frontiers_not_stuck(c: Composition, object_names: list[str]):
    name_filter = ",".join(f"'{n}'" for n in object_names)
    query = f"""
        SELECT o.name, f.read_frontier
        FROM mz_internal.mz_frontiers f
        JOIN mz_objects o ON o.id = f.object_id
        WHERE o.name in ({name_filter});
        """

    # Because `mz_frontiers` isn't a linearizable relation it's possible that
    # we need to wait a bit for the objects' frontiers to show up.
    result = c.sql_query(query)
    if len(result) < len(object_names):
        time.sleep(2)
        result = c.sql_query(query)

    before = {r[0]: int(r[1]) for r in result}
    time.sleep(3)

    result = c.sql_query(query)
    after = {r[0]: int(r[1]) for r in result}

    for name in object_names:
        before_ = before[name]
        after_ = after[name]
        assert (
            before_ < after_
        ), f"read frontier of {name} is stuck, {before_} >= {after_}"


def workflow_test_refresh_mv_restart(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """
    Test REFRESH materialized views with envd restarts:

    1a. Restart just after a refresh, and then check after the next refresh that things still work.
    1b. Same as above, but turn off the replica before the restart, and then turn it back on after the restart.
    1c. Same as 1a, but with the MV reading from an index.
    1i. Same as 1a, but on an auto-scheduled cluster.
    1j. Same as 1a, but there is an index on the MV, and the refresh interval is large, so we are still before the next
        refresh after the restart.

    2a. Sleep through a refresh time after killing envd, then bring up envd and check that we recover.
    2b. Same as 2a, but manipulate replicas as in 1b.
    2c. Same as 2a, but with the MV reading from an index.
    2i. Same as 2a, but on an auto-scheduled cluster.
    2j. Same as 1j, but with the long sleep of 2a.

    3d. No replica while creating the MV, restart envd, and then create a replica
    3e. Same as 3d, but with an MV reading from an index.
    3f. Same as 3d, but with an MV that has a last refresh.
    3g. Same as 3e, but with an MV that has a last refresh.
    3h. Same as 3d, but with an MV that has a short refresh interval, so we miss several refreshes by the time we get a
        replica.

    When querying MVs after the restarts, perform the same queries with all combinations of
     - SERIALIZABLE / STRICT SERIALIZABLE,
     - with / without indexes on MVs.

    After each of 1., 2., and 3., check that the input table's read frontier keeps advancing.

    Also do some sanity checks on introspection objects related to REFRESH MVs.

    Other tests involving REFRESH MVs and envd restarts:
      * workflow_test_github_8734
      * workflow_test_refresh_mv_warmup
    """

    def check_introspection():
        c.testdrive(input=dedent("""
                # Wait for introspection objects to be populated.
                > SELECT count(*) > 0 FROM mz_catalog.mz_materialized_views;
                true
                > SELECT count(*) > 0 FROM mz_internal.mz_materialized_view_refresh_strategies;
                true
                > SELECT count(*) > 0 FROM mz_internal.mz_materialized_view_refreshes;
                true

                # Check that no MV is missing from any of the introspection objects.
                > SELECT *
                  FROM mz_materialized_views as mv
                  FULL OUTER JOIN mz_internal.mz_materialized_view_refresh_strategies mvrs ON (mv.id = mvrs.materialized_view_id)
                  WHERE mv.id IS NULL OR mvrs.materialized_view_id IS NULL;

                # Note that only REFRESH MVs show up in `mz_materialized_view_refreshes`.
                > WITH refresh_mvs AS (
                    SELECT materialized_view_id
                    FROM mz_internal.mz_materialized_view_refresh_strategies
                    WHERE type != 'on-commit'
                  )
                  SELECT *
                  FROM
                    refresh_mvs rmv
                    FULL OUTER JOIN mz_internal.mz_materialized_view_refreshes mvr ON (rmv.materialized_view_id = mvr.materialized_view_id)
                  WHERE rmv.materialized_view_id IS NULL OR mvr.materialized_view_id IS NULL;
                """))

    with c.override(
        Materialized(
            additional_system_parameter_defaults={
                "enable_refresh_every_mvs": "true",
                "enable_cluster_schedule_refresh": "true",
            },
            support_external_clusterd=True,
        ),
        Testdrive(no_reset=True),
    ):
        # We'll issue the same SQL commands in 1. and 2. (the only difference is we make the restart slow with a sleep),
        # so save the SQL commands in `before_restart` and `after_restart`.
        before_restart = dedent("""
            > CREATE TABLE t (x int);
            > INSERT INTO t VALUES (100);

            > CREATE CLUSTER cluster_acj SIZE 'scale=1,workers=1';
            > CREATE CLUSTER cluster_b SIZE 'scale=1,workers=1';
            > CREATE CLUSTER cluster_auto_scheduled (SIZE 'scale=1,workers=1', SCHEDULE = ON REFRESH);

            > CREATE MATERIALIZED VIEW mv_a
              IN CLUSTER cluster_acj
              WITH (REFRESH EVERY '20 sec' ALIGNED TO mz_now()::text::int8 + 2000) AS
              SELECT count(*) FROM (SELECT generate_series(1,x) FROM t);

            > CREATE MATERIALIZED VIEW mv_b
              IN CLUSTER cluster_b
              WITH (REFRESH EVERY '20 sec' ALIGNED TO mz_now()::text::int8 + 2000) AS
              SELECT count(*) FROM (SELECT generate_series(1,x) FROM t);

            > CREATE DEFAULT INDEX
              IN CLUSTER cluster_acj
              ON t;
            > CREATE MATERIALIZED VIEW mv_c
              IN CLUSTER cluster_acj
              WITH (REFRESH EVERY '20 sec' ALIGNED TO mz_now()::text::int8 + 2000) AS
              SELECT count(*) FROM (SELECT generate_series(1,x) FROM t);

            > CREATE MATERIALIZED VIEW mv_i
              IN CLUSTER cluster_auto_scheduled
              WITH (REFRESH EVERY '20 sec' ALIGNED TO mz_now()::text::int8 + 2000) AS
              SELECT count(*) FROM (SELECT generate_series(1,x) FROM t);

            > CREATE MATERIALIZED VIEW mv_j
              IN CLUSTER cluster_acj
              WITH (REFRESH EVERY '1000000 sec' ALIGNED TO mz_now()::text::int8 + 2000) AS
              SELECT count(*) FROM (SELECT generate_series(1,x) FROM t);

            > CREATE CLUSTER serving SIZE 'scale=1,workers=1';
            > CREATE CLUSTER serving_indexed SIZE 'scale=1,workers=1';

            > CREATE DEFAULT INDEX IN CLUSTER serving_indexed ON mv_a;
            > CREATE DEFAULT INDEX IN CLUSTER serving_indexed ON mv_b;
            > CREATE DEFAULT INDEX IN CLUSTER serving_indexed ON mv_c;
            > CREATE DEFAULT INDEX IN CLUSTER serving_indexed ON mv_i;
            > CREATE DEFAULT INDEX IN CLUSTER serving_indexed ON mv_j;

            # Let's wait for the MVs' initial refresh to complete.

            > SET cluster = 'serving';
            > SELECT * FROM mv_a;
            100
            > SELECT * FROM mv_b;
            100
            > SELECT * FROM mv_c;
            100
            > SELECT * FROM mv_i;
            100
            > SELECT * FROM mv_j;
            100
            > (SELECT * FROM mv_j)
              UNION
              (SELECT x + 1 FROM t);
            100
            101

            > SET cluster = 'serving_indexed';
            > SELECT * FROM mv_a;
            100
            > SELECT * FROM mv_b;
            100
            > SELECT * FROM mv_c;
            100
            > SELECT * FROM mv_i;
            100
            > SELECT * FROM mv_j;
            100
            > (SELECT * FROM mv_j)
              UNION
              (SELECT x + 1 FROM t);
            100
            101

            > INSERT INTO t VALUES (1000);

            > ALTER CLUSTER cluster_b SET (REPLICATION FACTOR 0);
            """)

        after_restart = dedent("""
            > ALTER CLUSTER cluster_b SET (REPLICATION FACTOR 2);

            > SET TRANSACTION_ISOLATION TO 'STRICT SERIALIZABLE';

            > SET cluster = 'serving';

            > SELECT * FROM mv_a;
            1100
            > SELECT * FROM mv_b;
            1100
            > SELECT * FROM mv_c;
            1100
            > SELECT * FROM mv_i;
            1100
            > SELECT * FROM mv_j;
            100
            > (SELECT * FROM mv_j)
              UNION
              (SELECT x + 1 FROM t);
            100
            101
            1001

            > SET cluster = 'serving_indexed';

            > SELECT * FROM mv_a;
            1100
            > SELECT * FROM mv_b;
            1100
            > SELECT * FROM mv_c;
            1100
            > SELECT * FROM mv_i;
            1100
            > SELECT * FROM mv_j;
            100
            > (SELECT * FROM mv_j)
              UNION
              (SELECT x + 1 FROM t);
            100
            101
            1001

            > SET TRANSACTION_ISOLATION TO 'SERIALIZABLE';

            > SET cluster = 'serving';

            > SELECT * FROM mv_a;
            1100
            > SELECT * FROM mv_b;
            1100
            > SELECT * FROM mv_c;
            1100
            > SELECT * FROM mv_i;
            1100
            > SELECT * FROM mv_j;
            100
            > (SELECT * FROM mv_j)
              UNION
              (SELECT x + 1 FROM t);
            100
            101
            1001

            > SET cluster = 'serving_indexed';

            > SELECT * FROM mv_a;
            1100
            > SELECT * FROM mv_b;
            1100
            > SELECT * FROM mv_c;
            1100
            > SELECT * FROM mv_i;
            1100
            > SELECT * FROM mv_j;
            100
            > (SELECT * FROM mv_j)
              UNION
              (SELECT x + 1 FROM t);
            100
            101
            1001
            """)

        c.up("materialized", Service("testdrive", idle=True))

        # 1. (quick restart)
        c.testdrive(input=before_restart)
        check_introspection()
        c.kill("materialized")
        c.up("materialized")
        check_introspection()
        c.testdrive(input=after_restart)
        check_read_frontiers_not_stuck(c, ["t"])
        check_introspection()

        # Reset the testing context.
        c.down(destroy_volumes=True)
        c.up("materialized", Service("testdrive", idle=True))

        # 2. (slow restart)
        c.testdrive(input=before_restart)
        check_introspection()
        c.kill("materialized")
        time.sleep(20)  # Sleep through the refresh interval of the above MVs
        c.up("materialized")
        check_introspection()
        c.testdrive(input=after_restart)
        check_read_frontiers_not_stuck(c, ["t"])
        check_introspection()

        # Reset the testing context.
        c.down(destroy_volumes=True)
        c.up("materialized", Service("testdrive", idle=True))

        # 3.
        c.testdrive(input=dedent("""
                > CREATE TABLE t (x int);
                > INSERT INTO t VALUES (100);

                > CREATE CLUSTER cluster_defgh (SIZE 'scale=1,workers=1', REPLICATION FACTOR 0);

                > CREATE MATERIALIZED VIEW mv_3h
                  IN CLUSTER cluster_defgh
                  WITH (REFRESH EVERY '1600 ms') AS
                  SELECT count(*) FROM (SELECT generate_series(1,x) FROM t);

                > CREATE MATERIALIZED VIEW mv_3d
                  IN CLUSTER cluster_defgh
                  WITH (REFRESH EVERY '100000 sec') AS
                  SELECT count(*) FROM (SELECT generate_series(1,x) FROM t);

                > CREATE MATERIALIZED VIEW mv_3f
                  IN CLUSTER cluster_defgh
                  WITH (REFRESH AT CREATION) AS
                  SELECT count(*) FROM (SELECT generate_series(1,x) FROM t);

                > CREATE DEFAULT INDEX
                  IN CLUSTER cluster_defgh
                  ON t;

                > CREATE MATERIALIZED VIEW mv_3e
                  IN CLUSTER cluster_defgh
                  WITH (REFRESH EVERY '100000 sec') AS
                  SELECT count(*) FROM (SELECT generate_series(1,x) FROM t);

                > CREATE MATERIALIZED VIEW mv_3g
                  IN CLUSTER cluster_defgh
                  WITH (REFRESH AT CREATION) AS
                  SELECT count(*) FROM (SELECT generate_series(1,x) FROM t);

                > CREATE CLUSTER serving_indexed SIZE 'scale=1,workers=1';
                > CREATE DEFAULT INDEX IN CLUSTER serving_indexed ON mv_3d;
                > CREATE DEFAULT INDEX IN CLUSTER serving_indexed ON mv_3e;
                > CREATE DEFAULT INDEX IN CLUSTER serving_indexed ON mv_3f;
                > CREATE DEFAULT INDEX IN CLUSTER serving_indexed ON mv_3g;
                > CREATE DEFAULT INDEX IN CLUSTER serving_indexed ON mv_3h;

                > INSERT INTO t VALUES (1000);
                """))

        check_introspection()
        c.kill("materialized")
        c.up("materialized")
        check_introspection()
        c.testdrive(input=dedent("""
                > ALTER CLUSTER cluster_defgh SET (REPLICATION FACTOR 2);

                > CREATE CLUSTER serving SIZE 'scale=1,workers=1';

                > SET TRANSACTION_ISOLATION TO 'STRICT SERIALIZABLE';

                > SET cluster = 'serving';

                > SELECT * FROM mv_3d
                100
                > SELECT * FROM mv_3e
                100
                > SELECT * FROM mv_3f
                100
                > SELECT * FROM mv_3g
                100

                > SELECT * FROM mv_3h;
                1100

                > INSERT INTO t VALUES (10000);

                > SELECT * FROM mv_3h;
                11100

                > SET cluster = 'serving_indexed';

                > SELECT * FROM mv_3d
                100
                > SELECT * FROM mv_3e
                100
                > SELECT * FROM mv_3f
                100
                > SELECT * FROM mv_3g
                100

                > SELECT * FROM mv_3h;
                11100

                > INSERT INTO t VALUES (10000);

                > SELECT * FROM mv_3h;
                21100

                > SET TRANSACTION_ISOLATION TO 'SERIALIZABLE';

                > SET cluster = 'serving';

                > SELECT * FROM mv_3d
                100
                > SELECT * FROM mv_3e
                100
                > SELECT * FROM mv_3f
                100
                > SELECT * FROM mv_3g
                100

                > SELECT * FROM mv_3h;
                21100

                > INSERT INTO t VALUES (10000);

                > SELECT * FROM mv_3h;
                31100

                > SET cluster = 'serving_indexed';

                > SELECT * FROM mv_3d
                100
                > SELECT * FROM mv_3e
                100
                > SELECT * FROM mv_3f
                100
                > SELECT * FROM mv_3g
                100

                > SELECT * FROM mv_3h;
                31100

                > INSERT INTO t VALUES (10000);

                > SELECT * FROM mv_3h;
                41100
                """))
        check_read_frontiers_not_stuck(c, ["t"])
        check_introspection()

        # Drop some MVs and check that this is reflected in the introspection objects.
        c.testdrive(input=dedent("""
                > DROP MATERIALIZED VIEW mv_3h;
                > DROP MATERIALIZED VIEW mv_3d;
                > SELECT * FROM mz_catalog.mz_materialized_views
                  WHERE name = 'mv_3h' OR name = 'mv_3d';
                """))
        check_introspection()


def workflow_test_github_8734(c: Composition) -> None:
    """
    Tests that REFRESH MVs on paused clusters don't unnecessarily hold back
    compaction of their inputs after an envd restart.

    Regression test for database-issues#8734.
    """

    def protection_evidence(label: str) -> None:
        try:
            response = requests.get(
                f"http://localhost:{c.port('materialized', 6878)}/api/catalog/dump",
                timeout=10,
            )
            response.raise_for_status()
            snapshot = response.json()
            objects = c.sql_query("""
                SELECT o.name, o.id, g.global_id FROM mz_objects o
                JOIN mz_internal.mz_object_global_ids g ON g.id = o.id
                WHERE o.name IN ('t', 'mv') ORDER BY o.name
            """)
            physical = {}
            with c.sql_connection(port=6877, user="mz_system") as conn:
                for name, item_id, _ in objects:
                    row = conn.execute(
                        sql.SQL("INSPECT SHARD {}").format(sql.Literal(item_id))
                    ).fetchone()
                    assert row is not None
                    physical[name] = {
                        key: row[0][key] for key in ("shard_id", "since", "upper")
                    }
            print(
                json.dumps(
                    {
                        "label": label,
                        "objects": objects,
                        "physical": physical,
                        **{
                            key: snapshot[key]
                            for key in (
                                "client_incarnations",
                                "client_read_requirements",
                                "maintained_read_requirements",
                                "collection_compaction_bounds",
                            )
                        },
                    }
                )
            )
        except Exception as error:
            print(f"Protection diagnostics failed ({label}): {error}")

    with c.override(
        Materialized(
            additional_system_parameter_defaults={
                "enable_refresh_every_mvs": "true",
                # Progress is measured over three seconds.
                "catalog_read_protection_publish_interval": "1s",
            },
            support_external_clusterd=True,
        ),
        Testdrive(no_reset=True),
    ):
        c.down(destroy_volumes=True)
        c.up("materialized", Service("testdrive", idle=True))

        # Create a REFRESH MV and wait for it to refresh once, then take down
        # its cluster.
        c.sql("""
            CREATE TABLE t (a int);

            CREATE CLUSTER test SIZE 'scale=1,workers=1';
            CREATE MATERIALIZED VIEW mv
                IN CLUSTER test
                WITH (REFRESH EVERY '60m')
                AS SELECT * FROM t;
            SELECT * FROM mv;
            """)
        incarnation = cluster_replica_incarnation(c, "test")
        c.sql("ALTER CLUSTER test SET (REPLICATION FACTOR 0)")
        wait_for_client_retirement(c, [incarnation])

        try:
            check_read_frontiers_not_stuck(c, ["t"])
        except Exception:
            protection_evidence("frontier-stuck-before-restart")
            raise

        # Restart envd, then verify that the table's frontier still advances.
        protection_evidence("before-restart")
        # All clients in this isolated fixture run in the container being killed.
        # Restart must replace their executions before measuring progress.
        retiring_clients = catalog_client_incarnations(c)
        c.kill("materialized")
        c.up("materialized")

        c.sql("SELECT * FROM mv")
        wait_for_client_retirement(c, retiring_clients, retiring_clients.values())

        try:
            check_read_frontiers_not_stuck(c, ["t"])
        except Exception:
            protection_evidence("frontier-stuck-after-restart")
            raise


def workflow_test_github_7798(c: Composition, parser: WorkflowArgumentParser) -> None:
    """Regression test for database-issues#7798."""

    with (
        c.override(
            Materialized(
                additional_system_parameter_defaults={
                    "unsafe_enable_unsafe_functions": "true",
                    "unsafe_enable_unorchestrated_cluster_replicas": "true",
                },
                support_external_clusterd=True,
            ),
            Testdrive(
                no_reset=True,
                default_timeout="10s",
            ),
        ),
        ExitStack() as stack,
    ):

        def check_frontiers_advance():
            c.testdrive(dedent(r"""
                $ set-regex match=0|\d{13,20} replacement=<TIMESTAMP>

                -- Run the frontier query once to make `tokio-postgres` collect type information.
                -- If we don't do this it will inject SELECTs into the transaction, making it fail.
                > SELECT write_frontier FROM mz_internal.mz_frontiers WHERE false

                > BEGIN
                > DECLARE c CURSOR FOR SUBSCRIBE (
                    SELECT write_frontier
                    FROM mz_internal.mz_frontiers
                    JOIN mz_tables ON (id = object_id)
                    WHERE name = 'lineitem'
                  )

                > FETCH 1 c
                <TIMESTAMP>  1 <TIMESTAMP>

                > FETCH 2 c
                <TIMESTAMP>  1 <TIMESTAMP>
                <TIMESTAMP> -1 <TIMESTAMP>

                > FETCH 2 c
                <TIMESTAMP>  1 <TIMESTAMP>
                <TIMESTAMP> -1 <TIMESTAMP>

                > ROLLBACK
                """))

        c.up("materialized", Service("testdrive", idle=True))

        # Create an unmanaged cluster that isn't restarted together with materialized,
        # and therein a source with subsources.
        c.sql(
            """
            CREATE CLUSTER source REPLICAS (
                replica1 (
                    STORAGECTL ADDRESSES ['clusterd1:2100'],
                    STORAGE ADDRESSES ['clusterd1:2103'],
                    COMPUTECTL ADDRESSES ['clusterd1:2101'],
                    COMPUTE ADDRESSES ['clusterd1:2102'],
                    WORKERS 2
                )
            );
            """,
        )

        [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
               FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
               WHERE c.name = 'source' AND r.name = 'replica1'""")
        catalog_options = native_catalog_options(c)
        stack.enter_context(
            c.override(
                Clusterd(
                    name="clusterd1",
                    workers=2,
                    options=[
                        f"--catalog-cluster-id={cluster_id}",
                        f"--catalog-replica-id={replica_id}",
                        *catalog_options,
                    ],
                ),
            )
        )
        c.up("clusterd1")

        c.sql(
            """
            CREATE SOURCE lgtpch
            IN CLUSTER source
            FROM LOAD GENERATOR TPCH (SCALE FACTOR 0.001, TICK INTERVAL '1s');

            CREATE TABLE customer FROM SOURCE lgtpch (REFERENCE customer);
            CREATE TABLE lineitem FROM SOURCE lgtpch (REFERENCE lineitem);
            CREATE TABLE nation FROM SOURCE lgtpch (REFERENCE nation);
            CREATE TABLE orders FROM SOURCE lgtpch (REFERENCE orders);
            CREATE TABLE part FROM SOURCE lgtpch (REFERENCE part);
            CREATE TABLE partsupp FROM SOURCE lgtpch (REFERENCE partsupp);
            CREATE TABLE region FROM SOURCE lgtpch (REFERENCE region);
            CREATE TABLE supplier FROM SOURCE lgtpch (REFERENCE supplier);
            """,
        )

        check_frontiers_advance()

        # Restart envd to force a storage reconciliation.
        c.kill("materialized")
        c.up("materialized")

        check_frontiers_advance()


def workflow_test_http_race_condition(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    c.up("materialized")

    def worker() -> None:
        end_time = time.time() + 60
        while time.time() < end_time:
            timeout = random.uniform(0.01, 1.0)
            rows = random.uniform(1, 10000)
            envd_port = c.port("materialized", 6876)
            try:
                result = requests.post(
                    f"http://localhost:{envd_port}/api/sql",
                    data=json.dumps(
                        {"query": f"select generate_series(1, {rows}::int8)"}
                    ),
                    headers={"content-type": "application/json"},
                    timeout=timeout,
                )
            except requests.exceptions.ReadTimeout:
                continue
            assert result.status_code == 200, result

    threads = []
    for j in range(100):
        thread = Thread(name=f"worker_{j}", target=worker)
        threads.append(thread)

    for thread in threads:
        thread.start()

    for thread in threads:
        thread.join()

    cleanup_seconds = 120 if ui.env_is_truthy("CI_COVERAGE_ENABLED") else 30
    stopping_time = datetime.now(UTC) + timedelta(seconds=cleanup_seconds)
    while datetime.now(UTC) < stopping_time:
        result = c.sql_query(
            "SELECT * FROM mz_internal.mz_sessions WHERE connection_id <> pg_backend_pid()"
        )
        if not result:
            break
        print(
            f"There are supposed to be no sessions remaining, but there are:\n{result}"
        )
    else:
        raise RuntimeError(f"Sessions did not clean up after {cleanup_seconds}s")


def workflow_test_cmv_replica_alter_race(c: Composition) -> None:
    """Regression test for SQL-304.

    Concurrently creating a `REPLICA`-targeted materialized view and
    `ALTER CLUSTER ... SET (REPLICATION FACTOR ...)` used to panic
    environmentd when the targeted replica was dropped between
    planning and the catalog transaction.
    """
    with c.override(
        Materialized(
            propagate_crashes=False,
            sanity_restart=False,
            additional_system_parameter_defaults={
                "enable_replica_targeted_materialized_views": "true",
            },
        ),
    ):
        c.up("materialized")
        c.sql(
            "CREATE CLUSTER race_target "
            "(SIZE 'scale=1,workers=1', REPLICATION FACTOR 2)"
        )

        ctes = ", ".join(
            f"s{i} AS (SELECT generate_series AS x FROM generate_series(1, 50))"
            for i in range(6)
        )
        joins = " ".join(
            f"JOIN s{i} ON s0.x % {i + 2} = s{i}.x % {i + 2}" for i in range(1, 6)
        )
        heavy = (
            f"WITH {ctes} "
            f"SELECT s0.x, COUNT(*), "
            f"SUM(s0.x + s1.x + s2.x + s3.x + s4.x + s5.x) "
            f"FROM s0 {joins} GROUP BY s0.x"
        )

        deadline = time.monotonic() + 30

        def mv_worker(idx: int) -> None:
            i = 0
            while time.monotonic() < deadline:
                try:
                    c.sql(
                        f"CREATE MATERIALIZED VIEW mv_{idx}_{i} "
                        f"IN CLUSTER race_target REPLICA r2 AS {heavy}"
                    )
                except DatabaseError:
                    # Concurrent drop of the target replica surfaces as a
                    # `ChangedPlan` error after the fix. The point of the
                    # test is that environmentd does not panic.
                    pass
                i += 1

        def flipper() -> None:
            while time.monotonic() < deadline:
                for rf in (1, 2):
                    c.sql(f"ALTER CLUSTER race_target SET (REPLICATION FACTOR {rf})")

        threads = [PropagatingThread(target=mv_worker, args=(i,)) for i in range(8)] + [
            PropagatingThread(target=flipper)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        # If environmentd had panicked, this would raise.
        c.sql("SELECT 1")


def workflow_test_read_frontier_advancement(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """
    Tests that in a set of dependent healthy compute collections all read
    frontiers keep advancing continually. This is to protect against
    regressions in downgrading read holds.
    """

    # Keep the publication period within the three-second progress samples.
    with c.override(
        Materialized(
            propagate_crashes=False,
            external_metadata_store=True,
            additional_system_parameter_defaults={
                "unsafe_enable_unsafe_functions": "true",
                "unsafe_enable_unorchestrated_cluster_replicas": "true",
                "catalog_read_protection_publish_interval": "1s",
            },
            support_external_clusterd=True,
        )
    ):
        c.up("materialized")

        # Create various dataflows on a cluster with multiple replicas, to also
        # test tracking of per-replica read holds.
        c.sql(
            """
            CREATE CLUSTER test SIZE 'scale=2,workers=2', REPLICATION FACTOR 4;
            SET cluster = test;

            CREATE TABLE t1 (x int);
            CREATE TABLE t2 (y int);

            CREATE VIEW v1 AS SELECT * FROM t1 JOIN t2 ON (x = y);
            CREATE DEFAULT INDEX ON v1;

            CREATE VIEW v2 AS SELECT x + 1 AS a, y + 2 AS b FROM v1;
            CREATE DEFAULT INDEX ON v2;

            CREATE MATERIALIZED VIEW mv1 AS SELECT * FROM v2;
            CREATE DEFAULT INDEX ON mv1;

            CREATE MATERIALIZED VIEW mv2 AS SELECT * FROM mv1, t1;

            -- wait for dataflows to hydrate
            SELECT 1 FROM v1, v2, mv1, mv2;
            """,
        )

        # Run a subscribe in a different thread.
        def subscribe():
            cursor = c.sql_cursor()
            cursor.execute("SET cluster = test")
            cursor.execute("BEGIN")
            cursor.execute("DECLARE sub CURSOR FOR SUBSCRIBE (SELECT * FROM mv2)")
            try:
                # This should hang until the cluster is dropped. The timeout is
                # only a failsafe.
                cursor.execute("FETCH ALL sub WITH (timeout = '30s')")
            except DatabaseError as exc:
                assert exc.sqlstate == "42704", exc
                assert (
                    exc.diag.message_primary
                    == "relation 'materialize.public.mv2' was dropped"
                ), exc

        subscribe_thread = Thread(target=subscribe)
        subscribe_thread.start()

        # Wait for the subscribe to start and frontier introspection to be refreshed.
        time.sleep(3)

        # Check that read frontiers advance.
        def collect_read_frontiers() -> dict[str, int]:
            output = c.sql_query("""
                SELECT object_id, read_frontier
                FROM mz_internal.mz_frontiers
                WHERE object_id LIKE 'u%'
                """)
            frontiers = {}
            for row in output:
                name, frontier = row
                frontiers[name] = int(frontier)
            return frontiers

        frontiers1 = collect_read_frontiers()
        time.sleep(3)
        frontiers2 = collect_read_frontiers()

        for id_ in frontiers1:
            a, b = frontiers1[id_], frontiers2[id_]
            assert a < b, f"read frontier of {id_} has not advanced: {a} -> {b}"

        # Drop the cluster to cancel the subscribe.
        c.sql("DROP CLUSTER test CASCADE")
        subscribe_thread.join()


def workflow_test_adhoc_system_indexes(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """
    Tests that the system user can create ad-hoc system indexes and that they
    are handled normally by the system.
    """

    c.up("materialized")

    # The system user should be able to create a new index on a catalog object
    # in the mz_catalog_server cluster.
    c.sql(
        """
        SET cluster = mz_catalog_server;
        CREATE INDEX mz_test_idx1 ON mz_tables (char_length(name));
        """,
        port=6877,
        user="mz_system",
    )

    output = c.sql_query("""
        SELECT i.id, o.name, c.name
        FROM mz_indexes i
        JOIN mz_objects o ON (i.on_id = o.id)
        JOIN mz_clusters c ON (i.cluster_id = c.id)
        WHERE i.name = 'mz_test_idx1'
        """)
    assert output[0] == ("u1", "mz_tables", "mz_catalog_server"), output
    output = c.sql_query("EXPLAIN SELECT * FROM mz_tables WHERE char_length(name) = 8")
    assert "mz_test_idx1" in output[0][0], output
    output = c.sql_query("SELECT * FROM mz_tables WHERE char_length(name) = 8")
    assert len(output) > 0

    # The system user should be able to create a new index on an unstable
    # catalog object in the mz_catalog_server cluster if
    # `unsafe_enable_unstable_dependencies` is set.
    c.sql(
        """
        ALTER SYSTEM SET unsafe_enable_unstable_dependencies = on;
        SET cluster = mz_catalog_server;
        CREATE INDEX mz_test_idx2 ON mz_internal.mz_compute_hydration_statuses (hydrated);
        ALTER SYSTEM SET unsafe_enable_unstable_dependencies = off;
        """,
        port=6877,
        user="mz_system",
    )

    output = c.sql_query("""
        SELECT i.id, o.name, c.name
        FROM mz_indexes i
        JOIN mz_objects o ON (i.on_id = o.id)
        JOIN mz_clusters c ON (i.cluster_id = c.id)
        WHERE i.name = 'mz_test_idx2'
        """)
    assert output[0] == (
        "u2",
        "mz_compute_hydration_statuses",
        "mz_catalog_server",
    ), output
    output = c.sql_query(
        "EXPLAIN SELECT * FROM mz_internal.mz_compute_hydration_statuses WHERE hydrated"
    )
    assert "mz_test_idx2" in output[0][0]
    output = c.sql_query(
        "SELECT * FROM mz_internal.mz_compute_hydration_statuses WHERE hydrated"
    )
    assert len(output) > 0

    # Make sure everything the new indexes survive a restart.

    c.kill("materialized")
    c.up("materialized")

    output = c.sql_query("""
        SELECT i.id, o.name, c.name
        FROM mz_indexes i
        JOIN mz_objects o ON (i.on_id = o.id)
        JOIN mz_clusters c ON (i.cluster_id = c.id)
        WHERE i.name LIKE 'mz_test_idx%'
        ORDER BY id
        """)
    assert output[0] == ("u1", "mz_tables", "mz_catalog_server"), output
    assert output[1] == (
        "u2",
        "mz_compute_hydration_statuses",
        "mz_catalog_server",
    ), output

    # Make sure the new indexes can be dropped again.
    c.sql(
        """
        DROP INDEX mz_test_idx1;
        DROP INDEX mz_internal.mz_test_idx2;
        """,
        port=6877,
        user="mz_system",
    )

    output = c.sql_query("""
        SELECT i.id, o.name, c.name
        FROM mz_indexes i
        JOIN mz_objects o ON (i.on_id = o.id)
        JOIN mz_clusters c ON (i.cluster_id = c.id)
        WHERE i.name LIKE 'mz_test_idx%'
        ORDER BY id
        """)
    assert not output, output


def workflow_test_mz_introspection_cluster_compat(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """
    Tests that usages of the `mz_introspection` cluster and the
    `auto_route_introspection_queries` variable, which both have been renamed,
    are automatically translated to the new names.
    """

    c.up("materialized")

    with c.override(
        Testdrive(no_reset=True),
    ):
        c.up("materialized", Service("testdrive", idle=True))

        # Setting variables through `SET <variable>`.
        c.testdrive(dedent("""
                > SHOW cluster
                quickstart

                > SET cluster = mz_introspection
                > SHOW cluster
                mz_catalog_server

                > SHOW auto_route_catalog_queries
                on

                > SET auto_route_introspection_queries = off
                > SHOW auto_route_catalog_queries
                off

                > RESET cluster
                > SHOW cluster
                quickstart

                > RESET auto_route_introspection_queries
                > SHOW auto_route_catalog_queries
                on
                """))

        # Setting variables through `ALTER ROLE`.
        c.sql("""
            ALTER ROLE materialize SET cluster = mz_introspection;
            ALTER ROLE materialize SET auto_route_introspection_queries = off;
            """)
        c.testdrive(dedent("""
                > SHOW cluster
                mz_catalog_server
                > SHOW auto_route_catalog_queries
                off
                """))
        c.sql("""
            ALTER ROLE materialize RESET cluster;
            ALTER ROLE materialize RESET auto_route_introspection_queries;
            """)
        c.testdrive(dedent("""
                > SHOW cluster
                quickstart
                > SHOW auto_route_catalog_queries
                on
                """))

        # Setting variables through the connection string.
        port = c.default_port("materialized")
        url = (
            f"postgres://materialize@localhost:{port}?options="
            "--cluster%3Dmz_introspection%20"
            "--auto_route_introspection_queries%3Doff"
        )
        with psycopg.connect(url) as conn:
            with conn.cursor() as cur:
                cur.execute("SHOW cluster")
                row = cur.fetchone()
                assert row == ("mz_catalog_server",), row

                cur.execute("SHOW auto_route_catalog_queries")
                row = cur.fetchone()
                assert row == ("off",), row


def workflow_test_unified_introspection_during_replica_disconnect(c: Composition):
    """
    Test that unified introspection data collected for a replica remains
    available after the replica disconnects, until it sends updated
    introspection data.
    """

    with c.override(
        Materialized(
            additional_system_parameter_defaults={
                "unsafe_enable_unsafe_functions": "true",
                "unsafe_enable_unorchestrated_cluster_replicas": "true",
            },
            support_external_clusterd=True,
        ),
        Testdrive(
            no_reset=True,
            default_timeout="10s",
        ),
    ):
        c.up("materialized", "clusterd1", Service("testdrive", idle=True))

        # Set up an unorchestrated replica with a couple dataflows.
        c.sql("""
            CREATE CLUSTER test REPLICAS (
                test (
                    STORAGECTL ADDRESSES ['clusterd1:2100'],
                    STORAGE ADDRESSES ['clusterd1:2103'],
                    COMPUTECTL ADDRESSES ['clusterd1:2101'],
                    COMPUTE ADDRESSES ['clusterd1:2102'],
                    WORKERS 2
                )
            );
            SET cluster = test;

            CREATE TABLE t (a int);
            CREATE INDEX idx ON t (a);
            CREATE MATERIALIZED VIEW mv AS SELECT * FROM t;
            """)

        output = c.sql_query("SELECT id FROM mz_cluster_replicas WHERE name = 'test'")
        replica_id = output[0][0]

        # Wait for the dataflows to be reported as hydrated.
        c.testdrive(dedent(f"""
                > SELECT o.name, h.time_ns IS NOT NULL
                  FROM mz_internal.mz_compute_hydration_times h
                  JOIN mz_objects o ON o.id = h.object_id
                  WHERE
                      h.replica_id = '{replica_id}' AND
                      h.object_id LIKE 'u%'
                idx true
                mv  true
                """))

        output = c.sql_query(f"""
            SELECT sum(time_ns)
            FROM mz_internal.mz_compute_hydration_times
            WHERE replica_id = '{replica_id}'
            """)
        previous_times = output[0][0]

        # Kill the replica, wait for a bit for envd to notice, then restart it.
        c.kill("clusterd1")
        time.sleep(5)

        # Verify that the hydration times are still queryable.
        c.testdrive(dedent(f"""
                > SELECT o.name, h.time_ns IS NOT NULL
                  FROM mz_internal.mz_compute_hydration_times h
                  JOIN mz_objects o ON o.id = h.object_id
                  WHERE
                      h.replica_id = '{replica_id}' AND
                      h.object_id LIKE 'u%'
                idx true
                mv  true
                """))

        # Restart the replica, wait for it to report a new set of hydration times.
        c.up("clusterd1")

        c.testdrive(dedent(f"""
                > SELECT sum(time_ns) != {previous_times}
                  FROM mz_internal.mz_compute_hydration_times
                  WHERE replica_id = '{replica_id}'
                true
                """))


def workflow_test_reconfiguration_lag_gate(c: Composition) -> None:
    c.up("materialized")
    c.sql(
        """
        ALTER SYSTEM SET enable_background_alter_cluster = true;
        ALTER SYSTEM SET enable_cluster_reconfiguration_lag_gate = true;
        ALTER SYSTEM SET cluster_reconfiguration_allowed_lag = '0s';
        ALTER SYSTEM SET cluster_controller_tick_interval = '100ms';
        SET failpoints = 'cluster_controller_hold_readiness=return';
        """,
        user="mz_system",
        port=6877,
    )
    c.sql("""
        CREATE CLUSTER lag_gate SIZE 'scale=1,workers=1';
        CREATE TABLE lag_gate_table (a int);
        CREATE DEFAULT INDEX IN CLUSTER lag_gate ON lag_gate_table;
        INSERT INTO lag_gate_table VALUES (1);
        ALTER CLUSTER lag_gate SET (SIZE = 'scale=1,workers=2');
        """)

    def wait_for(query: str) -> None:
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            if c.sql_query(query) == [(True,)]:
                return
            time.sleep(0.1)
        raise AssertionError(f"condition did not become true: {query}")

    replicas = """
        SELECT r.id FROM mz_cluster_replicas r
        JOIN mz_clusters c ON c.id = r.cluster_id
        WHERE c.name = 'lag_gate'
    """
    wait_for(f"SELECT count(*) = 2 FROM ({replicas})")
    outgoing, target = sorted(
        (row[0] for row in c.sql_query(replicas)), key=lambda id: int(id[1:])
    )
    index_id = c.sql_query("""
        SELECT i.id FROM mz_indexes i JOIN mz_tables t ON i.on_id = t.id
        WHERE t.name = 'lag_gate_table'
        """)[0][0]
    wait_for(f"""
        SELECT count(*) = 2 AND bool_and(hydrated)
        FROM mz_internal.mz_compute_hydration_statuses
        WHERE object_id = '{index_id}' AND replica_id IN ('{outgoing}', '{target}')
        """)

    # The process orchestrator records each worker process in its service's
    # run directory. Stop only the replacement after real hydration, leaving
    # its connection and the outgoing replica running.
    pid_files = c.exec(
        "materialized",
        "find",
        "/tmp",
        "-path",
        f"*/cluster-*-replica-{target}-gen-*/0.pid",
        capture=True,
    ).stdout.splitlines()
    assert len(pid_files) == 1, pid_files
    pid = c.exec(
        "materialized", "head", "-n", "1", pid_files[0], capture=True
    ).stdout.strip()
    assert pid.isdigit(), pid
    c.exec("materialized", "kill", "-STOP", pid)
    try:
        c.sql("INSERT INTO lag_gate_table VALUES (2)")
        wait_for(f"""
            SELECT old.write_frontier > new.write_frontier
            FROM mz_catalog.mz_cluster_replica_frontiers old
            JOIN mz_catalog.mz_cluster_replica_frontiers new USING (object_id)
            WHERE old.object_id = '{index_id}'
              AND old.replica_id = '{outgoing}' AND new.replica_id = '{target}'
            """)
        c.sql(
            "SET failpoints = 'cluster_controller_hold_readiness=off'",
            user="mz_system",
            port=6877,
        )
        # Observe an actual failed readiness probe before asserting retention.
        # Merely sleeping and checking the catalog could pass without a probe.
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            assert len(c.sql_query(replicas)) == 2, "cut over to a lagging replacement"
            logs = c.invoke("logs", "materialized", capture=True).stdout
            if any(
                "collections are not ready" in line
                and re.search(
                    rf"lagging_ticks=\{{[^}}]*User\({index_id[1:]}\): [1-9][0-9]*", line
                )
                for line in logs.splitlines()
            ):
                break
            time.sleep(0.1)
        else:
            raise AssertionError("no lagging replacement readiness probe observed")
        assert len(c.sql_query(replicas)) == 2
        assert c.sql_query("SELECT size FROM mz_clusters WHERE name = 'lag_gate'") == [
            ("scale=1,workers=1",)
        ]
    finally:
        c.exec("materialized", "kill", "-CONT", pid)
        c.sql(
            "SET failpoints = 'cluster_controller_hold_readiness=off'",
            user="mz_system",
            port=6877,
        )

    wait_for("""
        SELECT size = 'scale=1,workers=2' FROM mz_clusters WHERE name = 'lag_gate'
        """)
    wait_for(f"SELECT count(*) = 1 FROM ({replicas})")
    assert c.sql_query(replicas) == [(target,)]


def workflow_test_zero_downtime_reconfigure(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """
    Tests reconfiguring a managed cluster with zero downtime
    """
    with c.override(
        Testdrive(no_reset=True),
    ):
        c.up(
            "materialized",
            "clusterd1",
            "kafka",
            "schema-registry",
            Service("testdrive", idle=True),
        )
        c.testdrive(
            dedent("""
            $ kafka-create-topic topic=graceful-reconfig

            $ kafka-ingest topic=graceful-reconfig format=bytes key-format=bytes key-terminator=: repeat=1000
            key${kafka-ingest.iteration}:value${kafka-ingest.iteration}

            $ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
            CREATE CLUSTER cluster1 ( SIZE = 'scale=1,workers=1');
            GRANT ALL ON CLUSTER cluster1 TO materialize;

            > SET CLUSTER = cluster1;

            > CREATE TABLE t (a int);
            > CREATE DEFAULT INDEX ON t;
            > INSERT INTO t VALUES (42);

            > CREATE CONNECTION kafka_conn
              TO KAFKA (BROKER '${testdrive.kafka-addr}', SECURITY PROTOCOL PLAINTEXT)

            > CREATE CONNECTION csr_conn TO CONFLUENT SCHEMA REGISTRY (
                URL '${testdrive.schema-registry-url}'
              )

            > CREATE SOURCE kafka_src
              IN CLUSTER cluster1
              FROM KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-graceful-reconfig-${testdrive.seed}')

            > CREATE TABLE kafka_tbl
              FROM SOURCE kafka_src (REFERENCE "testdrive-graceful-reconfig-${testdrive.seed}")
              KEY FORMAT TEXT
              VALUE FORMAT TEXT
              ENVELOPE UPSERT
            """),
        )
        # Drive the controller tick down so the reconfiguration converges quickly.
        c.sql(
            "ALTER SYSTEM SET cluster_controller_tick_interval = '5ms'",
            port=6877,
            user="mz_system",
        )

        # No reconfiguration in flight yet: exactly the one managed replica.
        replicas = c.sql_query("""
            SELECT mz_cluster_replicas.name
            FROM mz_cluster_replicas, mz_clusters WHERE
            mz_cluster_replicas.cluster_id = mz_clusters.id AND mz_clusters.name='cluster1';
            """)
        assert replicas == [
            ("r1",)
        ], f"Cluster should only have one replica prior to alter, found {replicas}"

        # Kick off a graceful reconfiguration. With the controller owning the
        # replica set and background ALTER on, this writes a durable
        # reconfiguration record and returns immediately; the controller brings up
        # a fresh target replica alongside r1, re-hydrates it, then cuts the
        # realized size over and drops r1. Explicit ON TIMEOUT COMMIT ensures the
        # reconfiguration commits even if its deadline passes during the restart
        # below.
        c.sql(
            """
            ALTER CLUSTER cluster1 SET (SIZE = 'scale=1,workers=2') WITH (WAIT UNTIL READY (TIMEOUT '10s', ON TIMEOUT 'COMMIT'))
            """,
            port=6877,
            user="mz_system",
        )

        # Wait until the reconfiguration is in flight (the controller has brought
        # up the target replica alongside r1) so the restart interrupts it.
        for _ in range(60):
            replicas = c.sql_query("""
                SELECT mz_cluster_replicas.name
                FROM mz_cluster_replicas, mz_clusters
                WHERE mz_cluster_replicas.cluster_id = mz_clusters.id
                AND mz_clusters.name='cluster1';
                """)
            if len(replicas) >= 2:
                break
            time.sleep(0.5)

        # The controller never creates a legacy "-pending" replica.
        pending = c.sql_query("""
            SELECT cr.name
            FROM mz_internal.mz_pending_cluster_replicas ur
            INNER join mz_cluster_replicas cr ON cr.id=ur.id
            INNER join mz_clusters c ON c.id=cr.cluster_id
            WHERE c.name = 'cluster1';
            """)
        assert (
            len(pending) == 0
        ), f"controller reconfiguration must not use pending replicas, found {pending}"

        # Restart environmentd while the reconfiguration may still be in flight.
        c.kill("materialized")
        c.up("materialized")

        # The reconfiguration record is durable, so the controller resumes and
        # completes it across the restart: the realized size cuts over and the
        # cluster settles back to a single managed replica at the new size.
        size = None
        for _ in range(120):
            size = c.sql_query("SELECT size FROM mz_clusters WHERE name='cluster1';")
            if size == [("scale=1,workers=2",)]:
                break
            time.sleep(1)
        assert size == [
            ("scale=1,workers=2",)
        ], f"reconfiguration did not complete across the restart, size is {size}"

        replicas = c.sql_query("""
            SELECT mz_cluster_replicas.size
            FROM mz_cluster_replicas, mz_clusters
            WHERE mz_cluster_replicas.cluster_id = mz_clusters.id
            AND mz_clusters.name='cluster1';
            """)
        assert replicas == [
            ("scale=1,workers=2",)
        ], f"Expected one replica at the new size, found {replicas}"

        # The source's data survived the zero-downtime reconfiguration.
        c.testdrive(dedent("""
            > SELECT count(*) FROM kafka_tbl
            1000
            """))


def workflow_test_pending_replica_audit_events(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """
    Regression test: a cluster reconfiguration interrupted by an environmentd
    restart must not orphan a replica in mz_audit_events. The controller's
    reconfiguration record is durable, so on restart the controller resumes and
    completes the reconfiguration; every cluster-replica "create" must still end
    up matched by a "drop" (unless the replica still exists), with no leftover
    legacy "-pending" replica.
    """
    c.up("materialized")

    # Drive the controller tick down so the (empty) cluster's reconfiguration
    # converges quickly.
    c.sql(
        """
        ALTER SYSTEM SET cluster_controller_tick_interval = '5ms';
        CREATE CLUSTER test_audit (SIZE = 'scale=1,workers=1');
        GRANT ALL ON CLUSTER test_audit TO materialize;
        """,
        port=6877,
        user="mz_system",
    )

    # Kick off a background graceful reconfiguration. With the controller owning
    # the replica set and background ALTER on, this writes a durable
    # reconfiguration record and returns immediately; the controller brings up a
    # fresh target replica, cuts the size over, and drops the old one. `WAIT FOR`
    # uses the safe rollback action with a long deadline, and the in-flight
    # reconfiguration finalizes once the (empty) target hydrates.
    c.sql(
        """
        ALTER CLUSTER test_audit SET (SIZE = 'scale=1,workers=2') WITH (WAIT FOR '300s')
        """,
        port=6877,
        user="mz_system",
    )

    # The controller never creates a legacy "-pending" replica.
    pending = c.sql_query("""
        SELECT cr.name
        FROM mz_internal.mz_pending_cluster_replicas pr
        JOIN mz_cluster_replicas cr ON cr.id = pr.id
        JOIN mz_clusters c ON c.id = cr.cluster_id
        WHERE c.name = 'test_audit';
        """)
    assert (
        len(pending) == 0
    ), f"controller reconfiguration must not use pending replicas, found {pending}"

    # Kill envd while the reconfiguration may still be in flight, then restart.
    c.kill("materialized")
    c.up("materialized")

    # The controller resumes the durable reconfiguration and completes it: the
    # cluster settles on a single managed replica at the new size.
    replicas = None
    for _ in range(120):
        replicas = c.sql_query("""
            SELECT cr.size FROM mz_cluster_replicas cr
            JOIN mz_clusters c ON c.id = cr.cluster_id
            WHERE c.name = 'test_audit';
            """)
        if replicas == [("scale=1,workers=2",)]:
            break
        time.sleep(1)
    assert replicas == [
        ("scale=1,workers=2",)
    ], f"reconfiguration did not complete across the restart, found {replicas}"

    # No leftover pending replica.
    pending = c.sql_query("""
        SELECT cr.name
        FROM mz_internal.mz_pending_cluster_replicas pr
        JOIN mz_cluster_replicas cr ON cr.id = pr.id
        JOIN mz_clusters c ON c.id = cr.cluster_id
        WHERE c.name = 'test_audit';
        """)
    assert (
        len(pending) == 0
    ), f"Expected no pending replica after restart, found {pending}"

    # Verify that every 'create' of a cluster-replica in
    # mz_audit_events has a matching 'drop' (or the replica still
    # exists).  We check specifically for cluster 'test_audit'.
    unmatched = c.sql_query("""
        SELECT details::json->>'replica_name'
        FROM mz_audit_events
        WHERE object_type = 'cluster-replica'
          AND event_type = 'create'
          AND details::json->>'cluster_name' = 'test_audit'
          AND details::json->>'replica_name' NOT IN (
              SELECT cr.name FROM mz_cluster_replicas cr
              JOIN mz_clusters c ON c.id = cr.cluster_id
              WHERE c.name = 'test_audit'
          )
          AND details::json->>'replica_name' NOT IN (
              SELECT details::json->>'replica_name'
              FROM mz_audit_events
              WHERE object_type = 'cluster-replica'
                AND event_type = 'drop'
                AND details::json->>'cluster_name' = 'test_audit'
          );
        """)
    assert unmatched == [], f"Found create events without matching drop: {unmatched}"

    # Clean up.
    c.sql(
        """
        DROP CLUSTER test_audit CASCADE;
        """,
        port=6877,
        user="mz_system",
    )


def workflow_test_system_cluster_audit_events(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """
    Tests that system cluster and replica create events appear in
    mz_audit_events after a fresh startup.
    """
    c.up("materialized")

    # Verify that create events exist for the builtin system clusters.
    system_cluster_creates = c.sql_query("""
        SELECT event_type, object_type, details->>'name'
        FROM mz_audit_events
        WHERE event_type = 'create'
          AND object_type = 'cluster'
          AND details->>'id' LIKE 's%'
        ORDER BY details->>'name';
        """)
    system_cluster_names = [row[2] for row in system_cluster_creates]
    for expected in [
        "mz_analytics",
        "mz_catalog_server",
        "mz_probe",
        "mz_support",
        "mz_system",
    ]:
        assert (
            expected in system_cluster_names
        ), f"Expected create audit event for system cluster '{expected}', found: {system_cluster_names}"

    # Verify that create events exist for the builtin system cluster replicas.
    system_replica_creates = c.sql_query("""
        SELECT event_type, object_type, details->>'cluster_name'
        FROM mz_audit_events
        WHERE event_type = 'create'
          AND object_type = 'cluster-replica'
          AND details->>'cluster_id' LIKE 's%'
        ORDER BY details->>'cluster_name';
        """)
    system_replica_cluster_names = [row[2] for row in system_replica_creates]
    for expected in ["mz_catalog_server", "mz_probe", "mz_system"]:
        assert (
            expected in system_replica_cluster_names
        ), f"Expected create audit event for replica on '{expected}', found: {system_replica_cluster_names}"

    # Record counts before restart.
    cluster_count_before = len(system_cluster_creates)
    replica_count_before = len(system_replica_creates)

    # Restart and verify no new events are emitted when nothing changed.
    c.kill("materialized")
    c.up("materialized")

    system_cluster_creates_after = c.sql_query("""
        SELECT event_type, object_type, details->>'name'
        FROM mz_audit_events
        WHERE event_type = 'create'
          AND object_type = 'cluster'
          AND details->>'id' LIKE 's%'
        ORDER BY details->>'name';
        """)
    assert len(system_cluster_creates_after) == cluster_count_before, (
        f"Expected {cluster_count_before} system cluster create events after restart, "
        f"got {len(system_cluster_creates_after)}"
    )

    system_replica_creates_after = c.sql_query("""
        SELECT event_type, object_type, details->>'cluster_name'
        FROM mz_audit_events
        WHERE event_type = 'create'
          AND object_type = 'cluster-replica'
          AND details->>'cluster_id' LIKE 's%'
        ORDER BY details->>'cluster_name';
        """)
    assert len(system_replica_creates_after) == replica_count_before, (
        f"Expected {replica_count_before} system replica create events after restart, "
        f"got {len(system_replica_creates_after)}"
    )


def initialize_replicas_before_expiration_test(c: Composition) -> None:
    # SQL readiness does not imply that replicas have frozen their initial config.
    # Execute on every existing replica before shortening the global offset for
    # the external test replica. Introspection reads cannot bypass compute via
    # a constant or Persist fast path.
    replicas = c.sql_query(
        """SELECT c.name, r.name
           FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
           ORDER BY c.id, r.id""",
        port=6877,
        user="mz_system",
    )
    with c.sql_cursor(port=6877, user="mz_system") as cursor:
        cursor.execute("SET auto_route_catalog_queries = false")
        cursor.execute("SET statement_timeout = '30s'")
        for cluster, replica in replicas:
            cursor.execute(sql.SQL("SET cluster = {}").format(sql.Identifier(cluster)))
            cursor.execute(
                sql.SQL("SET cluster_replica = {}").format(sql.Identifier(replica))
            )
            cursor.execute(
                "SELECT count(*) FROM mz_introspection.mz_dataflow_operators"
            )
            cursor.fetchall()


def workflow_crash_on_replica_expiration_mv(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """
    Tests that clusterd crashes when a replica is set to expire
    """
    offset = 20

    c.up("materialized")
    initialize_replicas_before_expiration_test(c)
    c.sql(
        f"""
        ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = 'true';
        ALTER SYSTEM SET compute_replica_expiration_offset = '{offset}s';

        CREATE CLUSTER test REPLICAS (
            test (
                STORAGECTL ADDRESSES ['clusterd1:2100'],
                STORAGE ADDRESSES ['clusterd1:2103'],
                COMPUTECTL ADDRESSES ['clusterd1:2101'],
                COMPUTE ADDRESSES ['clusterd1:2102'],
                WORKERS 1
            )
        );
        """,
        port=6877,
        user="mz_system",
    )

    [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
           FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
           WHERE c.name = 'test' AND r.name = 'test'""")
    catalog_options = native_catalog_options(c)
    with c.override(
        Clusterd(
            name="clusterd1",
            workers=1,
            restart="on-failure",
            options=[
                f"--catalog-cluster-id={cluster_id}",
                f"--catalog-replica-id={replica_id}",
                *catalog_options,
            ],
        ),
    ):
        c.up("clusterd1")

        c.sql(
            """
            SET CLUSTER TO test;

            CREATE TABLE t (x int);
            INSERT INTO t VALUES (42);
            CREATE MATERIALIZED VIEW mv AS SELECT * FROM t WHERE x < 84;
            """,
            port=6877,
            user="mz_system",
        )

        c.sleep(offset + 10)

        results = c.sql_query(
            """
            SELECT * from mv;
            """,
            port=6877,
            user="mz_system",
        )
        assert results == [(42,)], f"Results mismatch: expected [42], found {results}"

        c1 = c.invoke("logs", "clusterd1", capture=True)
        assert (
            "replica expired" in c1.stdout
        ), "unexpected success in crash-on-replica-expiration"


def workflow_crash_on_replica_expiration_index(
    c: Composition, parser: WorkflowArgumentParser
) -> None:

    def fetch_metrics() -> Metrics:
        resp = c.exec(
            "clusterd1", "curl", "localhost:6878/metrics", capture=True
        ).stdout
        return Metrics(resp)

    """
    Tests that clusterd crashes when a replica is set to expire
    """
    offset = 20

    c.up("materialized")
    initialize_replicas_before_expiration_test(c)
    c.sql(
        f"""
        ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = 'true';
        ALTER SYSTEM SET compute_replica_expiration_offset = '{offset}s';

        CREATE CLUSTER test REPLICAS (
            test (
                STORAGECTL ADDRESSES ['clusterd1:2100'],
                STORAGE ADDRESSES ['clusterd1:2103'],
                COMPUTECTL ADDRESSES ['clusterd1:2101'],
                COMPUTE ADDRESSES ['clusterd1:2102'],
                WORKERS 1
            )
        );
        """,
        port=6877,
        user="mz_system",
    )

    [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
           FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
           WHERE c.name = 'test' AND r.name = 'test'""")
    catalog_options = native_catalog_options(c)
    with c.override(
        Clusterd(
            name="clusterd1",
            workers=1,
            restart="on-failure",
            options=[
                f"--catalog-cluster-id={cluster_id}",
                f"--catalog-replica-id={replica_id}",
                *catalog_options,
            ],
        ),
    ):
        c.up("clusterd1")

        c.sql(
            """
            SET CLUSTER TO test;

            CREATE TABLE t (x int);
            INSERT INTO t VALUES (42);
            CREATE VIEW mv AS SELECT * FROM t WHERE x < 84;
            CREATE DEFAULT INDEX ON mv;
            """,
            port=6877,
            user="mz_system",
        )

        c.sleep(offset + 10)

        results = c.sql_query(
            """
            SELECT * from mv;
            """,
            port=6877,
            user="mz_system",
        )
        assert results == [(42,)], f"Results mismatch: expected [42], found {results}"

        c1 = c.invoke("logs", "clusterd1", capture=True)
        assert (
            "replica expired" in c1.stdout
        ), "unexpected success in crash-on-replica-expiration"

        # Wait a bit to let the controller refresh its metrics.
        time.sleep(2)

        # Check that expected metrics exist and have sensible values.
        metrics = fetch_metrics()

        expected_expiration_timestamp_sec = int(time.time())

        expiration_timestamp_sec = (
            metrics.get_value("mz_dataflow_replica_expiration_timestamp_seconds") / 1000
        )
        # Just ensure the expiration_timestamp is within a reasonable range of now().
        assert (
            (expected_expiration_timestamp_sec - offset)
            < expiration_timestamp_sec
            < (expected_expiration_timestamp_sec + offset)
        ), f"expiration_timestamp: expected={expected_expiration_timestamp_sec}[{datetime.fromtimestamp(expected_expiration_timestamp_sec, UTC)}], got={expiration_timestamp_sec}[{[{datetime.fromtimestamp(expiration_timestamp_sec, UTC)}]}]"

        expiration_remaining = metrics.get_value(
            "mz_dataflow_replica_expiration_remaining_seconds"
        )
        # Ensure the expiration_remaining is within the configured offset.
        offset = float(offset)
        assert (
            expiration_remaining < offset
        ), f"expiration_remaining: expected < 10s, got={expiration_remaining}"


def workflow_replica_expiration_creates_retraction_diffs_after_panic(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """
    Test that retraction diffs within the expiration time are generated after the replica expires and panics
    """
    with c.override(Testdrive(no_reset=True)):
        c.up("materialized", Service("testdrive", idle=True))
        initialize_replicas_before_expiration_test(c)
        c.testdrive(dedent("""
            $ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
            ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = 'true';
            ALTER SYSTEM SET compute_replica_expiration_offset = '50s';

            > CREATE CLUSTER test REPLICAS (
                test (
                    STORAGECTL ADDRESSES ['clusterd1:2100'],
                    STORAGE ADDRESSES ['clusterd1:2103'],
                    COMPUTECTL ADDRESSES ['clusterd1:2101'],
                    COMPUTE ADDRESSES ['clusterd1:2102'],
                    WORKERS 1
                )
              );
            """))

        [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
               FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
               WHERE c.name = 'test' AND r.name = 'test'""")
        catalog_options = native_catalog_options(c)
        with c.override(
            Clusterd(
                name="clusterd1",
                workers=1,
                restart="on-failure",
                options=[
                    f"--catalog-cluster-id={cluster_id}",
                    f"--catalog-replica-id={replica_id}",
                    *catalog_options,
                ],
            ),
        ):
            c.up("clusterd1")

            c.testdrive(dedent("""
                > SET CLUSTER TO test;

                > CREATE TABLE events (
                  content TEXT,
                  event_ts TIMESTAMP
                  );

                > CREATE VIEW events_view AS
                  SELECT event_ts, content
                  FROM events
                  WHERE mz_now() <= event_ts + INTERVAL '80s';

                > CREATE DEFAULT INDEX ON events_view;

                > INSERT INTO events SELECT x::text, now() FROM generate_series(1, 1000) AS x;

                # Retraction diffs are not generated
                > SELECT records FROM mz_introspection.mz_dataflow_arrangement_sizes
                  WHERE name LIKE '%events_view_primary_idx';
                1000
                # Sleep until the replica expires
                $ sleep-is-probably-flaky-i-have-justified-my-need-with-a-comment duration="60s"
                # Retraction diffs are now within the expiration time and should be generated
                > SELECT records FROM mz_introspection.mz_dataflow_arrangement_sizes
                  WHERE name LIKE '%events_view_primary_idx';
                2000
                """))


def workflow_test_constant_sink(c: Composition) -> None:
    """
    Test how we handle constant sinks.
    Regression test for database-issues#8842.
    """

    with c.override(Testdrive(no_reset=True)):
        c.up(
            "materialized",
            "kafka",
            "schema-registry",
            Service("testdrive", idle=True),
        )

        c.testdrive(dedent("""
                > CREATE CLUSTER test SIZE 'scale=1,workers=1';

                > CREATE MATERIALIZED VIEW const IN CLUSTER test AS SELECT 1

                > CREATE CONNECTION kafka_conn
                  TO KAFKA (BROKER '${testdrive.kafka-addr}', SECURITY PROTOCOL PLAINTEXT)

                > CREATE CONNECTION csr_conn TO CONFLUENT SCHEMA REGISTRY (
                    URL '${testdrive.schema-registry-url}'
                  )

                > CREATE SINK snk
                  IN CLUSTER test
                  FROM const
                  INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-snk-${testdrive.seed}')
                  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
                  ENVELOPE DEBEZIUM

                > SELECT write_frontier
                  FROM mz_internal.mz_frontiers
                  JOIN mz_sinks ON id = object_id
                  WHERE name = 'snk'
                <null>

                > SELECT status
                  FROM mz_internal.mz_sink_statuses
                  WHERE name = 'snk'
                running
                """))

        c.kill("materialized")
        c.up("materialized")

        c.testdrive(dedent("""
                > SELECT write_frontier
                  FROM mz_internal.mz_frontiers
                  JOIN mz_sinks ON id = object_id
                  WHERE name = 'snk'
                <null>

                > SELECT status
                  FROM mz_internal.mz_sink_statuses
                  WHERE name = 'snk'
                running
                """))


def workflow_test_memory_limiter(c: Composition) -> None:
    """
    Test that the memory limiter functions as expected.

    We run a workload whose memory usage is roughly known and then assert that it
    does, or does not, manage to hydrate with various limiter configurations.
    """

    with (
        c.override(
            Materialized(
                additional_system_parameter_defaults={
                    "enable_lgalloc": "false",
                    "memory_limiter_interval": "100ms",
                    "unsafe_enable_unorchestrated_cluster_replicas": "true",
                },
                support_external_clusterd=True,
            ),
            Testdrive(no_reset=True),
        ),
        ExitStack() as replicas,
    ):
        c.up("materialized", Service("testdrive", idle=True))

        def setup_workload():
            """
            For our workload we use a large MV, which we obtain by performing a cross
            join. We make sure that the rows are large, so they consume some memory.
            """
            c.sql("""
                DROP CLUSTER IF EXISTS test CASCADE;
                CREATE CLUSTER test REPLICAS (
                    r1 (
                        STORAGECTL ADDRESSES ['clusterd1:2100'],
                        STORAGE ADDRESSES ['clusterd1:2103'],
                        COMPUTECTL ADDRESSES ['clusterd1:2101'],
                        COMPUTE ADDRESSES ['clusterd1:2102'],
                        WORKERS 1
                    )
                );

                DROP TABLE IF EXISTS t CASCADE;
                CREATE TABLE t (i int, x text);
                INSERT INTO t
                    SELECT generate_series, repeat('a', 100) FROM generate_series(1, 1000);
                CREATE MATERIALIZED VIEW mv IN CLUSTER test AS
                    SELECT t1.i i1, t1.x x1, t2.i i2, t2.x x2 FROM t t1, t t2;
                """)

            [(cluster_id, replica_id)] = c.sql_query("""
                SELECT c.id, r.id FROM mz_clusters c
                JOIN mz_cluster_replicas r ON r.cluster_id = c.id
                WHERE c.name = 'test' AND r.name = 'r1'
            """)
            # Each recreation has a new execution identity. Keep its launch
            # configuration installed through startup, inspection and shutdown.
            replicas.enter_context(
                c.override(
                    Clusterd(
                        name="clusterd1",
                        options=[
                            "--heap-limit=1073741824",
                            f"--catalog-cluster-id={cluster_id}",
                            f"--catalog-replica-id={replica_id}",
                            *native_catalog_options(c),
                        ],
                    )
                )
            )

        # Test 1: The MV should be able to hydrate with a memory limit of 2 GiB.
        c.sql(
            """
            ALTER SYSTEM SET memory_limiter_usage_bias = 2;
            ALTER SYSTEM SET memory_limiter_burst_factor = 0;
            """,
            port=6877,
            user="mz_system",
        )
        setup_workload()
        c.up("clusterd1")

        c.testdrive("> SELECT count(*) FROM mv\n1000000")

        c.kill("clusterd1")

        # Test 2: The MV should be unable to hydrate with a memory limit of 205 MiB.
        c.sql(
            """
            ALTER SYSTEM SET memory_limiter_usage_bias = 0.2;
            ALTER SYSTEM SET memory_limiter_burst_factor = 0;
            """,
            port=6877,
            user="mz_system",
        )
        setup_workload()
        c.up("clusterd1", wait=False)

        for _ in range(100):
            time.sleep(1)
            ps = c.invoke("ps", "clusterd1", "-a", capture=True, silent=True).stdout
            if "Exited (167)" in ps:
                break
        else:
            raise RuntimeError("replica did not exit with code 167")

        # Test 3: The MV should be able to hydrate with a memory limit of 1 GiB
        # and a burst budget of 10 GiB-seconds.
        c.sql(
            """
            ALTER SYSTEM SET memory_limiter_usage_bias = 1;
            ALTER SYSTEM SET memory_limiter_burst_factor = 10;
            """,
            port=6877,
            user="mz_system",
        )
        setup_workload()
        c.up("clusterd1")

        c.testdrive("> SELECT count(*) FROM mv\n1000000")

        c.kill("clusterd1")


def workflow_test_paused_cluster_readhold_downgrade(c: Composition):
    """
    Test that in a paused cluster the read frontiers of indexes keep
    periodically advancing, instead of blocking compaction of the index inputs.
    """

    with c.override(
        Materialized(
            propagate_crashes=False,
            external_metadata_store=True,
            additional_system_parameter_defaults={
                "unsafe_enable_unsafe_functions": "true",
                "unsafe_enable_unorchestrated_cluster_replicas": "true",
                # Progress is measured over three seconds.
                "catalog_read_protection_publish_interval": "1s",
            },
            support_external_clusterd=True,
        )
    ):
        c.down(destroy_volumes=True)
        c.up("materialized")

        # The controller reconciles the replica set asynchronously; drive the tick
        # down so pause/unpause converge quickly.
        c.sql(
            "ALTER SYSTEM SET cluster_controller_tick_interval = '5ms'",
            port=6877,
            user="mz_system",
        )

        def wait_for_replica_count(expected: int) -> None:
            for _ in range(120):
                count = int(
                    c.sql_query(
                        "SELECT count(*) FROM mz_cluster_replicas cr "
                        "JOIN mz_clusters c ON c.id = cr.cluster_id "
                        "WHERE c.name = 'test'"
                    )[0][0]
                )
                if count == expected:
                    return
                time.sleep(0.5)
            raise AssertionError(
                f"cluster 'test' did not converge to {expected} replica(s)"
            )

        # Create a pause-able cluster, with indexes with different kinds of inputs.
        c.sql("""
            CREATE CLUSTER test SIZE 'scale=1,workers=1';
            SET cluster = test;

            -- index on a storage collection
            CREATE TABLE t (a int);
            CREATE INDEX idx1 ON t (a);

            -- index on an index
            CREATE INDEX idx2 ON t (a + 1);

            -- index on a REFRESH MV
            CREATE MATERIALIZED VIEW mv WITH (REFRESH EVERY '1d') AS SELECT a FROM t;
            CREATE INDEX idx3 ON mv (a);

            SELECT a FROM t;
            SELECT a + 1 FROM t;
            SELECT a FROM mv;
            """)

        # Sanity check.
        check_read_frontiers_not_stuck(c, ["idx1", "idx2", "idx3"])

        # Pause the cluster; read frontiers should still advance. The controller drops
        # the replica asynchronously, so wait for the pause to take effect first.
        incarnation = cluster_replica_incarnation(c, "test")
        c.sql("ALTER CLUSTER test SET (REPLICATION FACTOR 0)")
        wait_for_replica_count(0)
        wait_for_client_retirement(c, [incarnation])

        # Without replicas there are no observed index frontiers. The committed
        # bounds govern protection and reconstruction while execution is paused.
        index_ids = c.sql_query("""
            SELECT name, global_id FROM mz_indexes
            JOIN mz_internal.mz_object_global_ids USING (id)
            WHERE name IN ('idx1', 'idx2', 'idx3')
        """)
        assert {name for name, _ in index_ids} == {"idx1", "idx2", "idx3"}

        def compaction_bounds() -> dict[str, int]:
            response = requests.get(
                f"http://localhost:{c.port('materialized', 6878)}/api/catalog/dump",
                timeout=10,
            )
            response.raise_for_status()
            bounds = response.json()["collection_compaction_bounds"]
            result = {}
            for name, global_id in index_ids:
                frontier = bounds[global_id]["elements"]
                assert len(frontier) == 1, (name, frontier)
                result[name] = int(frontier[0])
            return result

        before = compaction_bounds()
        time.sleep(3)
        after = compaction_bounds()
        for name in before:
            assert (
                before[name] < after[name]
            ), f"compaction bound of {name} is stuck, {before[name]} >= {after[name]}"

        # Unpause the cluster; indexes should still be queryable. The controller
        # recreates the replica asynchronously, so wait for it before issuing index
        # peeks, which require a replica.
        c.sql("ALTER CLUSTER test SET (REPLICATION FACTOR 1)")
        wait_for_replica_count(1)
        c.sql("""
            SET cluster = test;

            SELECT a FROM t;
            SELECT a + 1 FROM t;
            SELECT a FROM mv;
            """)


def workflow_test_swap_heap_limiting(c: Composition) -> None:
    """
    Test that heap limits are correctly configured for swap replicas, based
    on their memory and disk limits.
    """

    with c.override(
        Materialized(
            cluster_replica_size={
                "swap,nolimit": {
                    "workers": 1,
                    "scale": 1,
                    "credits_per_hour": "1",
                    "memory_limit": "1G",
                    "disk_limit": "0",
                    "swap_enabled": True,
                },
                "swap,limit": {
                    "workers": 1,
                    "scale": 1,
                    "credits_per_hour": "1",
                    "memory_limit": "1G",
                    "disk_limit": "1G",
                    "swap_enabled": True,
                },
                "noswap": {
                    "workers": 1,
                    "scale": 1,
                    "credits_per_hour": "1",
                    "memory_limit": "1G",
                    "disk_limit": "1G",
                    "swap_enabled": False,
                },
            },
            bootstrap_replica_size="swap,nolimit",
        ),
    ):
        c.up("materialized")

        c.sql("""
            CREATE CLUSTER swap_nolimit SIZE 'swap,nolimit';
            CREATE CLUSTER swap_limit SIZE 'swap,limit';
            CREATE CLUSTER noswap SIZE 'noswap';

            -- wait for clusters to become ready
            CREATE TABLE t (a int);
            SET CLUSTER = swap_nolimit; SELECT * FROM t;
            SET CLUSTER = swap_limit; SELECT * FROM t;
            SET CLUSTER = noswap; SELECT * FROM t;
            """)

        def get_heap_limit(cluster: str) -> int | None:
            # Find the internal-http port of the given cluster.
            cluster_id = c.sql_query(
                f"SELECT id FROM mz_clusters WHERE name = '{cluster}'"
            )[0][0]
            logs = c.invoke("logs", "materialized", capture=True).stdout
            clusterd_port = find_proxy_port(logs, cluster_id, "internal-http")

            url = f"http://localhost:{clusterd_port}/metrics"
            metrics = c.exec("materialized", "curl", url, capture=True).stdout

            for line in metrics.splitlines():
                if line.startswith("mz_memory_limiter_memory_limit_bytes"):
                    limit = int(line.split()[1])
                    return limit

            return None

        assert get_heap_limit("swap_nolimit") is None
        assert get_heap_limit("swap_limit") == 2000000000
        assert get_heap_limit("noswap") is None


def workflow_test_operator_hydration_status_reconciliation(c: Composition) -> None:
    """
    Tests that after a compute reconciliation operator hydration status is
    correctly reported.
    """

    with c.override(Testdrive(no_reset=True)):
        c.up("materialized")

        c.sql(
            """
            CREATE CLUSTER compute REPLICAS (
                replica1 (
                    STORAGECTL ADDRESSES ['clusterd1:2100'],
                    STORAGE ADDRESSES ['clusterd1:2103'],
                    COMPUTECTL ADDRESSES ['clusterd1:2101'],
                    COMPUTE ADDRESSES ['clusterd1:2102'],
                    WORKERS 2
                )
            );

            SET cluster = compute;
            CREATE TABLE t (a int);
            CREATE VIEW v AS SELECT a + 1 AS b FROM t;
            CREATE INDEX idx ON v (b);
            CREATE MATERIALIZED VIEW mv AS SELECT * FROM v;
            """,
        )

        [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
            FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
            WHERE c.name = 'compute' AND r.name = 'replica1'""")
        catalog_options = native_catalog_options(c)
        with c.override(
            Clusterd(
                name="clusterd1",
                workers=2,
                options=[
                    f"--catalog-cluster-id={cluster_id}",
                    f"--catalog-replica-id={replica_id}",
                    *catalog_options,
                ],
            )
        ):
            c.up("clusterd1")

        # Wait for dataflows to hydrate.
        c.testdrive(dedent("""
            > SELECT DISTINCT o.name, r.name, hydrated
              FROM mz_internal.mz_compute_operator_hydration_statuses h
              JOIN mz_objects o ON (h.object_id = o.id)
              JOIN mz_cluster_replicas r ON (h.replica_id = r.id)
              WHERE o.id LIKE 'u%';
            idx replica1 true
            mv  replica1 true
            """))

        # Restart envd to force a reconciliation on clusterd1.
        c.kill("materialized")
        c.up("materialized")

        # Verify that the operators still show up as hydrated.
        c.testdrive(dedent("""
            > SELECT DISTINCT o.name, r.name, hydrated
              FROM mz_internal.mz_compute_operator_hydration_statuses h
              JOIN mz_objects o ON (h.object_id = o.id)
              JOIN mz_cluster_replicas r ON (h.replica_id = r.id)
              WHERE o.id LIKE 'u%';
            idx replica1 true
            mv  replica1 true
            """))


def workflow_test_sql_cluster_disk(c: Composition) -> None:
    """
    Test that `mz_clusters.disk` and `mz_cluster_replicas.disk` have expected
    values, including when a referenced size is later marked `disabled`.
    """

    sizes = {
        "swap,zero": {
            "workers": 1,
            "scale": 1,
            "credits_per_hour": "1",
            "memory_limit": "1G",
            "disk_limit": "0",
            "swap_enabled": True,
        },
        "swap,nonzero": {
            "workers": 1,
            "scale": 1,
            "credits_per_hour": "1",
            "memory_limit": "1G",
            "disk_limit": "1G",
            "swap_enabled": True,
        },
        "noswap,zero": {
            "workers": 1,
            "scale": 1,
            "credits_per_hour": "1",
            "memory_limit": "1G",
            "disk_limit": "0",
            "swap_enabled": False,
        },
        "noswap,nonzero": {
            "workers": 1,
            "scale": 1,
            "credits_per_hour": "1",
            "memory_limit": "1G",
            "disk_limit": "1G",
            "swap_enabled": False,
        },
    }

    with c.override(
        Materialized(
            cluster_replica_size=sizes,
            bootstrap_replica_size="swap,zero",
        ),
        Testdrive(no_reset=True),
    ):
        c.up("materialized")

        c.sql("""
            CREATE CLUSTER swap_zero SIZE 'swap,zero';
            CREATE CLUSTER swap_nonzero SIZE 'swap,nonzero';
            CREATE CLUSTER noswap_zero SIZE 'noswap,zero';
            CREATE CLUSTER noswap_nonzero SIZE 'noswap,nonzero';
            """)

        c.testdrive(input=dedent("""
                > SELECT name, disk FROM mz_clusters WHERE name LIKE '%swap%'
                swap_zero      false
                swap_nonzero   false
                noswap_zero    false
                noswap_nonzero true

                > SELECT c.name, r.disk
                  FROM mz_cluster_replicas r
                  JOIN mz_clusters c ON c.id = r.cluster_id
                  WHERE c.name LIKE '%swap%'
                swap_zero      false
                swap_nonzero   false
                noswap_zero    false
                noswap_nonzero true
                """))

    # Restart with `noswap,nonzero` flipped to `disabled: True`. The catalog
    # writes every size to `mz_cluster_replica_size_internal`, including
    # disabled ones, so `disk` for the existing `noswap_nonzero` cluster and
    # its replica should still resolve to `true`. The public
    # `mz_cluster_replica_sizes` table drops the disabled row, which the
    # final assertion checks.
    c.kill("materialized")
    sizes_with_disabled = dict(sizes)
    sizes_with_disabled["noswap,nonzero"] = {
        **sizes["noswap,nonzero"],
        "disabled": True,
    }
    with c.override(
        Materialized(
            cluster_replica_size=sizes_with_disabled,
            bootstrap_replica_size="swap,zero",
        ),
        Testdrive(no_reset=True),
    ):
        c.up("materialized")

        c.testdrive(input=dedent("""
                > SELECT name, disk FROM mz_clusters WHERE name LIKE '%swap%'
                swap_zero      false
                swap_nonzero   false
                noswap_zero    false
                noswap_nonzero true

                > SELECT c.name, r.disk
                  FROM mz_cluster_replicas r
                  JOIN mz_clusters c ON c.id = r.cluster_id
                  WHERE c.name LIKE '%swap%'
                swap_zero      false
                swap_nonzero   false
                noswap_zero    false
                noswap_nonzero true

                > SELECT 'noswap,nonzero' IN (SELECT size FROM mz_cluster_replica_sizes)
                false
                """))


def workflow_websocket_connection(c: Composition) -> None:
    """
    Test that websocket connections work after initial ping, regression test
    for https://github.com/MaterializeInc/materialize/pull/33192
    """

    c.down(destroy_volumes=True)

    with c.override(
        Testdrive(no_reset=True),
    ):
        c.up("materialized", Service("testdrive", idle=True))

    port = c.port("materialized", 6876)
    ws = websocket.WebSocket()
    ws.connect(f"ws://127.0.0.1:{port}/api/experimental/sql")
    ws.ping()
    ws.send(
        json.dumps(
            {
                "user": "materialize",
                "password": "",
                "options": {
                    "application_name": "websocket-connection",
                    "max_query_result_size": "1000000",
                    "cluster": "quickstart",
                    "database": "materialize",
                    "search_path": "public",
                },
            }
        )
    )
    ws_ready = False
    while True:
        result = json.loads(ws.recv())
        result_type = result["type"]
        if result_type == "ParameterStatus":
            continue
        elif result_type == "BackendKeyData":
            continue
        elif result_type == "ReadyForQuery":
            ws_ready = True
        elif result_type == "Notice":
            assert "connected to Materialize" in result["payload"]["message"], result
            break
        else:
            raise RuntimeError(f"Unexpected result type: {result_type} in: {result}")
    assert ws_ready


def workflow_alter_sink_hang(c: Composition) -> None:
    """
    Test that a hanging `ALTER SINK SET FROM` command does not block other DDL.
    """

    c.down(destroy_volumes=True)

    with c.override(Testdrive(no_reset=True)):
        c.up(
            "materialized",
            "kafka",
            "schema-registry",
            Service("testdrive", idle=True),
        )

        c.testdrive(dedent("""
                > CREATE CLUSTER test SIZE 'scale=1,workers=1'
                > SET cluster = test

                > CREATE TABLE t1 (a int)

                > CREATE CONNECTION kafka_conn
                    TO KAFKA (BROKER '${testdrive.kafka-addr}', SECURITY PROTOCOL PLAINTEXT)
                > CREATE CONNECTION csr_conn
                    TO CONFLUENT SCHEMA REGISTRY (URL '${testdrive.schema-registry-url}')
                > CREATE SINK snk FROM t1
                    INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-snk-${testdrive.seed}')
                    FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
                    ENVELOPE DEBEZIUM
                """))

        c.sql("INSERT INTO t1 VALUES (1)")

        c.kill("kafka")

        c.sql("""
            INSERT INTO t1 VALUES (2);

            CREATE TABLE t2 (a int);
            INSERT INTO t2 VALUES (3);
            """)

        def alter_sink():
            c.sql("ALTER SINK snk SET FROM t2")

        alter_thread = PropagatingThread(target=alter_sink)
        alter_thread.start()

        # Sleep a bit to give the ALTER SINK a chance to run.
        time.sleep(1)

        # Verify that DDL still works while the ALTER SINK is hanging.
        c.testdrive(dedent("""
                > CREATE CLUSTER test2 SIZE 'scale=1,workers=1'
                > SET cluster = test2

                > SELECT * FROM t1
                1
                2
                """))

        # Cleanup: unblock the ALTER SINK and wait for it to complete.
        c.up("kafka")
        alter_thread.join()


def workflow_test_slow_seqno_hold(c: Composition):
    """
    Test that a reader periodically downgrades its since hold, even when the upstream
    frontier is not making progress.
    """

    c.up("materialized", "postgres")

    # Shorten the reader lease duration, to make the issue take less long to reproduce.
    c.sql(
        "ALTER SYSTEM SET persist_reader_lease_duration = '1min';",
        port=6877,
        user="mz_system",
    )

    # Create a postgres source and wait until it's caught up.
    c.testdrive(dedent("""
            > CREATE SECRET pgpass AS 'postgres'
            > CREATE CONNECTION pg TO POSTGRES (
                HOST postgres,
                DATABASE postgres,
                USER postgres,
                PASSWORD SECRET pgpass
              )
            > CREATE CLUSTER test SIZE 'scale=1,workers=1'
            > SET cluster = test

            $ postgres-execute connection=postgres://postgres:postgres@postgres
            ALTER USER postgres WITH replication;
            DROP SCHEMA IF EXISTS public CASCADE;
            CREATE SCHEMA public;

            DROP PUBLICATION IF EXISTS mz_source;
            CREATE PUBLICATION mz_source FOR ALL TABLES;

            CREATE TABLE source1 (f1 INTEGER PRIMARY KEY, f2 integer[]);
            INSERT INTO source1 VALUES (1, NULL);
            ALTER TABLE source1 REPLICA IDENTITY FULL;
            INSERT INTO source1 VALUES (2, NULL);
            ANALYZE source1;

            > CREATE SOURCE "pg_source"
              FROM POSTGRES CONNECTION pg (PUBLICATION 'mz_source');
            > CREATE TABLE "source1_tbl" FROM SOURCE "pg_source" (REFERENCE "source1");

            > SELECT count(*) FROM source1_tbl;
            2
            """))

    # Install a durable reader on the source's shard via a background SUBSCRIBE.
    # A one-shot SELECT is a poor fit: if its read timestamp lands at or below
    # the (soon to be frozen) upper it completes immediately, leaving no
    # observable reader, and if it blocks it races replica hydration. Either way
    # the reader shows up only intermittently. A SUBSCRIBE cursor keeps its
    # reader installed for as long as the transaction is open, so the reader is
    # reliably present for the whole test. We start it while the upstream is
    # still healthy, so the initial FETCH returns and the reader is guaranteed
    # installed before we stall the source below.
    subscribe = c.sql_cursor()
    # This transaction intentionally sits idle while the test polls via separate
    # sessions, so disable the idle-in-transaction timeout for this connection.
    subscribe.execute("SET idle_in_transaction_session_timeout TO 0")
    subscribe.execute("BEGIN")
    subscribe.execute("DECLARE c CURSOR FOR SUBSCRIBE source1_tbl")
    subscribe.execute("FETCH 1 c")

    # Down the postgres database, stalling out the source so its frontier stops
    # advancing.
    c.stop("postgres")

    try:
        [(gid,)] = c.sql_query("SELECT id FROM mz_tables where name = 'source1_tbl'")

        def get_leased_readers():
            [(state_json,)] = c.sql_query(
                f"INSPECT SHARD '{gid}'", port=6877, user="mz_system"
            )
            return state_json["leased_readers"]

        # Poll `get_leased_readers` on a deadline, returning the first non-None
        # value `predicate` produces. We use a bounded deadline (well below the
        # CI step timeout) so that a regression fails this test quickly with a
        # useful diagnostic, instead of silently hanging the whole `cluster
        # --slow-only` step until the global timeout fires (which previously
        # burned ~30 minutes per occurrence, e.g. nightly build 16706).
        def poll_until(predicate, timeout, description):
            deadline = time.time() + timeout
            last = None
            while time.time() < deadline:
                last = get_leased_readers()
                result = predicate(last)
                if result is not None:
                    return result
                time.sleep(1)
            raise AssertionError(
                f"timed out after {timeout}s waiting for {description}; "
                f"last observed leased_readers={last}"
            )

        # Even though the upstream frontier is stuck, a leased reader should
        # periodically downgrade (advance) its seqno hold, so persist state can
        # still be collected. Record each reader's first observed seqno and wait
        # until some reader advances past it. Tracking per reader id keeps us
        # robust to the source exposing extra, transient readers as it restarts
        # while its upstream is down.
        first_seqno: dict[str, int] = {}

        def some_reader_advanced(leased_readers):
            advanced = None
            for reader_id, value in leased_readers.items():
                seqno = value["seqno"]
                if seqno > first_seqno.setdefault(reader_id, seqno):
                    advanced = reader_id
            return advanced

        poll_until(
            some_reader_advanced,
            timeout=300,
            description="a leased reader to advance its seqno on the stalled shard",
        )

    # Cleanup: drop the subscribe and bring postgres back up.
    finally:
        subscribe.execute("ROLLBACK")
        c.up("postgres")


def workflow_github_9961(c: Composition):
    """Regression test for database-issues#9961."""

    c.down(destroy_volumes=True)

    c.up("materialized")

    c.sql("""
        CREATE CLUSTER test REPLICAS (replica1 (
            STORAGECTL ADDRESSES ['clusterd1:2100'],
            STORAGE ADDRESSES ['clusterd1:2103'],
            COMPUTECTL ADDRESSES ['clusterd1:2101'],
            COMPUTE ADDRESSES ['clusterd1:2102'],
            WORKERS 1
        ));
        """)

    [(cluster_id, replica_id)] = c.sql_query("""SELECT c.id, r.id
           FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
           WHERE c.name = 'test' AND r.name = 'replica1'""")
    catalog_options = native_catalog_options(c)
    with c.override(
        Clusterd(
            name="clusterd1",
            options=[
                f"--catalog-cluster-id={cluster_id}",
                f"--catalog-replica-id={replica_id}",
                *catalog_options,
            ],
            environment_extra=["FAILPOINTS=mv_advanced_upper=pause"],
        ),
    ):
        c.up("clusterd1")

        c.sql("""
            SET cluster = test;

            CREATE TABLE t (a int);
            CREATE MATERIALIZED VIEW mv AS SELECT * FROM t;
            """)

        # Wait until the MV's frontiers are equal.
        for _ in range(3):
            output = c.sql_query("""
                SELECT f.read_frontier = f.write_frontier
                FROM mz_internal.mz_frontiers f
                JOIN mz_materialized_views mv ON mv.id = f.object_id
                WHERE mv.name = 'mv'
                """)
            if output and output[0][0]:
                break
            time.sleep(1)
        else:
            raise RuntimeError("MV frontiers didn't become equal")

        # database-issues#9961 causes this command to crash envd.
        c.sql("CREATE REPLACEMENT MATERIALIZED VIEW rpl FOR mv AS SELECT * FROM t")


def workflow_github_10018(c: Composition):
    """Regression test for database-issues#10018."""

    c.down(destroy_volumes=True)
    c.up("materialized")

    # Set up an MV that depends on an item with a higher catalog ID.
    c.sql("""
        CREATE TABLE t (a int);
        CREATE MATERIALIZED VIEW mv1 AS SELECT a FROM t;
        CREATE MATERIALIZED VIEW mv2 AS SELECT a FROM t;
        CREATE REPLACEMENT MATERIALIZED VIEW rp FOR mv1 AS SELECT a FROM mv2;
        ALTER MATERIALIZED VIEW mv1 APPLY REPLACEMENT rp;
        """)

    result = c.sql_query("SHOW CREATE MATERIALIZED VIEW mv1")
    assert "mv2" in result[0][1], result

    # Restart envd. This used to panic due to incorrect item ordering during bootstrap.
    c.kill("materialized")
    c.up("materialized")

    # Verify the system is functional after restart.
    c.sql("INSERT INTO t VALUES (1)")
    result = c.sql_query("SELECT * FROM mv1")
    assert result[0][0] == 1, result


def workflow_test_mv_apply_replacement_wait(c: Composition) -> None:
    """
    Test that ALTER MATERIALIZED VIEW ... APPLY REPLACEMENT waits for the target
    MV's write frontier to advance beyond the replacement's write frontier
    before committing.
    """

    c.up("materialized")

    c.sql("""
        CREATE CLUSTER stalled SIZE 'scale=1,workers=1', REPLICATION FACTOR 0;
        CREATE CLUSTER running SIZE 'scale=1,workers=1', REPLICATION FACTOR 1;

        CREATE TABLE t (a int);
        INSERT INTO t VALUES (1);

        CREATE MATERIALIZED VIEW mv1 IN CLUSTER stalled AS SELECT a FROM t;
        CREATE MATERIALIZED VIEW mv2 IN CLUSTER running AS SELECT a + 1 AS a FROM t;
        """)

    # Wait for the since of mv2 to be greater than the upper of mv1.
    for _ in range(10):
        time.sleep(1)
        mv1_rows = c.sql_query("""
            SELECT write_frontier
            FROM mz_internal.mz_frontiers
            JOIN mz_materialized_views ON id = object_id
            WHERE name = 'mv1'
            """)
        mv2_rows = c.sql_query("""
            SELECT read_frontier
            FROM mz_internal.mz_frontiers
            JOIN mz_materialized_views ON id = object_id
            WHERE name = 'mv2'
            """)
        if not mv1_rows or not mv2_rows:
            continue
        if int(mv2_rows[0][0]) > int(mv1_rows[0][0]):
            break
    else:
        raise RuntimeError("mv2's since didn't advance beyond mv1's upper")

    # Create a replacement. It's as-of will be derived from mv2's since.
    c.sql("""
        CREATE REPLACEMENT MATERIALIZED VIEW rp FOR mv1
        IN CLUSTER running
        AS SELECT a FROM mv2
        """)

    # Applying the replacement should now block.

    def apply_replacement():
        c.sql("ALTER MATERIALIZED VIEW mv1 APPLY REPLACEMENT rp")

    thread = Thread(target=apply_replacement)
    thread.start()

    time.sleep(3)
    assert thread.is_alive(), "APPLY REPLACEMENT should block"

    # Allowing mv1 to make progress should unblock the APPLY REPLACEMENT.

    c.sql("ALTER CLUSTER stalled SET (REPLICATION FACTOR 1)")

    thread.join(timeout=10)
    assert not thread.is_alive(), "APPLY REPLACEMENT should have completed"


def workflow_github_10086(c: Composition) -> None:
    """
    Regression test for database-issues#10086, in which dropping a replacement
    MV incorrectly seals the target shard after an envd restart.
    """

    c.up("materialized")

    # Create a materialized view and a replacement.
    c.sql("""
        CREATE TABLE t (a int);
        CREATE MATERIALIZED VIEW mv AS SELECT * FROM t;
        CREATE REPLACEMENT MATERIALIZED VIEW rp FOR mv AS SELECT * FROM t;
        SELECT * FROM mv;
        """)

    # Drop the replacement without applying it.
    c.sql("DROP MATERIALIZED VIEW rp")

    # Let frontier information propagate.
    time.sleep(2)

    # Verify that the write frontier of `mv` is not empty.
    upper_empty = c.sql_query("""
        SELECT write_frontier IS NULL
        FROM mz_internal.mz_frontiers
        JOIN mz_materialized_views ON id = object_id
        WHERE name = 'mv'
        """)[0][0]
    assert not upper_empty

    # Restart Materialize.
    c.kill("materialized")
    c.up("materialized")

    c.sql("SELECT * FROM mv")

    # Let frontier information propagate.
    time.sleep(2)

    # Verify that the write frontier of `mv` is not empty.
    upper_empty = c.sql_query("""
        SELECT write_frontier IS NULL
        FROM mz_internal.mz_frontiers
        JOIN mz_materialized_views ON id = object_id
        WHERE name = 'mv'
        """)[0][0]
    assert not upper_empty


def workflow_github_11322(c: Composition) -> None:
    """
    Regression test for database-issues#11322, in which dropping a
    replacement MV leaks a `collection_metadata` entry.
    """

    def storage_collection_metadata() -> dict[str, str]:
        port = c.port("materialized", 6878)
        resp = requests.get(f"http://localhost:{port}/api/catalog/dump")
        resp.raise_for_status()
        return resp.json()["storage_metadata"]["collection_metadata"]

    c.up("materialized")

    # Create a materialized view and a replacement.
    c.sql("""
        CREATE TABLE t (a int);
        CREATE MATERIALIZED VIEW mv AS SELECT * FROM t;
        CREATE REPLACEMENT MATERIALIZED VIEW rp FOR mv AS SELECT * FROM t;
        SELECT * FROM mv;
        """)

    [(mv_id,)] = c.sql_query("SELECT id FROM mz_materialized_views WHERE name = 'mv'")
    [(rp_id,)] = c.sql_query("SELECT id FROM mz_materialized_views WHERE name = 'rp'")

    collection_metadata = storage_collection_metadata()
    mv_shard = collection_metadata[mv_id]
    rp_shard = collection_metadata[rp_id]
    assert mv_shard == rp_shard

    # Drop the replacement without applying it.
    c.sql("DROP MATERIALIZED VIEW rp")

    # Durable read protection releases asynchronously after DROP.
    for _ in range(60):
        collection_metadata = storage_collection_metadata()
        assert collection_metadata[mv_id] == mv_shard
        if rp_id not in collection_metadata:
            break
        time.sleep(1)
    assert rp_id not in collection_metadata

    c.kill("materialized")
    c.up("materialized")

    # Verify replacement's collection metadata has been removed durably.
    collection_metadata = storage_collection_metadata()
    assert collection_metadata[mv_id] == mv_shard
    assert rp_id not in collection_metadata


def workflow_test_replacement_mv_drop_after_restart(c: Composition) -> None:
    """Dropping a replacement MV after restart must preserve the target shard."""

    def storage_metadata() -> dict:
        port = c.port("materialized", 6878)
        resp = requests.get(f"http://localhost:{port}/api/catalog/dump")
        resp.raise_for_status()
        return resp.json()["storage_metadata"]

    def storage_collection_states() -> dict[str, str]:
        port = c.port("materialized", 6878)
        resp = requests.get(f"http://localhost:{port}/api/coordinator/dump")
        resp.raise_for_status()
        return resp.json()["controller"]["storage_collections"]["collections"]

    def debug_global_id(global_id: str) -> str:
        assert global_id.startswith("u"), global_id
        return f"User({global_id[1:]})"

    def data_shard(collection_state: str) -> str:
        match = re.search(r"data_shard: ShardId\(([^)]+)\)", collection_state)
        assert match is not None, collection_state
        return f"s{match.group(1)}"

    with c.override(
        Materialized(
            propagate_crashes=False,
            external_metadata_store=True,
            additional_system_parameter_defaults={
                "unsafe_enable_unsafe_functions": "true",
                "unsafe_enable_unorchestrated_cluster_replicas": "true",
            },
            support_external_clusterd=True,
        )
    ):
        c.down(destroy_volumes=True)
        c.up("materialized")

        c.sql("""
            CREATE CLUSTER stalled SIZE 'scale=1,workers=1', REPLICATION FACTOR 1;
            CREATE TABLE t (a int);
            CREATE MATERIALIZED VIEW mv IN CLUSTER stalled AS SELECT * FROM t;
            CREATE MATERIALIZED VIEW plain_mv IN CLUSTER stalled AS SELECT * FROM t;
            CREATE REPLACEMENT MATERIALIZED VIEW rp1 FOR mv
                IN CLUSTER stalled AS SELECT * FROM t;
            SELECT * FROM mv;
            """)

        [(mv_id,)] = c.sql_query(
            "SELECT id FROM mz_materialized_views WHERE name = 'mv'"
        )
        [(plain_mv_id,)] = c.sql_query(
            "SELECT id FROM mz_materialized_views WHERE name = 'plain_mv'"
        )
        [(rp1_id,)] = c.sql_query(
            "SELECT id FROM mz_materialized_views WHERE name = 'rp1'"
        )

        incarnation = cluster_replica_incarnation(c, "stalled")
        c.sql("""
            ALTER MATERIALIZED VIEW mv APPLY REPLACEMENT rp1;
            CREATE REPLACEMENT MATERIALIZED VIEW rp2 FOR mv
                IN CLUSTER stalled AS SELECT * FROM t;
            ALTER CLUSTER stalled SET (REPLICATION FACTOR 0);
            """)
        wait_for_client_retirement(c, [incarnation])
        [(rp2_id,)] = c.sql_query(
            "SELECT id FROM mz_materialized_views WHERE name = 'rp2'"
        )

        # Reconstruct storage ownership without restarting compute dataflows.
        predecessors = catalog_client_incarnations(c)
        c.kill("materialized")
        c.up("materialized")
        wait_for_client_retirement(c, predecessors, predecessors.values())

        collection_states = storage_collection_states()
        mv_state = collection_states[mv_id]
        rp1_state = collection_states[rp1_id]
        rp2_state = collection_states[rp2_id]
        plain_mv_state = collection_states[plain_mv_id]
        mv_shard = data_shard(mv_state)
        plain_mv_shard = data_shard(plain_mv_state)

        assert data_shard(rp1_state) == mv_shard
        assert data_shard(rp2_state) == mv_shard
        assert "primary: None" in mv_state, mv_state
        assert f"primary: Some({debug_global_id(mv_id)})" in rp1_state, rp1_state
        assert f"primary: Some({debug_global_id(rp1_id)})" in rp2_state, rp2_state
        assert "primary: None" in plain_mv_state, plain_mv_state
        for collection_state in (mv_state, rp1_state, rp2_state, plain_mv_state):
            assert "read_policy: LagWriteFrontier" in collection_state, collection_state

        # Keep WAL entries observable: later catalog transactions acknowledge
        # completed finalization and remove its record.
        c.sql(
            "ALTER SYSTEM SET enable_storage_shard_finalization = false",
            port=6877,
            user="mz_system",
        )
        try:
            # Drop the staged replacement without applying it, then a plain MV
            # whose shard must be enqueued for finalization after bootstrap.
            for name, dropped_id in (("rp2", rp2_id), ("plain_mv", plain_mv_id)):
                c.sql(f"DROP MATERIALIZED VIEW {name}")
                # Durable read protection releases asynchronously after DROP.
                for _ in range(60):
                    metadata = storage_metadata()
                    collection_metadata = metadata["collection_metadata"]
                    unfinalized = metadata["unfinalized_shards"]
                    assert collection_metadata[mv_id] == mv_shard
                    assert mv_shard not in unfinalized, (
                        f"dropping {name} marked the target's shard {mv_shard} for"
                        f" finalization. Unfinalized shards: {unfinalized}"
                    )
                    if dropped_id not in collection_metadata and (
                        name != "plain_mv" or plain_mv_shard in unfinalized
                    ):
                        break
                    time.sleep(1)
                assert dropped_id not in collection_metadata, collection_metadata
            assert plain_mv_shard in unfinalized, (
                f"dropping a plain MV did not mark its shard {plain_mv_shard} for"
                f" finalization. Unfinalized shards: {unfinalized}"
            )
        finally:
            c.sql(
                "ALTER SYSTEM RESET enable_storage_shard_finalization",
                port=6877,
                user="mz_system",
            )

        c.sql(
            "CREATE REPLACEMENT MATERIALIZED VIEW rp3 FOR mv"
            " IN CLUSTER stalled AS SELECT * FROM t"
        )

        # The target's shard must not have been sealed.
        upper_empty = c.sql_query("""
            SELECT write_frontier IS NULL
            FROM mz_internal.mz_frontiers
            JOIN mz_materialized_views ON id = object_id
            WHERE name = 'mv'
            """)[0][0]
        assert not upper_empty, "the target MV's shard was sealed, its data is lost"


def workflow_test_github_10102(c: Composition) -> None:
    """
    Regression test for database-issues#10102:

        Dropping a materialized view that has (a) a subscribe reading from it
        and (b) has been replaced after the subscribe was started, causes envd
        to panic with "missing relation name".
    """

    c.up("materialized")

    c.sql("""
        CREATE TABLE t (a int);
        CREATE MATERIALIZED VIEW mv AS SELECT * FROM t;
        """)

    # Start a subscribe on the materialized view.
    def subscribe():
        cursor = c.sql_cursor()
        cursor.execute("BEGIN")
        cursor.execute("DECLARE c CURSOR FOR SUBSCRIBE mv")
        try:
            cursor.execute("FETCH ALL c WITH (timeout = '30s')")
        except DatabaseError as exc:
            assert (
                exc.diag.message_primary
                == 'query could not complete because relation "materialize.public.mv" was dropped'
            ), exc

    subscribe_thread = Thread(target=subscribe)
    subscribe_thread.start()

    # Wait for the subscribe to start.
    time.sleep(2)

    # Replace and drop the materialized view. This should not panic.
    c.sql("""
        CREATE REPLACEMENT MATERIALIZED VIEW rp FOR mv AS SELECT * FROM t;
        ALTER MATERIALIZED VIEW mv APPLY REPLACEMENT rp;
        DROP MATERIALIZED VIEW mv;
        """)

    subscribe_thread.join(timeout=10)
    assert not subscribe_thread.is_alive(), "subscribe should have terminated"


def workflow_test_optimizer_feature_override_after_restart(c: Composition) -> None:
    """
    Test that verifies that optimizer feature overrides survive envd restarts.
    """

    with c.override(
        Materialized(
            additional_system_parameter_defaults={
                "enable_eager_delta_joins": "false",
            },
        ),
    ):
        c.up("materialized")

        c.sql(
            """
            CREATE CLUSTER test (SIZE 'scale=1,workers=1')
                FEATURES (ENABLE EAGER DELTA JOINS = true);
            GRANT ALL ON CLUSTER test TO materialize;
            """,
            port=6877,
            user="mz_system",
        )

        c.sql("""
            SET cluster = test;

            CREATE TABLE t1 (x int, y int);
            CREATE TABLE t2 (x int, y int);
            CREATE TABLE t3 (x int, y int);
            CREATE MATERIALIZED VIEW mv2 IN CLUSTER test AS
                SELECT t1.y as f1, t2.y as f2, t3.y as f3
                FROM t1, t2, t3
                WHERE t1.x = t2.x AND t2.y = t3.y;
            """)

        plan1 = c.sql_query("EXPLAIN MATERIALIZED VIEW mv2")[0][0]

        c.kill("materialized")
        c.up("materialized")

        plan2 = c.sql_query("EXPLAIN MATERIALIZED VIEW mv2")[0][0]

        assert plan1 == plan2, f"before={plan1}\nafter={plan2}"


def workflow_test_expression_cache_on_ddl(c: Composition) -> None:
    """
    Test that expression cache entries created during DDL are reused on
    environmentd restart.
    """

    with c.override(
        Materialized(
            additional_system_parameter_defaults={
                "enable_eager_delta_joins": "false",
            },
            environment_extra=[
                "MZ_STARTUP_LOG_FILTER=mz_adapter::coord=debug,info",
            ],
        ),
    ):
        c.up("materialized")

        # Create a cluster with an optimizer feature override, to test that
        # the expression cache correctly stores per-cluster features.
        c.sql(
            """
            CREATE CLUSTER test_cache (SIZE 'scale=1,workers=1')
            FEATURES (ENABLE EAGER DELTA JOINS = true);
            GRANT ALL ON CLUSTER test_cache TO materialize;
            """,
            port=6877,
            user="mz_system",
        )

        c.sql("""
            SET cluster = test_cache;

            CREATE TABLE t (a int);
            CREATE DEFAULT INDEX ON t;
            CREATE MATERIALIZED VIEW mv AS SELECT a + 1 AS b FROM t;

            SELECT * FROM t;
            SELECT * FROM mv;
            """)

        c.kill("materialized")
        c.up("materialized")

        # Wait for the dataflows to be ready after restart.
        c.sql("""
            SET cluster = test_cache;
            SELECT * FROM t;
            SELECT * FROM mv;
            """)

        logs = c.invoke("logs", "materialized", capture=True).stdout

        # We expect cache hits for the user index and the materialized view.
        cache_hits = [
            line
            for line in logs.splitlines()
            if re.search(r"global expression cache hit for User\(\d+\)", line)
        ]
        assert len(cache_hits) == 2, cache_hits


def workflow_test_github_11219(c: Composition) -> None:
    """Regression test for database-issues#11219."""

    with c.override(
        Materialized(
            additional_system_parameter_defaults={
                "enable_alter_table_add_column": "true",
            },
        ),
    ):
        c.up("materialized")

        c.sql("""
            CREATE TABLE t1 (a int);
            CREATE INDEX idx1 ON t1 (a);
            CREATE MATERIALIZED VIEW mv1 AS SELECT a FROM t1;
            ALTER TABLE t1 ADD COLUMN b int;

            CREATE TABLE t2 (a int);
            CREATE MATERIALIZED VIEW mv2 AS SELECT a FROM t2;
            CREATE INDEX idx2 ON mv2 (a);
            CREATE REPLACEMENT MATERIALIZED VIEW rp FOR mv2 AS SELECT a FROM t2;
            ALTER MATERIALIZED VIEW mv2 APPLY REPLACEMENT rp;
            """)

        # Restart environmentd.
        # Before the fix, bootstrap would panic with "collection missing".
        c.kill("materialized")
        c.up("materialized")

        c.sql_query("SELECT a FROM t1")
        c.sql_query("SELECT a FROM mv2")


def workflow_test_item_parsing_expression_cache(c: Composition) -> None:
    """
    Test that the expression cache is hit during item parsing.

    When creating a view, when applying the catalog implications, we parse the
    view SQL. We rely on finding a compatible plan in the expression cache,
    since otherwise we'd need to invoke the optimizer on the coordinator
    thread.
    """

    with c.override(
        Materialized(
            additional_system_parameter_defaults={
                "log_filter": "mz_adapter::catalog::state=debug,info",
            },
        ),
    ):
        c.up("materialized")

        c.sql("CREATE VIEW v AS SELECT 1")

        logs = c.invoke("logs", "materialized", capture=True)
        assert (
            "local expression cache hit for User(" in logs.stdout
        ), "expression cache was not hit during view application"


def workflow_test_prometheus_metrics(c: Composition) -> None:
    """Test that mz_cluster_prometheus_metrics reports metrics."""

    with c.override(
        Testdrive(no_reset=True, default_timeout="60s"),
    ):
        c.up("materialized")

        c.sql("""
            CREATE CLUSTER cluster1 SIZE 'scale=2,workers=2';
            """)

        # Create a materialized view to generate compute activity.
        c.sql("""
            SET cluster = cluster1;
            CREATE TABLE t (a int);
            CREATE MATERIALIZED VIEW mv AS SELECT count(*) FROM t;
            """)

        c.testdrive(dedent("""
                > SET cluster = cluster1

                > SELECT count(*) > 0
                  FROM mz_introspection.mz_cluster_prometheus_metrics
                true

                > SELECT DISTINCT metric_type
                  FROM mz_introspection.mz_cluster_prometheus_metrics
                  WHERE metric_type IN ('counter', 'gauge')
                counter
                gauge

                > SELECT DISTINCT process_id
                  FROM mz_introspection.mz_cluster_prometheus_metrics
                  ORDER BY process_id
                0
                1
                """))

        # Disable scraping by setting the interval to 0s.
        c.sql(
            """
            ALTER SYSTEM SET compute_prometheus_introspection_scrape_interval = '0s';
            """,
            port=6877,
            user="mz_system",
        )

        c.testdrive(dedent("""
                > SET cluster = cluster1

                > SELECT count(*) = 0
                  FROM mz_introspection.mz_cluster_prometheus_metrics
                true
                """))


def workflow_test_resource_usage(c: Composition) -> None:
    """Test that mz_cluster_replica_resource_usage reports observations per replica process."""

    c.up("materialized")

    # Sample fast, so the test does not have to wait out the default interval.
    c.sql(
        "ALTER SYSTEM SET mz_metrics_usage_refresh_interval = '1s';",
        port=6877,
        user="mz_system",
    )
    c.sql("CREATE CLUSTER cluster1 SIZE 'scale=2,workers=2';")

    def observations() -> dict[tuple[int, str, str], int]:
        with c.sql_cursor() as cursor:
            cursor.execute(b"SET cluster = cluster1")
            # `process_id` and `value` are `uint8`, which psycopg has no adapter for and hands
            # back as strings. Cast so the comparisons below are numeric, not lexicographic.
            cursor.execute(b"""
                SELECT process_id::int8, source, metric, value::int8
                FROM mz_introspection.mz_cluster_replica_resource_usage
                """)
            return {(r[0], r[1], r[2]): r[3] for r in cursor.fetchall()}

    # Both processes must report, and every process must report the same set of metrics: the two
    # run the same binary in the same environment, so a metric readable on one and not the other
    # means a reader failed rather than that the source is unavailable.
    for _ in range(60):
        before = observations()
        processes = {process_id for process_id, _, _ in before}
        per_process = {
            process_id: {(s, m) for p, s, m in before if p == process_id}
            for process_id in processes
        }
        if processes == {0, 1} and len(set(map(frozenset, per_process.values()))) == 1:
            break
        time.sleep(1)
    else:
        assert False, f"resource usage not reported for both processes: {before}"

    # `rusage` and `proc_status` are available on any Linux replica, so their absence is a bug
    # rather than an unsupported configuration. cgroup metrics are deliberately not asserted:
    # `memory.peak` and `memory.swap.peak` depend on the kernel version.
    metrics = {(source, metric) for _, source, metric in before}
    for required in [("rusage", "max_rss"), ("proc_status", "vm_rss")]:
        assert required in metrics, f"{required} missing from {sorted(metrics)}"

    # Every reported value must be a plain number. Nothing is allowed to surface as a sentinel.
    for key, value in before.items():
        assert value >= 0, f"{key} reported {value}"

    # Do some work to push usage up. Peaks must not go backwards, whether or not this particular
    # workload moves them.
    c.sql("""
        SET cluster = cluster1;
        CREATE TABLE t (a int);
        INSERT INTO t SELECT generate_series(1, 500000);
        CREATE MATERIALIZED VIEW mv AS SELECT count(*) FROM t;
        """)
    with c.sql_cursor() as cursor:
        cursor.execute(b"SET cluster = cluster1")
        cursor.execute(b"SELECT * FROM mv")
        cursor.fetchall()

    # Give the sampler a few intervals to observe the new usage.
    time.sleep(5)

    after = observations()

    # Peaks are monotonic, whether the kernel maintains them or the sampler folds them. Current
    # values are free to fall, so they are deliberately not checked here.
    peaks = [key for key in before if key[2].endswith("peak") or key[2] == "max_rss"]
    assert peaks, f"no peak metrics reported: {sorted(before)}"
    for key in peaks:
        assert key in after, f"{key} stopped being reported"
        assert (
            after[key] >= before[key]
        ), f"{key} peak fell from {before[key]} to {after[key]}"


def workflow_test_metrics_null_label(c: Composition) -> None:
    """SQL-198: `/metrics/mz_usage` must not abort environmentd when a
    Prometheus label column is SQL NULL. An unorchestrated cluster replica has
    `mz_cluster_replicas.size = NULL`, which used to reach an `.expect("must be
    string")` in the label-values assembly."""
    c.up("materialized")

    # The default `Materialized()` in this composition already enables
    # unorchestrated cluster replicas.
    c.sql(
        """CREATE CLUSTER sql198_unmgd REPLICAS (
               r1 (STORAGECTL ADDRESSES ['s:1234'],
                   COMPUTECTL ADDRESSES ['c:1234']))""",
        port=6877,
        user="mz_system",
    )

    try:
        result = c.exec(
            "materialized",
            "curl",
            "-sf",
            "http://localhost:6878/metrics/mz_usage",
            capture=True,
        )
        assert (
            result.returncode == 0
        ), f"metrics endpoint failed (rc={result.returncode})"
        assert len(result.stdout) > 0, "metrics response was empty"

        # Server is still alive.
        assert c.sql_query("SELECT 1", reuse_connection=False)[0][0] == 1
    finally:
        c.sql("DROP CLUSTER sql198_unmgd CASCADE", port=6877, user="mz_system")


def workflow_test_controller_oracle_stall(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """SQL-569: the cluster controller's timestamp-oracle reads must not grow
    with the number of `ON REFRESH` clusters.

    The controller gathers refresh-window inputs per scheduled cluster and then
    performs one shared oracle read for the whole reconciliation-phase batch, so
    a tick costs a bounded number of oracle round trips no matter how many
    clusters are scheduled. This counts the oracle's own `read_ts` operations
    over an idle window, first with `N` scheduled clusters and then with `2N`,
    and requires the count not to scale with the cluster count.

    The measurement counts operations rather than timing an unrelated cluster's
    reconciliation under injected oracle latency. Reconciliation latency is the
    per-tick oracle cost multiplied by however many controller ticks that
    convergence happens to span, and no test controls the second factor, so a
    latency measurement carries noise the size of the effect.
    """
    parser.add_argument("--scheduled-clusters", type=int, default=4)
    parser.add_argument("--observation-seconds", type=float, default=10.0)
    parser.add_argument("--tick-interval-ms", type=int, default=100)
    args = parser.parse_args()
    if args.scheduled_clusters < 1:
        parser.error("--scheduled-clusters must be at least 1")
    if args.observation_seconds < 1:
        parser.error("--observation-seconds must be at least 1")

    c.up("materialized")
    c.sql(
        "ALTER SYSTEM SET cluster_controller_tick_interval = "
        f"'{args.tick_interval_ms}ms'",
        port=6877,
        user="mz_system",
    )
    mz = c.sql_cursor()

    def oracle_read_ops() -> int:
        """The oracle's `read_ts` operation count.

        One operation is one round trip to the oracle's backing store. The
        batching oracle coalesces only concurrent callers, and a controller that
        awaited one read per scheduled cluster would await them serially, so the
        per-cluster reads a batch replaces are individually counted here.
        """
        metric = 'mz_ts_oracle_started_count{op="read_ts"}'
        result = c.exec(
            "materialized",
            "curl",
            "-sf",
            "http://localhost:6878/metrics",
            capture=True,
        )
        assert (
            result.returncode == 0
        ), f"metrics endpoint failed (rc={result.returncode})"
        for line in result.stdout.splitlines():
            if line.startswith(metric):
                return int(float(line.split()[-1]))
        raise AssertionError(f"{metric} is not reported")

    def reads_per_second() -> float:
        """Oracle reads per second over an otherwise idle observation window.

        The window must stay free of SQL, which would contribute reads of its
        own, so the counter is scraped over HTTP rather than queried.
        """
        before = oracle_read_ops()
        before_at = time.monotonic()
        time.sleep(args.observation_seconds)
        after = oracle_read_ops()
        after_at = time.monotonic()
        return (after - before) / (after_at - before_at)

    def create_scheduled_clusters(first: int, count: int) -> None:
        for i in range(first, first + count):
            cluster_name = sql.Identifier(f"cc_sched{i}")
            mz.execute(
                sql.SQL(
                    "CREATE CLUSTER {} (SIZE 'scale=1,workers=1', "
                    "SCHEDULE = ON REFRESH "
                    "(HYDRATION TIME ESTIMATE = '60 seconds'))"
                ).format(cluster_name)
            )
            mz.execute(
                sql.SQL(
                    "CREATE MATERIALIZED VIEW {} IN CLUSTER {} "
                    "WITH (REFRESH = EVERY '1 second') AS "
                    "SELECT count(*) FROM cc_sched_t"
                ).format(sql.Identifier(f"cc_sched{i}_mv"), cluster_name)
            )

    def await_scheduled_replicas(expected: int) -> None:
        start = time.monotonic()
        while True:
            mz.execute(
                "SELECT count(DISTINCT c.id), count(*) "
                "FROM mz_clusters c JOIN mz_cluster_replicas r "
                "ON r.cluster_id = c.id "
                "WHERE c.name LIKE 'cc\\_sched%' ESCAPE '\\'"
            )
            cluster_count, replica_count = mz.fetchall()[0]
            if cluster_count == expected and replica_count == expected:
                return
            if time.monotonic() - start >= 120:
                mz.execute(
                    "SELECT c.name, count(r.id) "
                    "FROM mz_clusters c LEFT JOIN mz_cluster_replicas r "
                    "ON r.cluster_id = c.id "
                    "WHERE c.name LIKE 'cc\\_sched%' ESCAPE '\\' "
                    "GROUP BY c.name ORDER BY c.name"
                )
                replica_counts = mz.fetchall()
                raise AssertionError(
                    "scheduled cluster replica counts after 120s: "
                    f"{replica_counts}. Expected exactly {expected} cc_sched "
                    "clusters with exactly one replica each"
                )
            time.sleep(0.05)

    mz.execute("CREATE TABLE cc_sched_t (x int)")

    # The controller reads the oracle only for a refresh-window batch, so with no
    # scheduled cluster this window carries whatever else in the system reads the
    # oracle while idle. It is the baseline both measurements subtract.
    idle_rps = reads_per_second()

    create_scheduled_clusters(0, args.scheduled_clusters)
    await_scheduled_replicas(args.scheduled_clusters)
    single_rps = reads_per_second()

    create_scheduled_clusters(args.scheduled_clusters, args.scheduled_clusters)
    await_scheduled_replicas(2 * args.scheduled_clusters)
    double_rps = reads_per_second()

    single_excess = single_rps - idle_rps
    double_excess = double_rps - idle_rps
    print("oracle read_ts operations per second while idle:")
    print(f"  0 scheduled clusters : {idle_rps:.1f}")
    print(f"  {args.scheduled_clusters} scheduled clusters : {single_rps:.1f}")
    print(f"  {2 * args.scheduled_clusters} scheduled clusters : {double_rps:.1f}")

    # A tick reads the oracle once per refresh-window batch, so a reconciling
    # scheduled cluster contributes on the order of one read per tick. The floor
    # sits far below that because it only has to establish that the batch path
    # runs at all: the tick interval is a floor on the cadence, not a promise,
    # and a busy machine ticks slower than the configured interval.
    minimum_excess = 0.25 * 1000 / args.tick_interval_ms
    assert single_excess >= minimum_excess, (
        f"{args.scheduled_clusters} scheduled clusters added only "
        f"{single_excess:.1f} oracle reads per second over the idle baseline, "
        f"expected at least {minimum_excess:.1f}. The controller may not be "
        "reconciling them, which would leave this test measuring nothing"
    )
    growth = double_excess / single_excess
    ceiling = 1.5
    print(f"  growth from doubling the cluster count : {growth:.2f}x")
    assert growth < ceiling, (
        f"doubling the scheduled cluster count from {args.scheduled_clusters} to "
        f"{2 * args.scheduled_clusters} multiplied the controller's oracle reads "
        f"by {growth:.2f}x (ceiling {ceiling}x), so the reads did not stay "
        "bounded per reconciliation phase"
    )


def workflow_adapter_loss(c: Composition) -> None:
    """Source-fed execution and history compaction survive loss of SQL ingress.

    Table/webhook-fed work may pause. The stopped adapter's holds retain history
    until replacement. Queries and those dataflows must catch up after restart.
    All outage observations use Kafka or read-only Persist CLI, never another
    adapter. Physical compaction is checked after adapter replacement with
    replicas alive, before testing replica reconstruction without SQL ingress.
    """
    timeout = 420
    adapter = Materialized(
        deploy_generation=1,
        external_metadata_store=True,
        external_blob_store=True,
        use_default_volumes=False,
        support_external_clusterd=True,
        # The workflow verifies restart with the native catalog context intact.
        # A harness restart after the overrides unwind would use another blob
        # store and omit the replicas' reconstruction configuration.
        sanity_restart=False,
        additional_system_parameter_defaults={
            "enable_catalog_read_protection": "true",
            "unsafe_enable_unorchestrated_cluster_replicas": "true",
            "enable_index_options": "true",
            "persist_inline_writes_single_max_bytes": "0",
            "persist_compaction_heuristic_min_inputs": "2",
            "enable_metric_sink": "true",
        },
    )
    replicas = ("clusterd1", "clusterd2", "clusterd3")
    running_replicas = set(replicas)
    blob_uri = minio_blob_uri()
    consensus_uri = (
        f"postgres://root@{c.metadata_store()}:26257?options=--search_path=consensus"
    )
    prefix = f"adapter-loss-{uuid4().hex}"
    source_topic = f"{prefix}-input"
    outputs = {name: f"{prefix}-{name}" for name in ("source", "table", "webhook")}
    td = Testdrive(
        name="adapter-loss-testdrive",
        materialize_url=f"postgres://materialize@{adapter.name}:6875",
        materialize_url_internal=f"postgres://mz_system@{adapter.name}:6877",
        no_reset=True,
        no_consistency_checks=True,
        set_persist_urls=False,
        materialize_params={"cluster": "compute_cluster"},
    )

    def produce(value: int, count: int = 1) -> None:
        c.exec(
            "kafka",
            "kafka-console-producer",
            "--bootstrap-server=kafka:9092",
            f"--topic={source_topic}",
            "--command-property=acks=all",
            stdin="".join(f"{item}\n" for item in range(value, value + count)),
        )

    def consume(name: str, count: int) -> set[int]:
        # read_committed is essential: uncommitted sink output is not execution
        # evidence. Start at the beginning so every check includes the warmup row.
        result = c.exec(
            "kafka",
            "kafka-console-consumer",
            "--bootstrap-server=kafka:9092",
            f"--topic={outputs[name]}",
            "--from-beginning",
            f"--max-messages={count}",
            "--timeout-ms=10000",
            "--command-property=isolation.level=read_committed",
            capture=True,
            capture_stderr=True,
            check=False,
        )
        if result.returncode and "TimeoutException" not in (result.stderr or ""):
            raise RuntimeError(f"Kafka verification failed: {result}")
        try:
            return {json.loads(line)["v"] for line in result.stdout.splitlines()}
        except json.JSONDecodeError as error:
            raise RuntimeError(
                f"Kafka returned non-JSON records: stdout={result.stdout!r}, stderr={result.stderr!r}"
            ) from error

    def inspect(shard: str) -> dict:
        wall_start_ms = time.time_ns() // 1_000_000
        result = c.run(
            "persistcli",
            "inspect",
            "state",
            "--shard-id",
            shard,
            "--blob-uri",
            blob_uri,
            "--consensus-uri",
            consensus_uri,
            capture=True,
            rm=True,
        )

        # CLI inspection serializes ProtoRollup, not SQL INSPECT SHARD's State.
        # Timestamp codecs store u64 bits in signed protobuf int64 elements.
        def frontier(proto: dict) -> list[int]:
            elements = proto["elements"]
            assert len(elements) <= 1, elements
            return [element % (2**64) for element in elements]

        rollup = json.loads(result.stdout)
        trace = rollup["trace"]
        physical = [
            *trace["legacy_batches"],
            *(entry["batch"] for entry in trace["hollow_batches"]),
        ]
        # Spine descriptions include empty intervals omitted from hollow batches.
        # An empty upper means the shard is closed, not timestamp zero.
        logical = (
            [entry["batch"] for entry in trace["spine_batches"]]
            if trace["spine_batches"]
            else trace["legacy_batches"]
        )
        uppers = [frontier(batch["desc"]["upper"]) for batch in logical]
        upper = (
            []
            if any(not upper for upper in uppers)
            else [max((u[0] for u in uppers), default=0)]
        )
        return {
            "wall_start_ms": wall_start_ms,
            "wall_end_ms": time.time_ns() // 1_000_000,
            "leased_readers": rollup["leased_readers"],
            "critical_readers": rollup["critical_readers"],
            "since": frontier(trace["since"]),
            "upper": upper,
            "batches": [
                {
                    "len": batch["len"],
                    **{
                        name: frontier(batch["desc"][name])
                        for name in ("lower", "upper", "since")
                    },
                }
                for batch in physical
            ],
        }

    def compacted_past(state: dict, timestamp: int) -> bool:
        # Require persisted history compaction, not just new batches or permission.
        return (
            bool(state["since"])
            and state["since"][0] > timestamp
            and any(
                batch["len"] > 0
                and batch["lower"][0] <= timestamp
                and batch["since"]
                and batch["since"][0] > timestamp
                for batch in state["batches"]
            )
        )

    def absent() -> None:
        assert not c.is_running(adapter.name), "adapter restarted during absence"
        for replica in running_replicas:
            assert c.is_running(replica), f"replica stopped: {replica}"

    def curated_frontiers(replica: str) -> dict[str, float]:
        response = requests.get(
            f"http://localhost:{c.port(replica, 6878)}/metrics", timeout=5
        )
        response.raise_for_status()
        return {
            name: float(value)
            for name, value in re.findall(
                r'^mz_compute_metric_sink_frontier_ms\{sink="([^"]+)"\} ([^\s]+)$',
                response.text,
                re.MULTILINE,
            )
        }

    def observers_advanced(replica: str, before: dict[str, float]) -> bool:
        current = curated_frontiers(replica)
        return bool(before) and all(
            0 < frontier < current.get(name, 0) < float(2**64 - 1)
            for name, frontier in before.items()
        )

    def successive_observer_progress(replicas: Collection[str]) -> None:
        before = {replica: curated_frontiers(replica) for replica in replicas}
        deadline = time.monotonic() + timeout
        for _ in range(2):
            while True:
                absent()
                current = {replica: curated_frontiers(replica) for replica in replicas}
                if all(
                    metric_names <= before[replica].keys()
                    and all(
                        0
                        < before[replica][name]
                        < current[replica].get(name, 0)
                        < float(2**64 - 1)
                        for name in metric_names
                    )
                    for replica in replicas
                ):
                    print(f"Curated outage progress: before={before}, after={current}")
                    before = current
                    break
                if time.monotonic() >= deadline:
                    raise AssertionError(
                        f"Curated frontiers did not keep advancing: {before=}, {current=}"
                    )
                time.sleep(0.25)

    with (
        c.override(adapter, td, Minio(setup_materialize=True)),
        ExitStack() as replica_overrides,
    ):
        c.up("kafka", adapter.name)
        # Reuse the environment's actual reconstruction context from a managed
        # replica. This keeps unmanaged replicas on the same size map, defaults,
        # and deployment metadata without duplicating Rust configuration defaults.
        catalog_options = native_catalog_options(c, adapter.name)
        c.sql(
            """
            CREATE CLUSTER cluster1 REPLICAS (replica1 (
                STORAGECTL ADDRESSES ['clusterd1:2100'],
                STORAGE ADDRESSES ['clusterd1:2103'],
                COMPUTECTL ADDRESSES ['clusterd1:2101'],
                COMPUTE ADDRESSES ['clusterd1:2102'],
                WORKERS 2
            ));
        """,
            service=adapter.name,
        )
        c.sql(
            """
            CREATE CLUSTER compute_cluster REPLICAS (
                replica1 (
                    STORAGECTL ADDRESSES ['clusterd2:2100'],
                    STORAGE ADDRESSES ['clusterd2:2103'],
                    COMPUTECTL ADDRESSES ['clusterd2:2101'],
                    COMPUTE ADDRESSES ['clusterd2:2102'], WORKERS 2
                ),
                replica2 (
                    STORAGECTL ADDRESSES ['clusterd3:2100'],
                    STORAGE ADDRESSES ['clusterd3:2103'],
                    COMPUTECTL ADDRESSES ['clusterd3:2101'],
                    COMPUTE ADDRESSES ['clusterd3:2102'], WORKERS 2
                )
            );
            """,
            service=adapter.name,
        )
        placements = {
            ("cluster1", "replica1"): "clusterd1",
            ("compute_cluster", "replica1"): "clusterd2",
            ("compute_cluster", "replica2"): "clusterd3",
        }
        identities = c.sql_query(
            """SELECT c.name, r.name, c.id, r.id
               FROM mz_clusters c JOIN mz_cluster_replicas r ON r.cluster_id = c.id
               WHERE c.name IN ('cluster1', 'compute_cluster')""",
            service=adapter.name,
        )
        assert {(c, r) for c, r, _, _ in identities} == set(placements), identities
        replica_overrides.enter_context(
            c.override(
                *[
                    Clusterd(
                        name=placements[cluster_name, replica_name],
                        workers=2,
                        options=[
                            f"--catalog-cluster-id={cluster_id}",
                            f"--catalog-replica-id={replica_id}",
                            *catalog_options,
                        ],
                    )
                    for cluster_name, replica_name, cluster_id, replica_id in identities
                ]
            )
        )
        c.up(*replicas)
        c.exec(
            "kafka",
            "kafka-topics",
            "--bootstrap-server=kafka:9092",
            "--create",
            f"--topic={source_topic}",
            "--partitions=1",
            "--replication-factor=1",
        )
        produce(0)
        deadline = time.monotonic() + timeout
        while True:
            with c.sql_connection(
                service=adapter.name, port=6877, user="mz_system"
            ) as conn:
                row = conn.execute("""
                    SELECT EXISTS (
                        SELECT 1 FROM mz_internal.mz_catalog_raw
                        WHERE data->>'kind' = 'ClientIncarnation'
                          AND data->'value'->'realization'->>'Replica' IS NOT NULL
                    )
                """).fetchone()
                assert row is not None
                if row[0]:
                    break
            if time.monotonic() >= deadline:
                raise AssertionError("No native replica participant")
            time.sleep(0.25)
        # Controls ingest the same Kafka records into a separate shard. Their
        # permitted stalls must not hold back the source-only compaction check.
        # The zero-replica retention input has no compute readers. Readers on
        # the shared recovery input can leave valid Persist leases after SIGKILL.
        c.testdrive(
            dedent(f"""
            > CREATE CONNECTION al_kafka TO KAFKA
              (BROKER 'kafka:9092', SECURITY PROTOCOL PLAINTEXT)
            > CREATE SOURCE al_source IN CLUSTER cluster1
              FROM KAFKA CONNECTION al_kafka (TOPIC '{source_topic}')
            > CREATE TABLE al_input FROM SOURCE al_source
              (REFERENCE "{source_topic}") FORMAT TEXT ENVELOPE NONE
              WITH (RETAIN HISTORY = FOR '1s')
            > CREATE SOURCE al_history_source IN CLUSTER cluster1
              FROM KAFKA CONNECTION al_kafka (TOPIC '{source_topic}')
            > CREATE TABLE al_history_input FROM SOURCE al_history_source
              (REFERENCE "{source_topic}") FORMAT TEXT ENVELOPE NONE
              WITH (RETAIN HISTORY = FOR '1s')
            > CREATE CLUSTER al_history REPLICAS ()
            > CREATE INDEX al_history_idx IN CLUSTER al_history ON al_history_input (text)
              WITH (RETAIN HISTORY = FOR '30s')
            > CREATE SOURCE al_control_source IN CLUSTER cluster1
              FROM KAFKA CONNECTION al_kafka (TOPIC '{source_topic}')
            > CREATE TABLE al_control_input FROM SOURCE al_control_source
              (REFERENCE "{source_topic}") FORMAT TEXT ENVELOPE NONE
            > CREATE TABLE al_table (factor bigint)
            > INSERT INTO al_table VALUES (1)
            > CREATE SOURCE al_webhook IN CLUSTER cluster1
              FROM WEBHOOK BODY FORMAT TEXT
            > CREATE MATERIALIZED VIEW al_source_mv IN CLUSTER compute_cluster
              WITH (RETAIN HISTORY = FOR '1s') AS
              SELECT text::bigint * 10 AS v FROM al_input
            > CREATE MATERIALIZED VIEW al_table_mv IN CLUSTER compute_cluster AS
              SELECT text::bigint * 10 * factor AS v
              FROM al_control_input CROSS JOIN al_table
            > CREATE MATERIALIZED VIEW al_webhook_mv IN CLUSTER compute_cluster AS
              SELECT text::bigint * 10 * body::bigint AS v
              FROM al_control_input CROSS JOIN al_webhook
            """),
            service=td.name,
        )
        webhook_url = (
            f"http://localhost:{c.port(adapter.name, 6876)}"
            "/api/webhook/materialize/public/al_webhook"
        )
        requests.post(webhook_url, data="1", timeout=10).raise_for_status()
        for name, topic in outputs.items():
            c.testdrive(
                dedent(f"""
                > CREATE SINK al_{name}_sink IN CLUSTER cluster1
                  FROM al_{name}_mv INTO KAFKA CONNECTION al_kafka (TOPIC '{topic}')
                  KEY (v) NOT ENFORCED FORMAT JSON ENVELOPE UPSERT
                > SELECT * FROM al_{name}_mv
                0
                """),
                service=td.name,
            )
            assert consume(name, 1) == {0}, f"{name} sink failed warmup"

        # Resolve shard identities while SQL is available. Never run testdrive
        # during absence: its initialization can connect even for Kafka commands.
        shards = dict(
            c.sql_query(
                """SELECT r.name, s.shard_id FROM mz_internal.mz_storage_shards s
                   JOIN mz_internal.mz_object_global_ids g ON g.global_id = s.object_id
                   JOIN mz_catalog.mz_relations r ON r.id = g.id
                   WHERE r.name IN ('al_input', 'al_source_mv', 'al_history_input')""",
                service=adapter.name,
            )
        )
        history_shard = shards.pop("al_history_input")
        assert set(shards) == {"al_input", "al_source_mv"}, shards
        metric_names = {"mz_metric_arrangement_sizes", "mz_metric_dataflow_errors"}
        deadline = time.monotonic() + timeout
        while True:
            metric_baselines = {
                replica: curated_frontiers(replica) for replica in replicas
            }
            if all(
                metric_names <= frontiers.keys()
                and all(0 < frontiers[name] < float(2**64 - 1) for name in metric_names)
                for frontiers in metric_baselines.values()
            ):
                break
            if time.monotonic() >= deadline:
                raise AssertionError(
                    f"Curated observers did not initialize: {metric_baselines}"
                )
            time.sleep(0.25)

        # Keep the warmup reads open across SIGKILL. The transaction's time domain
        # covers both input and MV, so silence must retain both histories.
        hold_conn = c.sql_connection(
            service=adapter.name, startup_params={"statement_timeout": f"{timeout}s"}
        )
        hold_conn.execute("SET cluster = compute_cluster")
        hold_conn.execute("BEGIN")
        assert hold_conn.execute("SELECT * FROM al_source_mv").fetchall() == [(0,)]
        assert hold_conn.execute("SELECT * FROM al_input").fetchall() == [("0",)]
        held_row = hold_conn.execute("SELECT mz_now()::text").fetchone()
        assert held_row is not None
        held_ts = int(held_row[0])
        outage_ids = dict(
            c.sql_query(
                """SELECT o.name, g.global_id FROM mz_objects o
                   JOIN mz_internal.mz_object_global_ids g ON g.id = o.id
                   WHERE o.name IN ('al_input', 'al_source_mv')""",
                service=adapter.name,
            )
        )
        outage_json_ids = {
            name: {"User": int(gid[1:])} for name, gid in outage_ids.items()
        }
        snapshot = catalog_protection_snapshot(c)
        predecessors = snapshot["client_incarnations"]
        adapter_ids = {
            key
            for key, owner in predecessors.items()
            if "Adapter" in owner["realization"]
        }
        assert len(adapter_ids) == 1, predecessors
        adapter_grants = [
            (gid, frontier)
            for owner, gid, frontier in snapshot["client_read_requirements"]
            if str(owner) in adapter_ids
        ]
        for name in shards:
            assert any(
                gid == outage_json_ids[name] and frontier <= held_ts
                for gid, frontier in adapter_grants
            ), (name, adapter_grants)
            bound = snapshot["collection_compaction_bounds"][outage_ids[name]][
                "elements"
            ]
            assert bound and bound[0] <= held_ts, (name, bound, held_ts)
        c.kill(adapter.name)
        try:
            absent()
            history_before = inspect(history_shard)
            assert history_before["upper"], history_before
            history_threshold = history_before["upper"][0] - 1
            before = {name: inspect(shard) for name, shard in shards.items()}
            assert all(state["upper"] for state in before.values()), before
            # Post-replacement compaction must pass the retained transaction too,
            # not merely an older cutoff that silence still permits compacting.
            thresholds = {
                name: max(state["upper"][0] - 1, held_ts)
                for name, state in before.items()
            }
            expected = {0}
            deadline = time.monotonic() + timeout
            n = 0
            while True:
                absent()
                n += 1
                produce(n)
                expected.add(n * 10)
                actual = consume("source", len(expected))
                after = {name: inspect(shard) for name, shard in shards.items()}
                absent()
                for name, state in after.items():
                    assert state["since"] and state["since"][0] <= held_ts, (
                        name,
                        held_ts,
                        state,
                    )
                if actual == expected and all(
                    observers_advanced(replica, metric_baselines[replica])
                    for replica in running_replicas
                ):
                    print(f"Adapter absent: Kafka MV/sink rows={sorted(actual)}")
                    print(
                        f"Silent adapter retains input and MV history at {held_ts}: {after}"
                    )
                    break
                if time.monotonic() >= deadline:
                    raise AssertionError(
                        f"Outage acceptance incomplete: Kafka_complete={actual == expected}, "
                        f"expected={expected}, Kafka={actual}, "
                        f"compactions before={before}, after={after}"
                    )

            successive_observer_progress(running_replicas)
            for shard in shards.values():
                held_state = inspect(shard)
                assert (
                    held_state["since"] and held_state["since"][0] <= held_ts
                ), held_state

            # Explicit adapter replacement retires the transaction's holds.
            # Keep replicas alive until physical compaction is observed: SIGKILL
            # leaves valid Persist reader leases that can still pin old history.
            c.up(adapter.name)
            wait_for_client_retirement(
                c,
                adapter_ids,
                [predecessors[key] for key in adapter_ids],
                timeout=timeout,
            )
            # Only replacement releases the stopped adapter's transient holds. Keep
            # the outage cutoffs and physical-compaction deadline for both shards.
            deadline = time.monotonic() + timeout
            compaction_wave_size = None
            compaction_waves_remaining = 4
            input_count = 1
            while True:
                first = n + 1
                produce(first, input_count)
                n += input_count
                expected.update(value * 10 for value in range(first, n + 1))
                actual = consume("source", len(expected))
                after = {name: inspect(shard) for name, shard in shards.items()}
                physical_progress = {
                    name: compacted_past(after[name], thresholds[name])
                    for name in shards
                }
                if actual == expected and all(physical_progress.values()):
                    break
                assert time.monotonic() < deadline, (
                    f"History did not compact after adapter replacement: {physical_progress}, "
                    f"{held_ts=}, {after}, {expected=}, Kafka={actual}"
                )
                input_count = 1
                if (
                    actual == expected
                    and not all(physical_progress.values())
                    and compaction_waves_remaining
                    and all(
                        state["since"] and state["since"][0] > thresholds[name]
                        for name, state in after.items()
                    )
                ):
                    # Permission alone does not rewrite batches. Supply bounded
                    # ordinary input, completing each wave through Kafka first.
                    if compaction_wave_size is None:
                        compaction_wave_size = max(
                            1,
                            max(
                                sum(batch["len"] for batch in state["batches"])
                                for state in after.values()
                            ),
                        )
                    input_count = compaction_wave_size
                    compaction_waves_remaining -= 1

            # Capture the executions this outage replaces, including the second
            # adapter execution and the replicas about to be killed.
            predecessors = catalog_client_incarnations(c)
            metric_baselines = {
                replica: curated_frontiers(replica) for replica in replicas
            }
            c.kill(adapter.name)
            absent()
            # Reconstruct with no SQL ingress after the first hold was retired.
            # Stop the surviving compute sibling before producing a fresh value:
            # its shared Persist upper cannot stand in for restarted-replica work.
            c.kill("clusterd3")
            running_replicas.remove("clusterd3")
            absent()
            c.up("clusterd3")
            running_replicas.add("clusterd3")
            c.kill("clusterd2")
            running_replicas.remove("clusterd2")
            n += 1
            produce(n)
            expected.add(n * 10)
            deadline = time.monotonic() + timeout
            while True:
                absent()
                assert not c.is_running("clusterd2"), "compute sibling restarted"
                actual = consume("source", len(expected))
                absent()
                assert not c.is_running("clusterd2"), "compute sibling restarted"
                if actual == expected and observers_advanced(
                    "clusterd3", metric_baselines["clusterd3"]
                ):
                    print(
                        f"Restarted replica alone, adapter absent: "
                        f"fresh Kafka MV/sink value={n * 10}"
                    )
                    break
                if time.monotonic() >= deadline:
                    raise AssertionError(
                        f"Restarted replica did not reconstruct and progress: "
                        f"expected={expected}, Kafka={actual}"
                    )

            successive_observer_progress({"clusterd3"})
            # This replica is the only source and sink executor in cluster1.
            # Its replacement must reconstruct both sides without SQL ingress.
            c.kill("clusterd1")
            running_replicas.remove("clusterd1")
            absent()
            c.up("clusterd1")
            running_replicas.add("clusterd1")
            n += 1
            produce(n)
            expected.add(n * 10)
            deadline = time.monotonic() + timeout
            while True:
                absent()
                actual = consume("source", len(expected))
                if actual == expected and observers_advanced(
                    "clusterd1", metric_baselines["clusterd1"]
                ):
                    print(f"Restarted source and Kafka sink, adapter absent: {n * 10}")
                    break
                if time.monotonic() >= deadline:
                    raise AssertionError(
                        f"Storage replica did not reconstruct: expected={expected}, Kafka={actual}"
                    )

            successive_observer_progress({"clusterd1"})
            for name in ("table", "webhook"):
                actual = consume(name, len(expected))
                assert {0} <= actual <= expected, (name, actual)
                print(
                    f"Adapter absent: {name}-fed rows={sorted(actual)}, "
                    f"pending (allowed)={sorted(expected - actual)}"
                )
            # No SQL write attempt against a stopped adapter. Webhook ingress is
            # an HTTP negative control, with the same URL verified in warmup.
            try:
                response = requests.post(webhook_url, data="2", timeout=5)
            except (requests.ConnectionError, requests.Timeout):
                pass
            else:
                assert not response.ok, "stopped adapter accepted webhook input"
            absent()
        finally:
            # Restore ingress even on failure, without turning failed outage
            # observations into passing post-restart observations.
            c.up(*replicas)
            c.up(adapter.name)
            hold_conn.close()

        wait_for_client_retirement(
            c, predecessors, predecessors.values(), timeout=timeout
        )
        # No executor has ever existed for this index. Observe its retention
        # window across advancing permissions, without an arrangement or reader
        # protecting the historical points being tested.
        # Post-restart SQL must not reuse sockets cached before the adapter died.
        assert (
            c.sql_query(
                """SELECT count(*) FROM mz_cluster_replicas r
               JOIN mz_clusters c ON c.id = r.cluster_id
               WHERE c.name = 'al_history'""",
                service=adapter.name,
                reuse_connection=False,
            )
            == [(0,)]
        )
        history_ids = dict(
            c.sql_query(
                """SELECT o.name, g.global_id FROM mz_objects o
                   JOIN mz_internal.mz_object_global_ids g ON g.id = o.id
                   WHERE o.name IN ('al_history_input', 'al_history_idx')""",
                service=adapter.name,
                reuse_connection=False,
            )
        )
        assert set(history_ids) == {"al_history_input", "al_history_idx"}, history_ids
        input_id = history_ids["al_history_input"]
        index_id = history_ids["al_history_idx"]
        assert input_id.startswith("u"), input_id
        input_json_id = {"User": int(input_id[1:])}
        # This phase distinguishes the 30s index policy from outstanding grants.
        # Publish advances well within that window. Outage/recovery phases use
        # the default cadence.
        c.sql(
            "ALTER SYSTEM SET catalog_read_protection_publish_interval = '1s'",
            service=adapter.name,
            port=6877,
            user="mz_system",
        )
        deadline = time.monotonic() + timeout
        previous_unmasked = None
        unmasked_advances = 0
        while True:
            # Observe Persist first, so this timestamp is strictly historical at
            # the catalog snapshot. Leave room on both sides of the 30s window.
            state = inspect(history_shard)
            response = requests.get(
                f"http://localhost:{c.port(adapter.name, 6878)}/api/catalog/dump",
                timeout=10,
            )
            response.raise_for_status()
            snapshot = response.json()
            bounds = snapshot["collection_compaction_bounds"]
            clients = [
                (incarnation, frontier)
                for incarnation, gid, frontier in snapshot["client_read_requirements"]
                if gid == input_json_id
            ]
            maintained = {
                output: frontier
                for output, (inputs, frontier) in snapshot[
                    "maintained_read_requirements"
                ].items()
                if input_json_id in inputs and frontier is not None
            }
            assert len(state["upper"]) == len(state["since"]) == 1, state
            historical_ts = state["upper"][0] - 15_000
            input_since = bounds[input_id]["elements"]
            # A fresh index can lack its own published since. Its logical-input
            # retention still constrains the input's committed permission.
            index_since = bounds.get(index_id, {}).get("elements")
            # Include all outstanding grants, including silent executions.
            # Startup replica holds may need ordinary progress before this can
            # pass. The input's own 1s policy cannot account for this history.
            if (
                len(input_since) == 1
                and history_threshold < state["since"][0] <= historical_ts
                and input_since[0] <= historical_ts
                and (
                    index_since is None
                    or (len(index_since) == 1 and index_since[0] <= historical_ts)
                )
                and all(historical_ts < frontier for _, frontier in clients)
                and all(historical_ts < frontier for frontier in maintained.values())
            ):
                current = (state["upper"][0], input_since[0], state["since"][0])
                if previous_unmasked is None:
                    previous_unmasked = current
                elif all(
                    new > old
                    for new, old in zip(current, previous_unmasked, strict=True)
                ):
                    unmasked_advances += 1
                    previous_unmasked = current
                    print(
                        f"Zero-replica history: {historical_ts=}, {unmasked_advances=}, "
                        f"upper={state['upper']}, since={state['since']}, "
                        f"{input_since=}, {index_since=}, {clients=}, {maintained=}"
                    )
                    if unmasked_advances == 2:
                        break
            else:
                previous_unmasked = None
                unmasked_advances = 0
            if time.monotonic() >= deadline:
                raise AssertionError(
                    f"No unmasked index-policy history: {historical_ts=}, "
                    f"upper={state['upper']}, since={state['since']}, "
                    f"{input_since=}, {index_since=}, {clients=}, {maintained=}"
                )
            # Fresh records also let ordinary Persist listeners release prior
            # batches. Permission alone is not evidence of physical compaction.
            n += 1
            produce(n)
            expected.add(n * 10)
            time.sleep(0.25)

        c.sql(
            "ALTER SYSTEM RESET catalog_read_protection_publish_interval",
            service=adapter.name,
            port=6877,
            user="mz_system",
        )
        # The two unmasked advances prove the 30s policy without a reader or
        # executor. Only now extend this index's window to cover the reference
        # read, hydration, and indexed read, each with its existing 420s budget.
        c.sql(
            "ALTER INDEX al_history_idx SET (RETAIN HISTORY = FOR '30m')",
            service=adapter.name,
            reuse_connection=False,
        )

        def peek_strategy_counts() -> dict[str, float]:
            response = requests.get(
                f"http://localhost:{c.port(adapter.name, 6878)}/metrics", timeout=10
            )
            response.raise_for_status()
            counts = {"fast-path": 0.0, "persist-fast-path": 0.0}
            for line in response.text.splitlines():
                if not line.startswith("mz_time_to_first_row_seconds_count{"):
                    continue
                if not re.search(r'(?:\{|,)application_name="psql"(?:,|\})', line):
                    continue
                strategy = re.search(r'(?:\{|,)strategy="([^"]+)"', line)
                assert strategy is not None, line
                if strategy[1] in counts:
                    counts[strategy[1]] += float(line.rsplit(" ", 1)[1])
            return counts

        # Only now introduce a reader. Keep its logical-input hold through
        # hydration and the indexed read.
        historical_query = sql.SQL(
            "SELECT text FROM al_history_input ORDER BY text AS OF {}"
        ).format(sql.Literal(historical_ts))
        with c.sql_connection(service=adapter.name) as reference_conn:
            with reference_conn.cursor() as reference:
                reference.execute(
                    sql.SQL("SET statement_timeout = {}").format(
                        sql.Literal(f"{timeout}s")
                    )
                )
                reference.execute("SET cluster = compute_cluster")
                reference.execute("BEGIN")
                reference.execute(historical_query)
                historical_rows = reference.fetchall()
                assert historical_rows, "historical reference must include warmup data"
                # Make current contents observably different from the reference.
                # The final source/MV/sink checks require this fresh value too.
                n += 1
                assert (str(n),) not in historical_rows, historical_rows
                produce(n)
                expected.add(n * 10)
                c.sql(
                    "CREATE CLUSTER REPLICA al_history.first SIZE 'scale=1,workers=1'",
                    service=adapter.name,
                    reuse_connection=False,
                )
                with c.sql_connection(service=adapter.name) as index_conn:
                    with index_conn.cursor() as indexed:
                        indexed.execute(
                            sql.SQL("SET statement_timeout = {}").format(
                                sql.Literal(f"{timeout}s")
                            )
                        )
                        indexed.execute("SET cluster = al_history")
                        deadline = time.monotonic() + timeout
                        while True:
                            indexed.execute(
                                sql.SQL("EXPLAIN OPTIMIZED PLAN FOR {}").format(
                                    historical_query
                                )
                            )
                            plan = "\n".join(str(row[0]) for row in indexed.fetchall())
                            hydrated = c.sql_query(
                                """SELECT bool_and(h.hydrated)
                                   FROM mz_internal.mz_compute_hydration_statuses h
                                   JOIN mz_indexes i ON i.id = h.object_id
                                   WHERE i.name = 'al_history_idx'""",
                                service=adapter.name,
                                reuse_connection=False,
                            )
                            if hydrated == [(True,)] and re.search(
                                r"(?:ReadIndex|Indexed)[^\n]*al_history_idx", plan
                            ):
                                break
                            if time.monotonic() >= deadline:
                                raise AssertionError(
                                    f"Historical read must use the reconstructed index: {plan}, {hydrated=}"
                                )
                            time.sleep(0.25)
                        # Only this SELECT uses the psql metric label in this
                        # fixture. The pgwire metric records the actual execution
                        # strategy, so EXPLAIN alone or Persist fallback cannot pass.
                        indexed.execute("SET application_name = 'psql'")
                        before = peek_strategy_counts()
                        indexed.execute(historical_query)
                        assert indexed.fetchall() == historical_rows
                        after = peek_strategy_counts()
                        assert after["fast-path"] == before["fast-path"] + 1, (
                            before,
                            after,
                        )
                        assert (
                            after["persist-fast-path"] == before["persist-fast-path"]
                        ), (
                            before,
                            after,
                        )
                reference.execute("COMMIT")

        for name in outputs:
            c.testdrive(
                dedent(f"""
                > SELECT count(*), max(v) FROM al_{name}_mv
                {len(expected)} {n * 10}
                """),
                service=td.name,
            )
            assert consume(name, len(expected)) == expected, name
