# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""
Test and benchmark execution for workload replay.
"""

from __future__ import annotations

import pathlib
import posixpath
import random
import threading
import time
from collections import defaultdict
from collections.abc import Callable, Generator
from contextlib import contextmanager
from typing import Any

from materialize.docker import mz_image
from materialize.mzcompose.composition import Composition, Service
from materialize.mzcompose.services.materialized import Materialized
from materialize.mzcompose.test_result import (
    FailedTestExecutionError,
    TestFailureDetails,
)
from materialize.util import PropagatingThread
from materialize.workload_replay.config import (
    LOCATION,
    SEED_RANGE,
    additional_system_parameter_defaults,
    cluster_replica_sizes,
)
from materialize.workload_replay.data import (
    create_ingestions,
    create_initial_data_external,
    create_initial_data_requiring_mz,
)
from materialize.workload_replay.objects import (
    run_create_objects_part_1,
    run_create_objects_part_2,
)
from materialize.workload_replay.replay import INVALID_INPUT_SYNTAX, continuous_queries
from materialize.workload_replay.stats import (
    compare_table,
    docker_stats,
    plot_docker_stats_compare,
    print_replay_stats,
)
from materialize.workload_replay.util import print_workload_stats, resolve_tag


def wait_for_freshness(c: Composition) -> None:
    print("Waiting for freshness")
    time.sleep(10)
    prev_lagging: set[str] = set()
    while True:
        lagging: set[str] = {
            entry[0]
            for entry in c.sql_query(
                """
            SELECT o.name
            FROM mz_internal.mz_materialization_lag l
            JOIN mz_objects o ON o.id = l.object_id
            WHERE o.name NOT LIKE 'mz_%'
              AND o.id NOT IN (SELECT id FROM mz_sinks)
              AND (l.global_lag IS NULL OR l.global_lag > INTERVAL '10 seconds')
            ORDER BY l.global_lag DESC NULLS FIRST
            LIMIT 5;""",
                user="mz_system",
                port=6877,
            )
        }
        if lagging:
            if lagging != prev_lagging:
                print(f"  Lagging: {', '.join(sorted(lagging))}")
                prev_lagging = lagging
            time.sleep(5)
        else:
            break
    print("Freshness complete")


def test(
    c: Composition,
    workload: dict[str, Any],
    file: pathlib.Path,
    factor_initial_data: float,
    factor_ingestions: float,
    factor_queries: float,
    runtime: int,
    verbose: bool,
    create_objects: bool,
    initial_data: bool,
    early_initial_data: bool,
    run_ingestions: bool,
    run_queries: bool,
    max_concurrent_queries: int,
    during_continuous: Callable[[], None] | None = None,
) -> dict[str, Any]:
    """Run a single workload test.

    When `during_continuous` is set, the continuous phase runs until the
    callback returns instead of for `runtime` seconds.
    """
    stats = prepare_workload(
        c,
        workload,
        file,
        factor_initial_data,
        verbose,
        create_objects,
        initial_data,
        early_initial_data,
    )
    with continuous_workload(
        c,
        workload,
        factor_ingestions,
        factor_queries,
        verbose,
        run_ingestions,
        run_queries,
        max_concurrent_queries,
    ) as (stop_event, replay_stats):
        if during_continuous is not None:
            during_continuous()
        else:
            stop_event.wait(timeout=runtime)
    stats.update(replay_stats)
    return stats


def prepare_workload(
    c: Composition,
    workload: dict[str, Any],
    file: pathlib.Path | None,
    factor_initial_data: float,
    verbose: bool,
    create_objects: bool = True,
    initial_data: bool = True,
    early_initial_data: bool = True,
    external: bool = False,
) -> dict[str, Any]:
    """Start the services and hydrate the captured workload."""
    if file is not None:
        print(f"--- {posixpath.relpath(file, LOCATION)}")
    settings = workload.get("settings", {})
    if settings.get("scale_data", True):
        factor_initial_data *= settings.get("factor_initial_data_multiplier", 1.0)
    else:
        factor_initial_data = 1.0
    print(f"Initial data factor: {factor_initial_data}")
    services = set()

    has_iceberg = False
    for schemas in workload["databases"].values():
        for objs in schemas.values():
            for connection in objs["connections"].values():
                if connection["type"] == "postgres":
                    services.add("postgres")
                elif connection["type"] == "mysql":
                    services.add("mysql")
                elif connection["type"] == "sql-server":
                    services.add("sql-server")
                elif connection["type"] in ("kafka", "confluent-schema-registry"):
                    services.update(["kafka", "schema-registry"])
                elif connection["type"] == "ssh-tunnel":
                    services.add("ssh-bastion-host")
                elif connection["type"] == "iceberg-catalog":
                    has_iceberg = (
                        True  # handled by setup_polaris_for_iceberg in objects.py
                    )
                elif connection["type"] == "aws-privatelink":
                    pass  # can't run outside of cloud
                elif connection["type"] == "aws":
                    pass  # handled together with iceberg-catalog when present
                else:
                    raise ValueError(f"Unhandled connection type {connection['type']}")

    print(f"Required services for connections: {services}")

    if external:
        unsupported = services - {"postgres", "kafka", "schema-registry"}
        if unsupported or has_iceberg:
            raise ValueError(
                f"Unsupported external replay services: {unsupported}, iceberg={has_iceberg}"
            )
    else:
        c.up(
            "materialized",
            *services,
            Service("testdrive", idle=True),
            *(
                [
                    Service("polaris-bootstrap", idle=True),
                    Service("polaris", idle=True),
                ]
                if has_iceberg
                else []
            ),
        )
        print(f"Console available: http://127.0.0.1:{c.port('materialized', 6874)}")

    stop_event = threading.Event()
    stats: dict[str, Any] = {}
    if create_objects:
        start_time = time.time()
        run_create_objects_part_1(c, services, workload, verbose)
        if not early_initial_data:
            stats["create_seconds"] = run_create_objects_part_2(
                c, services, workload, verbose
            )
        stats["object_creation"] = time.time() - start_time
    stats["initial_data"] = {"docker": [], "time": 0.0}
    stats_thread = PropagatingThread(
        target=docker_stats,
        name="docker-stats",
        args=(stats["initial_data"]["docker"], stop_event),
    )
    if not external:
        stats_thread.start()
    try:
        created_data = False
        if initial_data:
            print("Creating initial data")
            start_time = time.time()
            created_data = create_initial_data_external(
                c,
                workload,
                factor_initial_data,
                random.Random(random.randrange(SEED_RANGE)),
            )
            if early_initial_data:
                obj_start = time.time()
                stats["create_seconds"] = run_create_objects_part_2(
                    c, services, workload, verbose
                )
                stats["initial_data"]["sources_created_at"] = time.time()
                stats["object_creation"] += time.time() - obj_start
            created_data_requiring_mz = create_initial_data_requiring_mz(
                c,
                workload,
                factor_initial_data,
                random.Random(random.randrange(SEED_RANGE)),
            )
            created_data = created_data or created_data_requiring_mz
            stats["initial_data"]["time"] = time.time() - start_time
        elif early_initial_data:
            start_time = time.time()
            stats["create_seconds"] = run_create_objects_part_2(
                c, services, workload, verbose
            )
            stats["object_creation"] += time.time() - start_time

        # Wait for all user objects to hydrate before starting queries.
        print("Waiting for hydration")
        prev_not_hydrated: list[str] = []
        while True:
            not_hydrated: list[str] = [
                entry[0]
                for entry in c.sql_query(
                    """
                SELECT DISTINCT name
                    FROM (
                      SELECT o.name
                      FROM mz_objects o
                      JOIN mz_internal.mz_hydration_statuses h
                        ON o.id = h.object_id
                      WHERE NOT h.hydrated
                        AND o.name NOT LIKE 'mz_%'
                        AND o.id NOT IN (SELECT id FROM mz_sinks)

                      UNION ALL

                      SELECT o.name
                      FROM mz_objects o
                      JOIN mz_internal.mz_compute_hydration_statuses h
                        ON o.id = h.object_id
                      WHERE NOT h.hydrated
                        AND o.name NOT LIKE 'mz_%'
                        AND o.id NOT IN (SELECT id FROM mz_sinks)
                    ) x
                    ORDER BY 1;""",
                    user="mz_system",
                    port=6877,
                )
            ]
            if not_hydrated:
                if not_hydrated != prev_not_hydrated:
                    if external:
                        print(
                            f"  {len(not_hydrated)} names pending hydration: "
                            f"{', '.join(not_hydrated[:5])}"
                        )
                    else:
                        print(f"  Not yet hydrated: {', '.join(not_hydrated)}")
                    prev_not_hydrated = not_hydrated
                time.sleep(1)
            else:
                break
        print("Hydration complete")

        wait_for_freshness(c)
    finally:
        stop_event.set()
        if not external:
            stats_thread.join()

    if not created_data:
        del stats["initial_data"]

    return stats


@contextmanager
def continuous_workload(
    c: Composition,
    workload: dict[str, Any],
    factor_ingestions: float = 1,
    factor_queries: float = 1,
    verbose: bool = False,
    run_ingestions: bool = True,
    run_queries: bool = True,
    max_concurrent_queries: int = 1000,
    collect_docker_stats: bool = True,
) -> Generator[tuple[threading.Event, dict[str, Any]]]:
    """Replay until the caller exits. Signal early termination on worker failure."""
    stop_event = threading.Event()
    threads = []
    query_stats: dict[str, Any] = {"total": 0, "failed": 0, "slow": 0}
    stats: dict[str, Any] = {
        "queries": query_stats,
        "ingestions": {"total": 0, "failed": 0, "slow": 0},
    }
    if run_ingestions:
        print("Starting continuous ingestions")
        threads.extend(
            create_ingestions(
                c, workload, stop_event, factor_ingestions, verbose, stats["ingestions"]
            )
        )
    if run_queries and workload["queries"]:
        print("Starting continuous queries")
        stats["queries"]["timings"] = []
        stats["queries"]["errors"] = defaultdict(list)
        threads.append(
            PropagatingThread(
                target=continuous_queries,
                name="queries",
                args=(
                    c,
                    workload,
                    stop_event,
                    factor_queries,
                    verbose,
                    stats["queries"],
                    random.Random(random.randrange(SEED_RANGE)),
                    max_concurrent_queries,
                ),
            )
        )
    if not threads:
        print("No continuous ingestions or queries defined, skipping phase")
        stop_event.set()
        yield stop_event, stats
        return

    if collect_docker_stats:
        stats["docker"] = []
        threads.append(
            PropagatingThread(
                target=docker_stats,
                name="docker-stats",
                args=(stats["docker"], stop_event),
            )
        )
    for thread in threads:
        thread.start()
    try:
        yield stop_event, stats
    finally:
        stop_event.set()
        for thread in threads:
            thread.join()
        print_replay_stats(stats)


def benchmark(
    c: Composition,
    file: pathlib.Path,
    workload: dict,
    compare_against: str | None,
    factor_initial_data: float,
    factor_ingestions: float,
    factor_queries: float,
    runtime: int,
    verbose: bool,
    seed: str,
    early_initial_data: bool,
    max_concurrent_queries: int,
) -> None:
    """Run a benchmark of Materialize.

    When `compare_against` is set, an older reference version is run first and
    its stats are compared against the current version. Otherwise only the
    current version is run, which still exercises that the workload replays
    without crashing. A performance failure must repeat for the same metric in
    a fresh reference/current pair. Query errors are not retried.
    """

    services = [
        "materialized",
        "postgres",
        "mysql",
        "sql-server",
        "kafka",
        "schema-registry",
        "ssh-bastion-host",
        "testdrive",
        # Object-store and Iceberg-catalog state must be reset too, else it
        # persists between the reference and current runs of a comparison.
        "polaris",
        "polaris-bootstrap",
        "minio",
        "azurite",
    ]

    print_workload_stats(file, workload)

    def run(image: str | None) -> tuple[dict[str, Any], str]:
        print(f"-- Running against {image or 'current materialized'}")
        random.seed(seed)
        with c.override(
            Materialized(
                image=image,
                cluster_replica_size=cluster_replica_sizes,
                ports=[6875, 6874, 6876, 6877, 6878, 6880, 6881, 26257],
                environment_extra=["MZ_NO_BUILTIN_CONSOLE=0"],
                additional_system_parameter_defaults=additional_system_parameter_defaults,
            )
        ):
            stats = test(
                c,
                workload,
                file,
                factor_initial_data,
                factor_ingestions,
                factor_queries,
                runtime,
                verbose,
                True,
                True,
                early_initial_data,
                True,
                True,
                max_concurrent_queries,
            )
            version = c.query_mz_version()
        try:
            c.kill(*services)
        except:
            pass
        c.rm(*services, destroy_volumes=True)
        c.rm_volumes("mzdata")
        return stats, version

    if not compare_against:
        _, new_version = run(None)
        print(f"-- Ran {new_version} without a reference version to compare against")
        return

    tag = resolve_tag(compare_against)
    if tag is None:
        raise ValueError(f"Could not resolve reference {compare_against}")
    filename = posixpath.relpath(file, LOCATION)
    reference = mz_image("materialized", tag)
    pending: set[str] = set()
    tables = []
    for attempt in range(1, 3):
        if attempt == 1:
            stats_old, old_version = run(reference)
            stats_new, new_version = run(None)
        else:
            stats_new, new_version = run(None)
            stats_old, old_version = run(reference)
        print(f"-- Comparing {old_version} against {new_version}, attempt {attempt}")
        plot_docker_stats_compare(
            stats_old=stats_old,
            stats_new=stats_new,
            file=f"{filename}_attempt_{attempt}",
            old_version=old_version,
            new_version=new_version,
        )
        table, regressions = compare_table(stats_old, stats_new)
        tables.append(f"Attempt {attempt}\n{table}")
        details = "\n\n".join(tables)

        new_errors = [
            f"{error} in queries: {occurrences}"
            for error, occurrences in stats_new["queries"].get("errors", {}).items()
            if error not in stats_old["queries"].get("errors", {})
            # Random data can't satisfy every cast in captured queries.
            # E.g. text "bar" cast to bigint, or "005V" cast to uuid.
            and INVALID_INPUT_SYNTAX not in error
        ]
        if new_errors:
            raise FailedTestExecutionError(
                errors=[
                    TestFailureDetails(
                        message=f"Workload {filename} has new errors",
                        details="\n".join(new_errors) + "\n\n" + details,
                        test_class_name_override=filename,
                    )
                ]
            )

        pending = regressions if attempt == 1 else pending & regressions
        if not pending:
            break

    if pending:
        raise FailedTestExecutionError(
            errors=[
                TestFailureDetails(
                    message=f"Workload {filename} regressed",
                    details=f"Confirmed metrics: {', '.join(sorted(pending))}\n\n{details}",
                    test_class_name_override=filename,
                )
            ]
        )
