# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Exercise restart, promotion and sustained replay on a large catalog."""

import math
import pathlib
import re
import statistics
import subprocess
import time
from collections.abc import Generator
from contextlib import contextmanager
from itertools import cycle
from threading import Event
from typing import Any

import psycopg
import requests
from prometheus_client.parser import text_string_to_metric_families

from materialize.docker import mz_image
from materialize.mz_version import MzVersion
from materialize.mzcompose.composition import Composition
from materialize.mzcompose.services.materialized import (
    LEADER_STATUS_HEALTHCHECK,
    DeploymentStatus,
    Materialized,
)
from materialize.ui import CommandFailureCausedUIError
from materialize.util import PropagatingThread
from materialize.version_list import get_previous_published_version
from materialize.workload_replay.config import (
    additional_system_parameter_defaults,
    cluster_replica_sizes,
)
from materialize.workload_replay.executor import continuous_workload, prepare_workload
from materialize.workload_replay.util import print_workload_stats

# Provisional release budgets. The coordinator limit must be a histogram boundary.
BOOT_SECONDS = 600
CATCHUP_SECONDS = 1800
PROMOTION_SECONDS = 600
DDL_SECONDS = 30
MESSAGE_SECONDS = 8
MEMORY_GROWTH_MIB = 256


def _connect(c: Composition, service: str = "materialized") -> psycopg.Connection:
    return c.sql_connection(
        service=service,
        user="mz_system",
        port=6877,
        startup_params={
            "cluster": "mz_catalog_server",
            "statement_timeout": f"{DDL_SECONDS}s",
        },
    )


@contextmanager
def _timed(operation: str, limit: int) -> Generator[None]:
    start = time.monotonic()
    yield
    elapsed = time.monotonic() - start
    print(f"{operation} took {elapsed:.1f}s (limit {limit}s)")
    assert elapsed <= limit, f"{operation} exceeded {limit}s by {elapsed - limit:.1f}s"


def _ddl(conn: psycopg.Connection, sql: str) -> None:
    start = time.monotonic()
    conn.execute(sql.encode())
    elapsed = time.monotonic() - start
    assert (
        elapsed <= DDL_SECONDS
    ), f"DDL took {elapsed:.2f}s (limit {DDL_SECONDS}s): {sql[:200]}"


def _view_templates(
    conn: psycopg.Connection, create_seconds: dict[str, float]
) -> list[tuple[str, str]]:
    definitions = conn.execute("""
        SELECT d.name || '.' || s.name || '.' || v.name,
               string_agg(quote_ident(c.name), ', ' ORDER BY c.position), v.definition
        FROM (
            SELECT id, schema_id, name, definition FROM mz_views WHERE id LIKE 'u%'
            UNION ALL
            SELECT id, schema_id, name, definition FROM mz_materialized_views WHERE id LIKE 'u%'
        ) v JOIN mz_columns c USING (id)
        JOIN mz_schemas s ON s.id = v.schema_id
        JOIN mz_databases d ON d.id = s.database_id
        GROUP BY v.id, d.name, s.name, v.name, v.definition ORDER BY v.id
    """).fetchall()
    templates = [
        (columns, definition)
        for name, columns, definition in definitions
        if create_seconds.get(name, math.inf) <= DDL_SECONDS
    ]
    print(
        f"Reusing {len(templates)} of {len(definitions)} captured views for catalog scaling"
    )
    assert templates, f"No captured views were created within {DDL_SECONDS}s"
    return templates


def seed_catalog(
    conn: psycopg.Connection, schemas: int, create_seconds: dict[str, float]
) -> None:
    """Add 100 items per schema, cycling through the capture's actual queries."""
    queries = cycle(_view_templates(conn, create_seconds))
    _ddl(conn, "CREATE DATABASE replay_scale")
    for i in range(schemas):
        schema = f"replay_scale.s{i}"
        cluster = f"replay_compute_{i}"
        # Both generations run concurrently. Keep the captured clusters' settings,
        # but omit introspection on the added clusters and pause one in three.
        replicas = 0 if i % 3 == 2 else 1
        _ddl(
            conn,
            f"CREATE CLUSTER {cluster} SIZE 'bootstrap', REPLICATION FACTOR {replicas}, "
            "INTROSPECTION INTERVAL '0s'",
        )
        _ddl(conn, f"CREATE ROLE replay_reader_{i}")
        _ddl(conn, f"CREATE SCHEMA {schema}")
        _ddl(
            conn,
            f"ALTER DEFAULT PRIVILEGES FOR ALL ROLES IN SCHEMA {schema} GRANT SELECT ON TABLES TO replay_reader_{i}",
        )
        for j in range(10):
            table = f"{schema}.events_{j}"
            _ddl(conn, f"CREATE TABLE {table} (id bigint, category int, amount bigint)")
            conn.execute(
                f"INSERT INTO {table} SELECT x, x % 100, x * {j + 1} FROM generate_series(1, 10000) x".encode()
            )
            _ddl(
                conn,
                f"CREATE MATERIALIZED VIEW {schema}.totals_{j} IN CLUSTER {cluster} AS "
                f"SELECT category, count(*) AS n, sum(amount) AS total FROM {table} GROUP BY category",
            )
            _ddl(
                conn,
                f"CREATE INDEX totals_{j}_idx IN CLUSTER {cluster} ON {schema}.totals_{j} (category)",
            )
            for k in range(7):
                columns, definition = next(queries)
                _ddl(
                    conn, f"CREATE VIEW {schema}.v_{j}_{k} ({columns}) AS {definition}"
                )
        print(f"Seeded {i + 1}/{schemas} schemas")


def _catalog_sizes(conn: psycopg.Connection) -> dict[str, int]:
    sizes = dict(conn.execute("""
        SELECT 'items', count(*) FROM mz_objects WHERE id LIKE 'u%'
        UNION ALL SELECT 'clusters', count(*) FROM mz_clusters WHERE id LIKE 'u%'
        UNION ALL SELECT 'replicas', count(*) FROM mz_cluster_replicas WHERE id LIKE 'u%'
    """))
    print(f"Catalog sizes: {sizes}")
    return sizes


def check_messages(metrics: str, service: str) -> None:
    """Fail on any coordinator message above budget since this process started."""
    counts: dict[str, dict[float, float]] = {}
    for family in text_string_to_metric_families(metrics):
        for sample in family.samples:
            if sample.name == "mz_slow_message_handling_bucket":
                counts.setdefault(sample.labels["message_kind"], {})[
                    float(sample.labels["le"])
                ] = sample.value
    assert counts, f"No coordinator latency histogram for {service}"
    for kind, buckets in counts.items():
        slow = buckets[math.inf] - buckets[MESSAGE_SECONDS]
        assert (
            slow == 0
        ), f"{service}: {slow:g} {kind} messages took over {MESSAGE_SECONDS}s"


def _check_coordinator(c: Composition, service: str) -> None:
    with requests.get(
        f"http://127.0.0.1:{c.port(service, 6878)}/metrics", timeout=30, stream=True
    ) as response:
        response.raise_for_status()
        buckets = (
            line.decode()
            for line in response.iter_lines(chunk_size=65536)
            if line.startswith(b"mz_slow_message_handling_bucket{")
        )
        check_messages("\n".join(buckets), service)


def _churn(conn: psycopg.Connection, *, upgrading: bool) -> None:
    if upgrading:
        # Preflight restarts the candidate if it sees a change in user item or
        # replica IDs. Empty schemas have their own IDs outside both sets.
        _ddl(conn, "CREATE SCHEMA replay_scale.pending")
        _ddl(conn, "DROP SCHEMA replay_scale.pending")
    else:
        _ddl(
            conn,
            "CREATE VIEW replay_scale.s0.pending AS SELECT * FROM replay_scale.s0.totals_0",
        )
        _ddl(conn, "DROP VIEW replay_scale.s0.pending")
    _ddl(conn, "ALTER CLUSTER replay_compute_0 RENAME TO replay_green")
    _ddl(conn, "ALTER CLUSTER replay_green RENAME TO replay_compute_0")


def _kill_for_restart(c: Composition) -> None:
    # Compose stops listing exited containers by default. Keep the ID so we
    # can verify this exact container even if it exits before docker wait.
    container = c.container_id("materialized")
    assert container, "No running materialized container before restart"
    try:
        c.invoke("kill", "-sSIGKILL", "materialized", capture_stderr=True)
    except CommandFailureCausedUIError as e:
        if "tried to kill container, but did not receive an exit event" not in (
            e.stderr or ""
        ):
            raise
        print(
            "Docker timed out waiting for SIGKILL. Waiting for the container to exit."
        )
    exit_code = subprocess.check_output(
        ["docker", "wait", container], text=True, timeout=30
    ).strip()
    assert (
        exit_code == "137"
    ), f"Expected SIGKILL before restart, got exit code {exit_code}"
    oom = subprocess.check_output(
        ["docker", "inspect", "--format", "{{.State.OOMKilled}}", container],
        text=True,
        timeout=30,
    ).strip()
    assert oom == "false", "Materialized was OOM killed before restart"


def _upgrade(c: Composition) -> None:
    stop = Event()
    promoting = Event()

    def churn() -> int:
        cycles = 0
        with _connect(c, "mz_old") as conn:
            try:
                while not stop.is_set():
                    _churn(conn, upgrading=True)
                    cycles += 1
                    stop.wait(1)
            except psycopg.OperationalError:
                # The takeover fences the leader, closing its SQL sessions.
                if not promoting.is_set() or not conn.closed:
                    raise
        return cycles

    thread = PropagatingThread(target=churn, name="ddl")
    thread.start()
    try:
        with _timed("Catch-up", CATCHUP_SECONDS):
            c.up("materialized", wait=False, max_tries=1)
            c.await_mz_deployment_status(
                DeploymentStatus.READY_TO_PROMOTE, timeout=CATCHUP_SECONDS
            )
        _check_coordinator(c, "mz_old")
        _check_coordinator(c, "materialized")
        with _timed("Promotion", PROMOTION_SECONDS):
            promoting.set()
            c.promote_mz(retire_mz_service=None)
            c.await_mz_deployment_status(
                DeploymentStatus.IS_LEADER, timeout=PROMOTION_SECONDS
            )
    finally:
        stop.set()
        cycles = thread.join()
    print(f"Completed {cycles} DDL cycles during upgrade")
    assert cycles, "No DDL completed during upgrade"
    c.kill_fenced_mz("mz_old")


def check_memory(name: str, samples: list[float]) -> None:
    """Compare median RSS in the second and last twelfths of the replay."""
    assert len(samples) >= 3, f"Too few RSS samples for {name}: {len(samples)}"
    window = max(1, len(samples) // 12)
    baseline = statistics.median(samples[window : 2 * window])
    final = statistics.median(samples[-window:])
    growth = final - baseline
    print(f"{name} median RSS: {baseline:.1f} -> {final:.1f} MiB")
    assert growth <= max(
        MEMORY_GROWTH_MIB, baseline * 0.2
    ), f"{name} RSS grew by {growth:.1f} MiB from {baseline:.1f} to {final:.1f} MiB"


def check_query_errors(
    query_stats: dict[str, Any], before: set[tuple[str, str]]
) -> None:
    """Fail if a previously successful query encountered an unexpected replay error."""
    for error, sql in query_stats.get("unexpected_errors", {}).items():
        # A capture can span a dbt deployment whose temporary namespaces
        # were already gone when the catalog was captured.
        missing = re.fullmatch(
            r"XX000: unknown (schema|cluster) '([^']+_dbt_deploy)'", error
        )
        if missing and missing.groups() not in before:
            continue
        raise AssertionError(
            f"Previously successful query failed after promotion: {error[:500]} ({sql[:200]})"
        )


def _monitor(
    c: Composition,
    conn: psycopg.Connection,
    stop: Event,
    stats: dict[str, Any],
    runtime: int,
) -> None:
    replicas = {
        f"cluster-{cluster}-replica-{replica}": name
        for cluster, replica, name in conn.execute("""
            SELECT c.id, r.id, c.name FROM mz_clusters c
            JOIN mz_cluster_replicas r ON r.cluster_id = c.id
            WHERE c.name IN ('mz_probe', 'mz_system', 'mz_catalog_server')
        """)
    }
    assert set(replicas.values()) == {
        "mz_system",
        "mz_probe",
        "mz_catalog_server",
    }, replicas
    samples: dict[str, list[float]] = {
        name: [] for name in [*replicas.values(), "environmentd"]
    }
    start = time.monotonic()
    checkpoint = min(3600, runtime)
    queries = ingestions = 0
    while True:
        _check_coordinator(c, "materialized")
        processes = c.exec(
            "materialized",
            "ps",
            "-ww",
            "-C",
            "environmentd,clusterd",
            "-o",
            "rss=,comm=,args=",
            capture=True,
            silent=True,
        ).stdout
        memory: dict[str, float] = {}
        for line in processes.splitlines():
            rss, command, args = line.split(maxsplit=2)
            if command == "environmentd":
                name = command
            else:
                match = re.search(r"cluster-s\d+-replica-s\d+\b", args)
                if not match or match[0] not in replicas:
                    continue
                name = replicas[match[0]]
            memory[name] = memory.get(name, 0) + int(rss) / 1024
        for name, series in samples.items():
            assert name in memory, f"No RSS sample for {name}"
            series.append(memory[name])
        elapsed = time.monotonic() - start
        print(f"{elapsed:.0f}s RSS (MiB): {memory}")
        if elapsed >= checkpoint:
            completed = len(stats["queries"]["timings"])
            batches = stats["ingestions"]["total"]
            print(
                f"Replay progress: {completed} successful queries, {batches} ingestion batches"
            )
            assert completed > queries, "Query replay made no progress"
            assert batches > ingestions, "Ingestion made no progress"
            queries, ingestions = completed, batches
            checkpoint += 3600
        if elapsed >= runtime:
            break
        _churn(conn, upgrading=False)
        if stop.wait(min(60, runtime / 12, runtime - elapsed)):
            raise RuntimeError("Replay stopped early")
    for name, series in samples.items():
        check_memory(name, series)


def qualify(
    c: Composition,
    path: pathlib.Path,
    workload: dict[str, Any],
    scale: float,
    runtime: int,
    factor_initial_data: float,
) -> None:
    print_workload_stats(path, workload)
    assert workload["queries"], "Select a workload with recorded queries"
    version = get_previous_published_version(
        MzVersion.parse_cargo(), previous_minor=True
    )
    print(f"Upgrading from {version}")
    image = mz_image("materialized", str(version))

    def generation(name: str, previous: bool) -> Materialized:
        return Materialized(
            name=name,
            image=image if previous else None,
            cluster_replica_size=cluster_replica_sizes,
            additional_system_parameter_defaults=additional_system_parameter_defaults,
            ports=[6875, 6874, 6876, 6877, 6878, 6880, 6881, 26257],
            external_metadata_store=True,
            sanity_restart=False,
            deploy_generation=0 if previous else 1,
            restart=None if previous else "on-failure",
            healthcheck=None if previous else LEADER_STATUS_HEALTHCHECK,
        )

    schemas = math.ceil(270 * scale)
    c.down(destroy_volumes=True, sanity_restart_mz=False)
    with c.override(generation("materialized", previous=True)):
        setup = prepare_workload(c, workload, path, factor_initial_data, verbose=False)
        with _connect(c) as conn:
            seed_catalog(conn, schemas, setup["create_seconds"])
            seeded = _catalog_sizes(conn)
            namespaces = set(conn.execute("""
                SELECT 'schema', name FROM mz_schemas
                UNION ALL SELECT 'cluster', name FROM mz_clusters
            """))
        _check_coordinator(c, "materialized")
        _kill_for_restart(c)

    # Restart under a different service name so the promoted generation owns
    # the materialized endpoint used by query replay and webhook ingestion.
    with c.override(
        generation("mz_old", previous=True), generation("materialized", previous=False)
    ):
        with _timed("Restart", BOOT_SECONDS):
            c.up("mz_old", max_tries=1)
        _upgrade(c)
        with _connect(c) as conn:
            # Fencing can interrupt a churn cycle between any two statements.
            _ddl(conn, "DROP SCHEMA IF EXISTS replay_scale.pending")
            if conn.execute(
                "SELECT 1 FROM mz_clusters WHERE name = 'replay_green'"
            ).fetchone():
                _ddl(conn, "ALTER CLUSTER replay_green RENAME TO replay_compute_0")
            promoted = _catalog_sizes(conn)
            assert seeded == promoted, f"Catalog changed from {seeded} to {promoted}"
            print("Starting post-upgrade replay")
            with continuous_workload(c, workload) as (stop, stats):
                _monitor(c, conn, stop, stats, runtime)
            # Exiting continuous_workload waits for in-flight queries to finish.
            check_query_errors(stats["queries"], namespaces)
