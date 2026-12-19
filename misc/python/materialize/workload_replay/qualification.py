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
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
from itertools import cycle
from threading import Event
from typing import Any

import psutil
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

MIN_CLUSTERS = 350
MIN_REPLICAS = 260

# Provisional release budgets. The coordinator limit must be a histogram boundary.
BOOT_SECONDS = 600
CATCHUP_SECONDS = 1800
PROMOTION_SECONDS = 600
DDL_SECONDS = 30
MESSAGE_SECONDS = 8
MEMORY_GROWTH_MIB = 256


def catalog_connection(
    c: Composition, service: str = "materialized"
) -> psycopg.Connection:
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
def timed(operation: str, limit: int) -> Generator[None]:
    start = time.monotonic()
    yield
    elapsed = time.monotonic() - start
    print(f"{operation} took {elapsed:.1f}s (limit {limit}s)")
    assert elapsed <= limit, f"{operation} exceeded {limit}s by {elapsed - limit:.1f}s"


def _latency_failure(message: str, deferred: list[str] | None) -> None:
    if deferred is None:
        raise AssertionError(message)
    print(message, flush=True)
    deferred.append(message)


def _ddl(
    conn: psycopg.Connection, sql: str, *, deferred: list[str] | None = None
) -> None:
    before = psutil.disk_io_counters(perdisk=True, nowrap=False)
    start = time.monotonic()
    try:
        conn.execute(sql.encode())
    finally:
        elapsed = time.monotonic() - start
        if elapsed > DDL_SECONDS:
            after = psutil.disk_io_counters(perdisk=True, nowrap=False)
            for device in sorted(before.keys() & after.keys()):
                reads = after[device].read_count - before[device].read_count
                writes = after[device].write_count - before[device].write_count
                if reads or writes:
                    print(
                        f"Host {device} during slow DDL ({elapsed:.2f}s): "
                        f"{reads / elapsed:.1f} read IOPS, {writes / elapsed:.1f} write IOPS"
                    )
    if elapsed > DDL_SECONDS:
        _latency_failure(
            f"DDL took {elapsed:.2f}s (limit {DDL_SECONDS}s): {sql.split(' AS ', 1)[0][:200]}",
            deferred,
        )


def catalog_layout(scale: float, clusters: int, replicas: int) -> list[tuple[int, int]]:
    """Return the replication factor and table count for each added cluster."""
    # Keep the 27,000 added items and 27 million rows fixed across captures at
    # full scale. Smaller captures spread them over more clusters to reach the
    # lower end of the observed cluster and replica counts.
    base = math.ceil(270 * scale)
    count = max(base, math.ceil(MIN_CLUSTERS * scale) - clusters)
    active = max(math.ceil(180 * scale), math.ceil(MIN_REPLICAS * scale) - replicas)
    tables, extra = divmod(10 * base, count)
    return [(int(i < active), tables + int(i < extra)) for i in range(count)]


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
    conn: psycopg.Connection,
    scale: float,
    baseline_failures: list[str],
    create_seconds: dict[str, float],
    replica_size: str = "bootstrap",
) -> dict[str, int]:
    """Expand the captured catalog and return the resulting user object counts."""
    initial = _catalog_sizes(conn)
    layout = catalog_layout(scale, initial["clusters"], initial["replicas"])
    queries = cycle(_view_templates(conn, create_seconds))
    ddl = partial(_ddl, conn, deferred=baseline_failures)
    ddl("CREATE DATABASE replay_scale")
    active = []
    for i, (replicas, tables) in enumerate(layout):
        schema = f"replay_scale.s{i}"
        cluster = f"replay_compute_{i}"
        if replicas:
            active.append(cluster)
        # Both generations run concurrently. Omit introspection on added clusters.
        ddl(
            f"CREATE CLUSTER {cluster} SIZE '{replica_size}', REPLICATION FACTOR 0, "
            "INTROSPECTION INTERVAL '0s'",
        )
        ddl(f"CREATE ROLE replay_reader_{i}")
        ddl(f"CREATE SCHEMA {schema}")
        ddl(
            f"ALTER DEFAULT PRIVILEGES FOR ALL ROLES IN SCHEMA {schema} GRANT SELECT ON TABLES TO replay_reader_{i}",
        )
        for j in range(tables):
            table = f"{schema}.events_{j}"
            ddl(f"CREATE TABLE {table} (id bigint, category int, amount bigint)")
            conn.execute(
                f"INSERT INTO {table} SELECT x, x % 100, x * {j + 1} FROM generate_series(1, 10000) x".encode()
            )
            ddl(
                f"CREATE MATERIALIZED VIEW {schema}.totals_{j} IN CLUSTER {cluster} AS "
                f"SELECT category, count(*) AS n, sum(amount) AS total FROM {table} GROUP BY category",
            )
            ddl(
                f"CREATE INDEX totals_{j}_idx IN CLUSTER {cluster} ON {schema}.totals_{j} (category)",
            )
            for k in range(7):
                columns, definition = next(queries)
                ddl(f"CREATE VIEW {schema}.v_{j}_{k} ({columns}) AS {definition}")
        print(f"Seeded {i + 1}/{len(layout)} schemas")

    # Keep generated dataflows idle while the coordinator builds the catalog.
    print(f"Starting {len(active)} generated replicas")
    for cluster in active:
        ddl(f"ALTER CLUSTER {cluster} SET (REPLICATION FACTOR 1)")
    _wait_for_replicas(conn, set(active))
    seeded = _catalog_sizes(conn)
    assert seeded["clusters"] >= math.ceil(MIN_CLUSTERS * scale), seeded
    assert seeded["replicas"] >= math.ceil(MIN_REPLICAS * scale), seeded
    return seeded


def _wait_for_replicas(conn: psycopg.Connection, expected: set[str]) -> None:
    """Keep initial replica provisioning outside the restart measurement."""
    deadline = time.monotonic() + BOOT_SECONDS
    while True:
        online = conn.execute("""
            SELECT c.name FROM mz_clusters c
            JOIN mz_cluster_replicas r ON r.cluster_id = c.id
            JOIN mz_internal.mz_cluster_replica_statuses s ON s.replica_id = r.id
            WHERE s.status = 'online'
        """)
        missing = expected.difference(name for (name,) in online)
        if not missing:
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Generated replicas still offline: {sorted(missing)}")
        time.sleep(2)


def _catalog_sizes(conn: psycopg.Connection) -> dict[str, int]:
    sizes = dict(conn.execute("""
        SELECT 'items', count(*) FROM mz_objects WHERE id LIKE 'u%'
        UNION ALL SELECT 'clusters', count(*) FROM mz_clusters WHERE id LIKE 'u%'
        UNION ALL SELECT 'replicas', count(*) FROM mz_cluster_replicas WHERE id LIKE 'u%'
    """))
    print(f"Catalog sizes: {sizes}")
    return sizes


@dataclass(frozen=True)
class SlowCounts:
    executions: float = 0
    transactions: float = 0
    pending: float = 0
    view_stages: float = 0


def check_messages(
    metrics: str,
    service: str,
    *,
    previous: SlowCounts = SlowCounts(),
    deferred: list[str] | None = None,
) -> SlowCounts:
    """Check coordinator latency since the previous scrape of this process."""
    counts: dict[str, dict[float, float]] = {}
    phases: dict[str, dict[float, float]] = {}
    for family in text_string_to_metric_families(metrics):
        for sample in family.samples:
            if sample.name == "mz_slow_message_handling_bucket":
                counts.setdefault(sample.labels["message_kind"], {})[
                    float(sample.labels["le"])
                ] = sample.value
            elif sample.name == "mz_catalog_transact_phase_seconds_bucket":
                phases.setdefault(sample.labels["phase"], {})[
                    float(sample.labels["le"])
                ] = sample.value
    assert counts, f"No coordinator latency histogram for {service}"
    transactions = executions = view_stages = 0.0
    for phase, buckets in phases.items():
        if MESSAGE_SECONDS in buckets and math.inf in buckets:
            slow = buckets[math.inf] - buckets[MESSAGE_SECONDS]
            if phase == "transact":
                transactions = slow
                slow -= previous.transactions
            if slow > 0:
                print(
                    f"{service}: {slow:g} catalog {phase} phases took over {MESSAGE_SECONDS}s"
                )
    pending = transactions - previous.transactions
    assert pending >= 0, "Catalog latency counters reset"
    for kind, buckets in counts.items():
        slow = buckets[math.inf] - buckets[MESSAGE_SECONDS]
        if kind == "create_view_stage_ready":
            view_stages = slow
            slow -= previous.view_stages
            if slow > 0:
                print(
                    f"{service}: ignoring {slow:g} {kind} messages over "
                    f"{MESSAGE_SECONDS}s (SQL-579)"
                )
            continue
        if kind == "command-execute":
            executions = slow
            slow -= previous.executions
            # TODO: Remove after SQL-585. A scrape can fall between observing
            # transact and finishing the command. Use the previous interval's
            # unmatched transactions first and expire any left over.
            pending -= max(0, slow - previous.pending)
            if slow > 0 and pending >= 0:
                print(
                    f"{service}: ignoring {slow:g} slow {kind} messages matching "
                    f"catalog transactions over {MESSAGE_SECONDS}s (SQL-585)"
                )
                continue
        if slow > 0:
            _latency_failure(
                f"{service}: {slow:g} {kind} messages took over {MESSAGE_SECONDS}s",
                deferred,
            )
    assert executions >= previous.executions, "Coordinator latency counters reset"
    assert view_stages >= previous.view_stages, "View latency counters reset"
    return SlowCounts(executions, transactions, max(0, pending), view_stages)


def check_coordinator(
    c: Composition,
    service: str,
    *,
    previous: SlowCounts = SlowCounts(),
    deferred: list[str] | None = None,
) -> SlowCounts:
    with requests.get(
        f"http://{c.host(service)}:{c.port(service, 6878)}/metrics",
        timeout=30,
        stream=True,
    ) as response:
        response.raise_for_status()
        buckets = (
            line.decode()
            for line in response.iter_lines(chunk_size=65536)
            if line.startswith(
                (
                    b"mz_slow_message_handling_bucket{",
                    b"mz_catalog_transact_phase_seconds_bucket{",
                )
            )
        )
        return check_messages(
            "\n".join(buckets), service, previous=previous, deferred=deferred
        )


def _churn(
    conn: psycopg.Connection, *, upgrading: bool, deferred: list[str] | None = None
) -> None:
    ddl = partial(_ddl, conn, deferred=deferred)
    if upgrading:
        # Preflight restarts the candidate if it sees a change in user item or
        # replica IDs. Empty schemas have their own IDs outside both sets.
        ddl("CREATE SCHEMA replay_scale.pending")
        ddl("DROP SCHEMA replay_scale.pending")
    else:
        ddl(
            "CREATE VIEW replay_scale.s0.pending AS SELECT * FROM replay_scale.s0.totals_0",
        )
        ddl("DROP VIEW replay_scale.s0.pending")
    ddl("ALTER CLUSTER replay_compute_0 RENAME TO replay_green")
    ddl("ALTER CLUSTER replay_green RENAME TO replay_compute_0")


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


@contextmanager
def upgrade_churn(
    c: Composition, service: str, baseline_failures: list[str]
) -> Generator[Event]:
    """Keep DDL running until promotion fences the old leader."""

    stop = Event()
    promoting = Event()

    def churn() -> int:
        cycles = 0
        with catalog_connection(c, service) as conn:
            try:
                while not stop.is_set():
                    _churn(conn, upgrading=True, deferred=baseline_failures)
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
        yield promoting
    finally:
        stop.set()
        cycles = thread.join()
    print(f"Completed {cycles} DDL cycles during upgrade")
    assert cycles, "No DDL completed during upgrade"


def _upgrade(c: Composition, baseline_failures: list[str]) -> SlowCounts:
    with upgrade_churn(c, "mz_old", baseline_failures) as promoting:
        with timed("Catch-up", CATCHUP_SECONDS):
            c.up("materialized", wait=False, max_tries=1)
            c.await_mz_deployment_status(
                DeploymentStatus.READY_TO_PROMOTE, timeout=CATCHUP_SECONDS
            )
        check_coordinator(c, "mz_old", deferred=baseline_failures)
        previous = check_coordinator(c, "materialized")
        with timed("Promotion", PROMOTION_SECONDS):
            promoting.set()
            c.promote_mz(retire_mz_service=None)
            c.await_mz_deployment_status(
                DeploymentStatus.IS_LEADER, timeout=PROMOTION_SECONDS
            )
    c.kill_fenced_mz("mz_old")
    return previous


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
    for error, sql in query_stats.get("unexpected_errors", []):
        # The query log can span temporary namespaces already gone when
        # the catalog was captured. Never excuse a loss across promotion.
        missing = re.fullmatch(r"XX000: unknown (schema|cluster) '([^']+)'", error)
        if missing and missing.groups() not in before:
            kind, name = missing.groups()
            if name.endswith("_dbt_deploy"):
                continue
            lookup = re.fullmatch(
                r'SELECT [\w"]+ AS [\w"]+ FROM \(SHOW CREATE (?:\w+ ){1,2}'
                r'"[^"]+"\."([^"]+)"\."[^"]+"\);?',
                sql,
                re.IGNORECASE,
            )
            if kind == "schema" and lookup and lookup[1] == name:
                continue
        raise AssertionError(
            f"Previously successful query failed after promotion: {error[:500]} ({sql[:200]})"
        )


MemoryReader = Callable[[dict[str, str]], dict[str, float]]


def _docker_memory(c: Composition, replicas: dict[str, str]) -> dict[str, float]:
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
    return memory


def _monitor(
    c: Composition,
    conn: psycopg.Connection,
    stop: Event,
    stats: dict[str, Any],
    runtime: int,
    read_memory: MemoryReader,
    previous: SlowCounts,
) -> None:
    [(interval,)] = conn.execute("SHOW wallclock_lag_recording_interval")
    print(f"Recording wallclock lag every {interval}")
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
        previous = check_coordinator(c, "materialized", previous=previous)
        memory = read_memory(replicas)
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


@dataclass
class Catalog:
    sizes: dict[str, int]
    namespaces: set[tuple[str, str]]
    baseline_failures: list[str]


def prepare_catalog(
    c: Composition,
    workload: dict[str, Any],
    path: pathlib.Path | None,
    factor_initial_data: float,
    scale: float,
    *,
    external: bool = False,
) -> Catalog:
    # Keep baseline latency violations across the restart so we can still
    # measure the candidate's startup and memory use.
    baseline_failures: list[str] = []
    setup = prepare_workload(
        c, workload, path, factor_initial_data, verbose=False, external=external
    )
    with catalog_connection(c) as conn:
        # The catalog server indexes a day of lag history (SQL-649). At this
        # scale, one sample per minute fills the RSS budget during replay.
        conn.execute("ALTER SYSTEM SET wallclock_lag_recording_interval = '15min'")
        seeded = seed_catalog(
            conn,
            scale,
            baseline_failures,
            setup["create_seconds"],
            "25cc" if external else "bootstrap",
        )
        namespaces = set(conn.execute("""
            SELECT 'schema', name FROM mz_schemas
            UNION ALL SELECT 'cluster', name FROM mz_clusters
        """))
    check_coordinator(c, "materialized", deferred=baseline_failures)
    return Catalog(seeded, namespaces, baseline_failures)


def replay_promoted(
    c: Composition,
    workload: dict[str, Any],
    runtime: int,
    catalog: Catalog,
    read_memory: MemoryReader | None = None,
    *,
    previous: SlowCounts = SlowCounts(),
) -> None:
    with catalog_connection(c) as conn:
        # Fencing can interrupt a churn cycle between any two statements.
        _ddl(conn, "DROP SCHEMA IF EXISTS replay_scale.pending")
        if conn.execute(
            "SELECT 1 FROM mz_clusters WHERE name = 'replay_green'"
        ).fetchone():
            _ddl(conn, "ALTER CLUSTER replay_green RENAME TO replay_compute_0")
        promoted = _catalog_sizes(conn)
        assert (
            catalog.sizes == promoted
        ), f"Catalog changed from {catalog.sizes} to {promoted}"
        print("Starting post-upgrade replay")
        with continuous_workload(
            c, workload, collect_docker_stats=read_memory is None
        ) as (stop, stats):
            _monitor(
                c,
                conn,
                stop,
                stats,
                runtime,
                read_memory or partial(_docker_memory, c),
                previous,
            )
        # Exiting continuous_workload waits for in-flight queries to finish.
        check_query_errors(stats["queries"], catalog.namespaces)
    assert (
        not catalog.baseline_failures
    ), "Previous release exceeded latency budgets:\n" + "\n".join(
        catalog.baseline_failures
    )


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

    c.down(destroy_volumes=True, sanity_restart_mz=False)
    with c.override(generation("materialized", previous=True)):
        catalog = prepare_catalog(c, workload, path, factor_initial_data, scale)
        _kill_for_restart(c)

    # Restart under a different service name so the promoted generation owns
    # the materialized endpoint used by query replay and webhook ingestion.
    with c.override(
        generation("mz_old", previous=True), generation("materialized", previous=False)
    ):
        with timed("Restart", BOOT_SECONDS):
            c.up("mz_old", max_tries=1)
        previous = _upgrade(c, catalog.baseline_failures)
        replay_promoted(c, workload, runtime, catalog, previous=previous)
