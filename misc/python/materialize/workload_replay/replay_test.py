# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Tests for workload replay helpers."""

from __future__ import annotations

import json
import random
import subprocess
import threading
from collections import defaultdict
from pathlib import Path
from unittest.mock import MagicMock, Mock

import psycopg
import pymysql
import pytest
import zstandard

from materialize.cli.mz_workload_capture import parse_mz_list
from materialize.ui import CommandFailureCausedUIError
from materialize.workload_replay import (
    cluster_client,
    data,
    kubernetes,
    objects,
    qualification,
    replay,
    util,
)
from materialize.workload_replay import ingest as ingest_module
from materialize.workload_replay.column import Column
from materialize.workload_replay.qualification import (
    MESSAGE_SECONDS,
    catalog_layout,
    check_messages,
)
from materialize.workload_replay.replay import pg_params_to_psycopg


@pytest.mark.parametrize(
    "exit_code, oom, failure",
    [("137", "false", None), ("1", "false", "exit code 1"), ("137", "true", "OOM")],
)
def test_late_container_exit_before_restart(
    monkeypatch: pytest.MonkeyPatch, exit_code: str, oom: str, failure: str | None
) -> None:
    c = Mock()
    c.container_id.return_value = "old"
    c.invoke.side_effect = CommandFailureCausedUIError(
        "kill failed",
        cmd=[],
        stderr="tried to kill container, but did not receive an exit event",
    )
    output = Mock(side_effect=[exit_code, oom])
    monkeypatch.setattr(subprocess, "check_output", output)
    if failure:
        with pytest.raises(AssertionError, match=failure):
            qualification._kill_for_restart(c)
    else:
        qualification._kill_for_restart(c)
    output.assert_any_call(["docker", "wait", "old"], text=True, timeout=30)


def test_unrelated_kill_error_fails_restart() -> None:
    c = Mock()
    c.invoke.side_effect = CommandFailureCausedUIError(
        "kill failed", cmd=[], stderr="permission denied"
    )
    with pytest.raises(CommandFailureCausedUIError):
        qualification._kill_for_restart(c)


@pytest.mark.parametrize("kind", ["schema", "cluster"])
def test_missing_deploy_object_requires_preexisting_absence(kind: str) -> None:
    name = "staging_dbt_deploy"
    errors = [(f"XX000: unknown {kind} '{name}'", "SELECT 1")]
    stats = {"unexpected_errors": errors}
    qualification.check_query_errors(stats, set())
    with pytest.raises(AssertionError, match=f"unknown {kind}"):
        qualification.check_query_errors(stats, {(kind, name)})

    errors.append((f"XX000: unknown {kind} 'other'", "SELECT 2"))
    with pytest.raises(AssertionError, match="other"):
        qualification.check_query_errors(stats, set())


def test_missing_schema_only_exempts_matching_metadata_lookup() -> None:
    error = "XX000: unknown schema 'transient'"
    lookup = 'SELECT create_sql AS ddl FROM (SHOW CREATE MATERIALIZED VIEW "db"."transient"."v")'
    errors = [(error, lookup)]
    stats = {"unexpected_errors": errors}
    qualification.check_query_errors(stats, set())
    with pytest.raises(AssertionError, match="unknown schema"):
        qualification.check_query_errors(stats, {("schema", "transient")})
    for sql in (lookup.replace("transient", "other"), "SELECT * FROM transient.v"):
        mixed = {"unexpected_errors": [*errors, (error, sql)]}
        with pytest.raises(AssertionError, match="unknown schema"):
            qualification.check_query_errors(mixed, set())


def test_query_errors_use_each_captured_outcome(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = MagicMock()
    monkeypatch.setattr(replay, "_get_connection", lambda c: conn)
    stats = {"failed": 0, "total": 0, "errors": defaultdict(list), "timings": []}
    query = {
        "sql": "SELECT $1::int",
        "params": ["1"],
        "statement_type": "select",
        "transaction_isolation": "serializable",
        "cluster": "quickstart",
        "database": "materialize",
        "search_path": [],
    }

    def run(status: str, error: str | None = None) -> None:
        def execute(statement, params=None):
            if params is not None and error:
                raise psycopg.Error(error)

        conn.cursor.return_value.__enter__.return_value.execute.side_effect = execute
        replay.run_query(
            Mock(), dict(query, finished_status=status), stats, False, threading.Event()
        )

    run("error", "internal error")
    run("success", "invalid input syntax for type integer")
    run("success", "unknown catalog item")
    qualification.check_query_errors(stats, set())

    run("success", "internal error")
    run("success")
    assert stats["failed"] == 4
    assert len(stats["timings"]) == 1
    with pytest.raises(AssertionError, match="internal error"):
        qualification.check_query_errors(stats, set())


def test_query_connection_error_fails_qualification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(replay, "_thread_local", threading.local())
    c = Mock()
    c.sql_connection.side_effect = psycopg.OperationalError("connection refused")
    stats = {"failed": 0, "errors": defaultdict(list)}
    query = {"sql": "SELECT 1", "finished_status": "success"}
    replay.run_query(c, query, stats, False, threading.Event())
    with pytest.raises(AssertionError, match="connection refused"):
        qualification.check_query_errors(stats, set())


def test_view_creation_time_excludes_failed_attempts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    items = {
        "sources": {},
        "tables": {},
        "views": {"a": {"create_sql": "CREATE VIEW a AS SELECT * FROM b"}},
        "materialized_views": {
            "b": {"create_sql": "CREATE MATERIALIZED VIEW b AS SELECT 1"}
        },
        "indexes": {},
    }
    c = Mock()
    c.sql.side_effect = [psycopg.Error("unknown catalog item"), None, None]
    monkeypatch.setattr(
        objects, "time", Mock(monotonic=Mock(side_effect=[0, 40, 75, 76, 77]))
    )
    times = objects.run_create_objects_part_2(
        c, set(), {"databases": {"db": {"s": items}}}, verbose=False
    )
    assert times == {"db.s.a": 1, "db.s.b": 35}


def test_view_templates_respect_ddl_budget() -> None:
    conn = Mock()
    conn.execute.return_value.fetchall.return_value = [
        ("db.s1.v", "x", "SELECT 1"),
        ("db.s2.v", "y", "SELECT 2"),
        ("db.s3.v", "z", "SELECT 3"),
    ]
    times: dict[str, float] = {
        "db.s1.v": qualification.DDL_SECONDS,
        "db.s2.v": qualification.DDL_SECONDS + 1,
    }
    assert qualification._view_templates(conn, times) == [("x", "SELECT 1")]
    with pytest.raises(AssertionError, match="No captured views"):
        qualification._view_templates(conn, {"db.s2.v": qualification.DDL_SECONDS + 1})


def test_shard_workloads_filters_before_splitting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(util, "LOCATION", tmp_path)
    monkeypatch.delenv("BUILDKITE", raising=False)
    monkeypatch.setenv("BUILDKITE_PARALLEL_JOB_COUNT", "2")
    (tmp_path / "a.yml.zst").write_bytes(
        zstandard.ZstdCompressor().compress(b"settings: {large: true}")
    )
    (tmp_path / "b.yml").write_text("settings: {scale_data: false}")
    (tmp_path / "c.yml").write_text("{}")
    for index, name in enumerate(["a.yml.zst", "c.yml"]):
        monkeypatch.setenv("BUILDKITE_PARALLEL_JOB", str(index))
        workloads = util.shard_workloads(["*.yml"], skip_without_data_scale=True)
        assert list(workloads) == [tmp_path / name]


@pytest.mark.parametrize(
    "clusters, replicas, total_clusters, total_replicas",
    [(92, 92, 362, 272), (3, 3, 350, 260), (7, 7, 350, 260), (10, 4, 350, 260)],
)
def test_catalog_layout_keeps_table_count_across_captures(
    clusters: int, replicas: int, total_clusters: int, total_replicas: int
) -> None:
    layout = catalog_layout(1, clusters, replicas)
    assert clusters + len(layout) == total_clusters
    assert replicas + sum(rf for rf, _ in layout) == total_replicas
    assert sum(tables for _, tables in layout) == 2700
    assert all(tables > 0 for _, tables in layout)


def test_catalog_layout_scales_down_for_smoke_tests() -> None:
    layout = catalog_layout(0.05, 3, 3)
    assert len(layout) == 15
    assert sum(rf for rf, _ in layout) == 10
    assert sum(tables for _, tables in layout) == 140


def test_generated_replicas_start_after_seeding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = Mock()
    sizes = {"clusters": 362, "replicas": 272}
    monkeypatch.setattr(qualification, "_catalog_sizes", Mock(return_value=sizes))
    monkeypatch.setattr(
        qualification, "_view_templates", Mock(return_value=[("x", "SELECT 1")])
    )
    monkeypatch.setattr(
        qualification, "catalog_layout", Mock(return_value=[(1, 1), (0, 1)])
    )
    sleep = Mock()
    monkeypatch.setattr(qualification.time, "sleep", sleep)
    conn.execute.side_effect = [None, None, [("other",)], [("replay_compute_0",)]]
    ddl = Mock()
    monkeypatch.setattr(qualification, "_ddl", ddl)
    qualification.seed_catalog(conn, 1, [], {})
    statements = [call.args[1] for call in ddl.call_args_list]
    assert sum("REPLICATION FACTOR 0" in sql for sql in statements) == 2
    assert statements[-1] == "ALTER CLUSTER replay_compute_0 SET (REPLICATION FACTOR 1)"
    assert sum(sql.startswith("ALTER CLUSTER") for sql in statements) == 1
    sleep.assert_called_once()


def test_replica_wait_reports_missing_cluster(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = Mock()
    conn.execute.return_value = [("ready",)]
    monkeypatch.setattr(qualification, "BOOT_SECONDS", 0)
    with pytest.raises(TimeoutError, match=r"still offline: \['waiting'\]"):
        qualification._wait_for_replicas(conn, {"ready", "waiting"})


def test_slow_ddl_only_defers_completed_seed_statements(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    conn = Mock()
    before = {"disk": Mock(read_count=30, write_count=20)}
    after = {"disk": Mock(read_count=230, write_count=120)}
    monkeypatch.setattr(
        qualification, "time", Mock(monotonic=Mock(side_effect=[0, 100] * 3))
    )
    monkeypatch.setattr(
        qualification.psutil, "disk_io_counters", Mock(side_effect=[before, after] * 3)
    )
    slow: list[str] = []
    sql = "CREATE VIEW v AS SELECT 1"
    qualification._ddl(conn, sql, deferred=slow)
    assert len(slow) == 1 and "CREATE VIEW v" in slow[0]
    assert "2.0 read IOPS, 1.0 write IOPS" in capsys.readouterr().out
    with pytest.raises(AssertionError, match="DDL took"):
        qualification._ddl(conn, sql)
    conn.execute.side_effect = psycopg.OperationalError("statement failed")
    with pytest.raises(psycopg.OperationalError, match="statement failed"):
        qualification._ddl(conn, sql, deferred=slow)
    assert len(slow) == 1


def test_slow_leader_ddl_keeps_churn_running(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = Mock()
    monkeypatch.setattr(
        qualification, "time", Mock(monotonic=Mock(side_effect=[0, 73] * 5))
    )
    monkeypatch.setattr(qualification.psutil, "disk_io_counters", Mock(return_value={}))
    failures: list[str] = []
    qualification._churn(conn, upgrading=True, deferred=failures)
    assert len(failures) == 4
    assert "CREATE SCHEMA" in failures[0]
    assert "RENAME TO replay_compute_0" in failures[-1]
    with pytest.raises(AssertionError, match="CREATE VIEW"):
        qualification._churn(conn, upgrading=False)


def test_coordinator_budget_per_message_kind() -> None:
    def histogram(kind: str, within: int, total: int) -> str:
        return (
            f'mz_slow_message_handling_bucket{{message_kind="{kind}",le="{MESSAGE_SECONDS}"}} {within}\n'
            f'mz_slow_message_handling_bucket{{message_kind="{kind}",le="+Inf"}} {total}\n'
        )

    fast = histogram("execute", 100000, 100000)
    check_messages(fast, "leader")
    with pytest.raises(AssertionError, match="follower: 1 caught_up"):
        check_messages(fast + histogram("caught_up", 9, 10), "follower")
    failures: list[str] = []
    check_messages(
        histogram("command-execute", 90, 97) + histogram("other", 0, 1),
        "baseline",
        deferred=failures,
    )
    assert len(failures) == 2
    assert "7 command-execute" in failures[0]
    assert "1 other" in failures[1]
    with pytest.raises(AssertionError, match="No coordinator"):
        check_messages("", "leader", deferred=failures)


def _catalog_metrics(
    executions: int, transactions: int, phase: str = "transact"
) -> str:
    return (
        'mz_slow_message_handling_bucket{message_kind="command-execute",le="8"} 90\n'
        f'mz_slow_message_handling_bucket{{message_kind="command-execute",le="+Inf"}} {90 + executions}\n'
        f'mz_catalog_transact_phase_seconds_bucket{{phase="{phase}",le="8"}} 36\n'
        f'mz_catalog_transact_phase_seconds_bucket{{phase="{phase}",le="+Inf"}} {36 + transactions}\n'
    )


def test_slow_catalog_execution_requires_recent_transaction(
    capsys: pytest.CaptureFixture[str],
) -> None:
    previous = check_messages(_catalog_metrics(1, 1), "leader")
    assert "SQL-585" in capsys.readouterr().out
    assert (
        check_messages(_catalog_metrics(1, 1), "leader", previous=previous) == previous
    )
    assert "SQL-585" not in capsys.readouterr().out

    split = check_messages(_catalog_metrics(1, 2), "leader", previous=previous)
    matched = check_messages(_catalog_metrics(2, 2), "leader", previous=split)
    assert "SQL-585" in capsys.readouterr().out
    with pytest.raises(AssertionError, match="1 command-execute"):
        check_messages(_catalog_metrics(3, 2), "leader", previous=matched)
    expired = check_messages(_catalog_metrics(1, 2), "leader", previous=split)
    with pytest.raises(AssertionError, match="1 command-execute"):
        check_messages(_catalog_metrics(2, 2), "leader", previous=expired)
    overlapping = check_messages(_catalog_metrics(2, 3), "leader", previous=split)
    check_messages(_catalog_metrics(3, 3), "leader", previous=overlapping)
    with pytest.raises(AssertionError, match="3 command-execute"):
        check_messages(_catalog_metrics(4, 3), "leader", previous=split)
    with pytest.raises(AssertionError, match="1 command-execute"):
        check_messages(_catalog_metrics(1, 1, "prep"), "leader")
    with pytest.raises(AssertionError, match="1 caught_up"):
        check_messages(
            _catalog_metrics(1, 1).replace("command-execute", "caught_up"), "leader"
        )
    with pytest.raises(AssertionError, match="counters reset"):
        check_messages(_catalog_metrics(0, 0), "leader", previous=previous)


def test_slow_view_stage_is_independent_of_catalog_execution(
    capsys: pytest.CaptureFixture[str],
) -> None:
    view = (
        'mz_slow_message_handling_bucket{message_kind="create_view_stage_ready",le="8"} 12\n'
        'mz_slow_message_handling_bucket{message_kind="create_view_stage_ready",le="+Inf"} 13\n'
    )
    combined = check_messages(view + _catalog_metrics(1, 1), "leader")
    output = capsys.readouterr().out
    assert "SQL-579" in output and "SQL-585" in output
    check_messages(view + _catalog_metrics(1, 1), "leader", previous=combined)
    assert "SQL-579" not in capsys.readouterr().out
    with pytest.raises(AssertionError, match="1 command-execute"):
        check_messages(view + _catalog_metrics(1, 0), "leader")
    with pytest.raises(AssertionError, match="1 create_index_stage_ready"):
        check_messages(view.replace("create_view", "create_index"), "leader")


def test_baseline_latency_fails_after_replay(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    c = MagicMock()
    sizes = {"items": 1}
    monkeypatch.setattr(
        qualification, "prepare_workload", Mock(return_value={"create_seconds": {}})
    )
    monkeypatch.setattr(qualification, "seed_catalog", Mock(return_value=sizes))
    response = MagicMock()
    response.__enter__.return_value.iter_lines.return_value = [
        b'mz_slow_message_handling_bucket{message_kind="command-execute",le="8"} 90',
        b'mz_slow_message_handling_bucket{message_kind="command-execute",le="+Inf"} 97',
        b'mz_catalog_transact_phase_seconds_bucket{phase="transact",le="8"} 36',
        b'mz_catalog_transact_phase_seconds_bucket{phase="transact",le="+Inf"} 39',
    ]
    monkeypatch.setattr(qualification.requests, "get", Mock(return_value=response))
    catalog = qualification.prepare_catalog(c, {}, None, 1, 1)
    assert "3 catalog transact phases" in capsys.readouterr().out
    assert len(catalog.baseline_failures) == 1
    monkeypatch.setattr(qualification, "_catalog_sizes", Mock(return_value=sizes))
    workload = MagicMock()
    workload.__enter__.return_value = (threading.Event(), {"queries": {}})
    monkeypatch.setattr(
        qualification, "continuous_workload", Mock(return_value=workload)
    )
    monitor = Mock()
    monkeypatch.setattr(qualification, "_monitor", monitor)
    with pytest.raises(AssertionError, match="7 command-execute"):
        qualification.replay_promoted(c, {}, 1, catalog)
    monitor.assert_called_once()


@pytest.mark.parametrize(
    "timings,batches,error",
    [([], 1, "Query replay"), ([1], 0, "Ingestion")],
)
def test_replay_checks_progress_and_system_replicas(
    monkeypatch: pytest.MonkeyPatch, timings: list[int], batches: int, error: str
) -> None:
    conn = Mock()
    conn.execute.side_effect = [
        [("15 min",)],
        [
            ("s1", "s1", "mz_system"),
            ("s2", "s2", "mz_catalog_server"),
            ("s3", "s3", "mz_probe"),
        ],
    ]
    monkeypatch.setattr(qualification, "check_coordinator", Mock())
    monkeypatch.setattr(
        qualification, "time", Mock(monotonic=Mock(side_effect=[0, 3600]))
    )
    check = Mock()
    stats = {"queries": {"timings": timings}, "ingestions": {"total": batches}}
    with pytest.raises(AssertionError, match=error):
        qualification._monitor(
            Mock(),
            conn,
            threading.Event(),
            stats,
            7200,
            check,
            qualification.SlowCounts(),
        )
    check.assert_called_once_with(
        ["cluster-s1-replica-s1", "cluster-s2-replica-s2", "cluster-s3-replica-s3"]
    )


def test_pg_params_to_psycopg_rewrites_placeholders() -> None:
    sql, params = pg_params_to_psycopg(
        "SELECT * FROM t WHERE id = $1 AND note = $2", ["7", "hi"]
    )
    assert sql == "SELECT * FROM t WHERE id = %s AND note = %s"
    assert params == ["7", "hi"]


def test_pg_params_to_psycopg_binds_redacted_params_as_null() -> None:
    # Anonymized parameters carry the '<REDACTED>' placeholder; replay no longer
    # knows the value or type, so it binds NULL (as it does for redacted SQL
    # literals).
    sql, params = pg_params_to_psycopg(
        "SELECT * FROM t WHERE id = $1 AND note = $2", ["<REDACTED>", "kept"]
    )
    assert params == [None, "kept"]


def test_parse_mz_list_handles_empty_and_quoting() -> None:
    # An empty list must be [], not [""] (which renders as an invalid
    # "SET search_path =" during replay).
    assert parse_mz_list("{}") == []
    assert parse_mz_list("{public}") == ["public"]
    assert parse_mz_list("{public,other}") == ["public", "other"]
    # Quoted elements may contain commas and escaped quotes.
    assert parse_mz_list('{public,"weird,name"}') == ["public", "weird,name"]
    assert parse_mz_list(r'{"a\"b"}') == ['a"b']


def test_column_value_does_not_emit_default_expr_into_copy() -> None:
    # The captured default is a SQL expression. It is fine spliced into SQL, but
    # as a COPY text datum it would be inserted literally (e.g. the text
    # "now()") and fail to parse, so value(in_query=False) must never return it.
    col = Column("c", "timestamp with time zone", False, "now()", None)
    copy_values = {
        col.value(random.Random(seed), in_query=False) for seed in range(200)
    }
    assert "now()" not in copy_values
    sql_values = {col.value(random.Random(seed), in_query=True) for seed in range(200)}
    assert "now()" in sql_values


def test_kafka_value_is_raw_and_never_a_default_expr() -> None:
    # Avro-serialized fields and webhook bodies need raw values, not the SQL
    # default expression and not SQL-quoted strings.
    col = Column("c", "text", False, "'x'::text", None)
    values = {col.kafka_value(random.Random(seed)) for seed in range(200)}
    assert "'x'::text" not in values
    assert all(not v.startswith("'") for v in values if isinstance(v, str))


@pytest.mark.parametrize("source_type", ["postgres", "mysql"])
@pytest.mark.parametrize("fail_write", [False, True])
def test_continuous_ingestion_reuses_and_closes_connection(
    monkeypatch: pytest.MonkeyPatch,
    source_type: str,
    fail_write: bool,
) -> None:
    stop = threading.Event()
    c = Mock()
    c.default_port.return_value = 5432
    conn = MagicMock(closed=False, open=True)
    connect = Mock(return_value=conn)
    monkeypatch.setattr(ingest_module.psycopg, "connect", connect)
    monkeypatch.setattr(ingest_module.pymysql, "connect", connect)
    batches = 0
    write_error = (
        psycopg.OperationalError
        if source_type == "postgres"
        else pymysql.err.OperationalError
    )

    def cursor():
        nonlocal batches
        batches += 1
        if batches == 3:
            stop.set()
            if fail_write:
                if source_type == "mysql":
                    conn.open = False
                    conn.close.side_effect = pymysql.err.Error("Already closed")
                raise write_error("injected write failure")
        return MagicMock()

    conn.cursor.side_effect = cursor
    reference = "db.s.t" if source_type == "postgres" else "db.t"
    child = {
        "type": "table",
        "create_sql": f"CREATE TABLE t FROM SOURCE src (REFERENCE = {reference})",
        "messages_second": 10000,
        "columns": [
            {"name": "c", "type": "integer", "nullable": False, "default": None}
        ],
    }
    source = {"type": source_type, "children": {"t": child}}
    workload = {"databases": {"db": {"s": {"sources": {"source": source}}}}}
    threads = data.create_ingestions(
        c, workload, stop, 1, False, {"total": 0, "slow": 0, "failed": 0}
    )
    thread = threads[0]
    thread.start()
    try:
        if fail_write:
            with pytest.raises(write_error, match="injected write failure"):
                thread.join(timeout=5)
        else:
            thread.join(timeout=5)
        assert not thread.is_alive()
    finally:
        stop.set()
        if thread.is_alive():
            thread.join(timeout=5)
    assert batches == 3
    assert connect.call_count == 1
    c.default_port.assert_called_once_with(source_type)
    if source_type == "mysql" and fail_write:
        conn.close.assert_not_called()
    else:
        conn.close.assert_called_once_with()


@pytest.mark.parametrize("source_type", ["postgres", "mysql"])
def test_reference_connection_replaces_closed_connection(source_type: str) -> None:
    old = MagicMock(closed=False, open=True)
    new = MagicMock(closed=False, open=True)
    connect = Mock(side_effect=[old, new])
    key = (source_type, 5432, "db")
    with ingest_module.reuse_reference_connections():
        with ingest_module._reference_connection(key, connect) as conn:
            assert conn is old
        if source_type == "postgres":
            old.closed = True
        else:
            old.open = False
        with ingest_module._reference_connection(key, connect) as conn:
            assert conn is new
    assert connect.call_count == 2
    old.close.assert_not_called()
    new.close.assert_called_once_with()


def test_select_scalable_capture_by_metadata(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def capture(clusters: int, **settings: bool):
        return {
            "settings": settings,
            "clusters": {
                n: {"create_sql": "CREATE CLUSTER c SIZE = '25cc'"}
                for n in range(clusters)
            },
            "queries": [{}],
        }

    workloads = {
        "disabled": capture(1, large=True, scale_data=False),
        "small": capture(2),
        "large": capture(3, large=True),
    }
    monkeypatch.setattr(kubernetes, "get_paths", lambda globs: workloads.keys())
    monkeypatch.setattr(kubernetes, "load_workload", workloads.__getitem__)
    assert kubernetes.select_workload(False) == "large"
    assert kubernetes.select_workload(True) == "small"
    output = capsys.readouterr().out
    assert all(name not in output for name in workloads)
    workloads["duplicate"] = capture(4, large=True)
    with pytest.raises(ValueError, match="single large"):
        kubernetes.select_workload(False)


@pytest.mark.parametrize(
    "size,expected",
    [
        ("25cc", "25cc"),
        ("balanced_xxsmall_1_7", "50cc"),
        ("balanced_medium_7_45", "200cc"),
        ("balanced_large_14_90", "400cc"),
        ("800cc", "400cc"),
        ("3200cc", "1200cc"),
    ],
)
def test_operator_replica_size(size: str, expected: str) -> None:
    template = "CREATE CLUSTER c (SIZE = '{}', REPLICATION FACTOR = 2)"
    assert kubernetes.operator_cluster_sql(template.format(size)) == template.format(
        expected
    )


def test_promotion_ignores_stale_status(monkeypatch: pytest.MonkeyPatch) -> None:
    def instance(generation: int):
        return {
            "metadata": {"generation": 4},
            "status": {
                "conditions": [
                    {
                        "type": "UpToDate",
                        "reason": "ReadyToPromote",
                        "status": "Unknown",
                        "observedGeneration": generation,
                    },
                ],
                "requestedRolloutHash": str(generation),
            },
        }

    monkeypatch.setattr(
        kubernetes, "_get", Mock(side_effect=[instance(3), instance(4)])
    )
    monkeypatch.setattr(kubernetes.time, "sleep", Mock())
    assert kubernetes._wait_for("ReadyToPromote", 15)["requestedRolloutHash"] == "4"


def test_cluster_services_use_private_endpoints() -> None:
    c = cluster_client.ClusterServices("192.0.2.1")
    assert c.host("materialized") == "192.0.2.1"
    assert c.port("materialized", 6877) == 6877
    for service, port in [
        ("postgres", 5432),
        ("kafka", 9092),
        ("schema-registry", 8081),
    ]:
        assert c.host(service) == service
        assert c.default_port(service) == port


def test_repeat_reply_after_dropped_exec(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(kubernetes.time, "sleep", Mock())
    monkeypatch.setattr(
        kubernetes, "_get", Mock(return_value={"status": {"phase": "Running"}})
    )
    run = subprocess.run
    attempts = 0

    def disconnect_once(args, **kwargs):
        nonlocal attempts
        attempts += 1
        result = run(args[args.index("--") + 1 :], **kwargs, check=True)
        if attempts == 1:
            return subprocess.CompletedProcess(args, 1, stdout=b"")
        return result

    monkeypatch.setattr(subprocess, "run", disconnect_once)
    Path("request-2").write_text(json.dumps(["promote", None]))
    assert kubernetes._exchange(2, "192.0.2.1") == ("promote", None)
    assert json.loads(Path("response-1").read_text()) == "192.0.2.1"
    assert not Path("response-2").exists()
    assert attempts == 2


@pytest.mark.parametrize("state", ["state", "lastState"])
def test_oom_during_hydration_fails_before_restart(
    monkeypatch: pytest.MonkeyPatch, state: str
) -> None:
    pod = {
        "metadata": {"name": "replica"},
        "status": {
            "containerStatuses": [
                {"name": "clusterd", state: {"terminated": {"reason": "OOMKilled"}}}
            ]
        },
    }
    monkeypatch.setattr(kubernetes, "_get", Mock(return_value={"items": [pod]}))
    monkeypatch.setattr(
        subprocess,
        "run",
        Mock(return_value=subprocess.CompletedProcess([], 0, stdout=b"")),
    )
    with pytest.raises(AssertionError, match="replica/clusterd OOMKilled"):
        kubernetes._exchange(0, None)


@pytest.mark.parametrize("phase", ["Succeeded", "Failed"])
def test_client_exit_interrupts_pending_exec(
    monkeypatch: pytest.MonkeyPatch, phase: str
) -> None:
    monkeypatch.setattr(
        subprocess, "run", Mock(return_value=subprocess.CompletedProcess([], 137))
    )
    monkeypatch.setattr(
        kubernetes, "_get", Mock(return_value={"status": {"phase": phase}})
    )
    if phase == "Succeeded":
        assert kubernetes._exchange(5, None) == ("finished", None)
    else:
        with pytest.raises(RuntimeError, match="Replay client failed"):
            kubernetes._exchange(5, None)


def test_client_logs_resume_across_disconnect(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    stop = Mock()
    stop.is_set.side_effect = [False, False, True]
    timestamp = "2026-01-01T00:00:00.123456789Z"
    first = f"2026-01-01T00:00:00Z first\n{timestamp} second\n"
    logs = Mock(
        side_effect=[
            subprocess.CompletedProcess([], 0, stdout=first),
            subprocess.CompletedProcess([], 1, stdout=""),
            subprocess.CompletedProcess(
                [], 0, stdout=f"{first}2026-01-01T00:00:00.123456790Z third\n"
            ),
        ]
    )
    monkeypatch.setattr(subprocess, "run", logs)
    kubernetes._client_logs(stop)
    assert f"--since-time={timestamp}" in logs.call_args.args[0]
    assert capsys.readouterr().out.splitlines() == ["first", "second", "third"]


def test_replay_checks_promoted_pods(monkeypatch: pytest.MonkeyPatch) -> None:
    def pod(name: str):
        return {
            "metadata": {"name": name, "uid": name},
            "status": {
                "phase": "Running",
                "containerStatuses": [{"restartCount": 0, "state": {"running": {}}}],
            },
        }

    names = [
        "mz-environmentd-2-0",
        "mz-cluster-s2-replica-s1-gen-1-0",
        "mz-cluster-s2-replica-s1-gen-2-0",
    ]
    pods = [pod(name) for name in names]
    leader = pods[0]["status"]["containerStatuses"][0]
    leader.update(restartCount=1, lastState={"terminated": {"exitCode": 166}})
    monkeypatch.setattr(kubernetes, "_get", Mock(return_value={"items": pods}))
    check = kubernetes._pod_checker(names[0], 2)
    replicas = ["cluster-s2-replica-s1"]
    check(replicas)
    current = pods.pop()
    with pytest.raises(AssertionError, match="Missing system replica"):
        check(replicas)
    pods.append(current)
    leader["restartCount"] = 2
    with pytest.raises(AssertionError, match="restartCount"):
        check(replicas)
    leader["restartCount"] = 1
    leader["lastState"]["terminated"]["exitCode"] = 137
    with pytest.raises(AssertionError, match="restartCount"):
        check(replicas)
    leader["lastState"]["terminated"]["exitCode"] = 166
    pods[2]["metadata"]["uid"] = "replacement"
    with pytest.raises(AssertionError, match="replaced"):
        check(replicas)
    pods[2]["metadata"]["uid"] = names[2]
    pods[2]["status"]["containerStatuses"][0]["restartCount"] = 1
    with pytest.raises(AssertionError, match="restartCount"):
        check(replicas)
