# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

import io
import json
import runpy
import time
from typing import cast
from unittest.mock import MagicMock, Mock

import psycopg
import pytest
from psycopg.pq import TransactionStatus

from materialize import MZ_ROOT
from materialize.cluster_spec_sheet_clock import (
    CLOCK_QUERY,
    calibrate_clock,
    offset_bounds,
)


@pytest.fixture(scope="module")
def harness(tmp_path_factory):
    from materialize.mzcompose import loader

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(
            loader, "composition_path", tmp_path_factory.mktemp("composition")
        )
        return runpy.run_path(str(MZ_ROOT / "test/cluster-spec-sheet/mzcompose.py"))


def test_clock_calibrations_bracket_normal_matrix(harness, monkeypatch, tmp_path):
    scenario = harness["DdlCatalogScalingScenario"](
        "views",
        [1, 8],
        20,
        3,
    )
    scenario.record_configuration = Mock()
    runner = Mock(scale=60)
    runner.run_query.side_effect = [[("view", 60)], [(0,)]]
    calls = []

    class Driver:
        def __init__(self, *args):
            pass

        def run(self, kind, phase, **kwargs):
            calls.append((kind, phase, kwargs))
            return {
                "samples": [
                    {"operation": op, "latency_seconds": 1} for op in ("create", "drop")
                ]
            }

        def close(self):
            pass

    namespace = scenario.run.__func__.__globals__
    calibrations = []
    monkeypatch.setitem(
        namespace,
        "calibrate_clock",
        lambda *args, **kwargs: calibrations.append((len(calls), kwargs)),
    )
    monkeypatch.setitem(namespace, "DdlMeasurement", Driver)
    monkeypatch.setattr(namespace["time"], "sleep", lambda _: None)
    monkeypatch.setattr(namespace["buildkite"], "is_in_buildkite", lambda: False)
    monkeypatch.chdir(tmp_path)
    (tmp_path / "test/cluster-spec-sheet").mkdir(parents=True)
    scenario.run(runner)
    assert len(calls) == 60
    assert runner.add_result.call_count == 36
    assert scenario.record_configuration.call_args.args[-1] == "after-measurement"

    assert calibrations[0][0] == 0
    assert calibrations[0][1]["boundary"] == "before_idle"
    assert [
        (n, c["boundary"], c["kind"], c["concurrency"]) for n, c in calibrations[1:]
    ] == [
        (10 * block + offset, boundary, kind, concurrency)
        for block, (concurrency, kind) in enumerate(
            (concurrency, kind)
            for concurrency in (1, 8)
            for kind in ("table", "view", "index")
        )
        for offset, boundary in ((0, "before_block"), (10, "after_block"))
    ]


@pytest.mark.parametrize("position", range(4))
@pytest.mark.parametrize("value", [float("nan"), float("inf"), -float("inf")])
def test_clock_bounds_reject_nonfinite(position, value):
    values = [10.0, 11.0, 1.0, 14.0]
    values[position] = value
    with pytest.raises(ValueError, match="nonfinite"):
        offset_bounds(*values)


def test_clock_bounds_sign_and_backwards_validation():
    assert offset_bounds(10, 11, 1, 14) == pytest.approx((2.999, 4.001))
    assert offset_bounds(10, 11, 1, 7) == pytest.approx((-4.001, -2.999))
    for values in ((11, 10, 1, 14), (10, 11, -1, 14)):
        with pytest.raises(ValueError, match="backward"):
            offset_bounds(*values)


def test_clock_bounds_reject_forward_step_and_cover_millisecond_resolution():
    with pytest.raises(ValueError, match="clock step"):
        offset_bounds(10, 12, 1, 14)
    lower, upper = offset_bounds(10.0009, 10.001, 0.0001, 12.000)
    assert lower <= 2 <= upper


class ClockConnection:
    def __init__(self, rows=None, status=TransactionStatus.IDLE, leave_open=False):
        self.info = Mock(transaction_status=status)
        self.autocommit = False
        self.rows = rows
        self.leave_open = leave_open
        self.queries = []
        self.closed = False

    def execute(self, query):
        assert self.autocommit
        assert self.info.transaction_status == TransactionStatus.IDLE
        self.queries.append(query)
        if self.leave_open:
            self.info.transaction_status = TransactionStatus.INTRANS
        cursor = Mock(
            fetchall=Mock(
                return_value=(
                    self.rows if self.rows is not None else [(str(time.time()),)]
                )
            )
        )
        return MagicMock(__enter__=Mock(return_value=cursor))

    def close(self):
        self.closed = True


def test_clock_sampling_uses_dedicated_autocommit_and_flushes():
    connections = []
    output = io.StringIO()
    output.flush = Mock()

    def connect():
        conn = ClockConnection()
        connections.append(conn)
        return cast(psycopg.Connection, conn)

    for boundary in ("before_block", "after_block"):
        calibrate_clock(
            connect,
            output,
            padding="views",
            catalog_objects=60,
            boundary=boundary,
            kind="view",
            concurrency=8,
        )
    records = [json.loads(line) for line in output.getvalue().splitlines()]
    assert len(connections) == 2
    assert all(c.closed and c.queries == [CLOCK_QUERY] * 3 for c in connections)
    assert [r["sample"] for r in records] == [0, 1, 2] * 2
    assert output.flush.call_count == 6
    for r in records:
        assert r["status"] == "ok"
        assert (
            r["client_start_unix"] <= r["server_epoch_seconds"] <= r["client_end_unix"]
        )
        assert r["offset_lower_seconds"] <= 0 <= r["offset_upper_seconds"]
        assert r["elapsed_seconds"] >= 0


@pytest.mark.parametrize(
    "rows",
    [
        [],
        [("bad-secret",)],
        [(None,)],
        [(1,)],
        [("1", "2")],
        [("1",), ("2",)],
        [("nan",)],
        [("inf",)],
    ],
)
def test_clock_malformed_response_fails_without_payload(rows):
    conn = ClockConnection(rows=rows)
    output = io.StringIO()
    with pytest.raises(ValueError):
        calibrate_clock(
            lambda: cast(psycopg.Connection, conn),
            output,
            padding="views",
            catalog_objects=60,
            boundary="before_idle",
        )
    record = json.loads(output.getvalue())
    assert record["status"] == "error"
    assert record["sample"] == 0
    assert "bad-secret" not in output.getvalue()
    assert conn.closed
    assert len(conn.queries) == 1


@pytest.mark.parametrize(
    "initial,leave_open",
    [(TransactionStatus.INTRANS, False), (TransactionStatus.IDLE, True)],
)
def test_clock_rejects_nonfresh_transactions(initial, leave_open):
    conn = ClockConnection(status=initial, leave_open=leave_open)
    output = io.StringIO()
    with pytest.raises(ValueError):
        calibrate_clock(
            lambda: cast(psycopg.Connection, conn),
            output,
            padding="views",
            catalog_objects=60,
            boundary="before_idle",
        )
    assert conn.closed
    assert len(conn.queries) == int(leave_open)
    assert json.loads(output.getvalue())["status"] == "error"


@pytest.mark.parametrize("failure", ["calibration", "ddl", "upload"])
def test_clock_artifact_survives_failure(harness, monkeypatch, tmp_path, failure):
    scenario = harness["DdlCatalogScalingScenario"]("views", [1], 20, 1)
    scenario.record_configuration = Mock()
    runner = Mock(scale=60)
    runner.run_query.side_effect = [[("view", 60)], [(0,)]]
    runner.target.new_connection.side_effect = lambda: ClockConnection(
        rows=[] if failure == "calibration" else None
    )
    namespace = scenario.run.__func__.__globals__
    driver = Mock()
    driver.run.side_effect = RuntimeError("DDL failure")
    monkeypatch.setitem(namespace, "DdlMeasurement", Mock(return_value=driver))
    monkeypatch.setattr(namespace["time"], "sleep", lambda _: None)
    monkeypatch.setattr(namespace["buildkite"], "is_in_buildkite", lambda: True)
    uploads = []

    def upload(path, **kwargs):
        uploads.append(path)
        assert (tmp_path / path).exists()
        if failure == "upload" and len(uploads) == 1:
            raise RuntimeError("upload failure")

    monkeypatch.setattr(namespace["buildkite"], "upload_artifact", upload)
    monkeypatch.chdir(tmp_path)
    directory = tmp_path / "test/cluster-spec-sheet"
    directory.mkdir(parents=True)
    with pytest.raises((ValueError, RuntimeError)):
        scenario.run(runner)
    assert uploads == [
        "test/cluster-spec-sheet/ddl-views-60.jsonl",
        "test/cluster-spec-sheet/ddl-clock-sync-views-60.jsonl",
    ]
    clock_records = [
        json.loads(line)
        for line in (directory / "ddl-clock-sync-views-60.jsonl")
        .read_text()
        .splitlines()
    ]
    if failure == "calibration":
        assert clock_records[-1]["status"] == "error"
        driver.run.assert_not_called()
    else:
        assert [r["boundary"] for r in clock_records] == ["before_idle"] * 3 + [
            "before_block"
        ] * 3 + ["after_block"] * 3
        driver.close.assert_called_once()
    ddl_records = [
        json.loads(line)
        for line in (directory / "ddl-views-60.jsonl").read_text().splitlines()
    ]
    assert not any("offset_lower_seconds" in r for r in ddl_records)


@pytest.mark.parametrize("fail_at", [0, 2])
def test_clock_connection_errors_preserve_partial_artifact(fail_at):
    conn = ClockConnection()
    execute = conn.execute
    attempts = 0

    def execute_with_failure(query):
        nonlocal attempts
        attempts += 1
        if attempts == fail_at:
            raise psycopg.OperationalError("private connection details")
        return execute(query)

    conn.execute = execute_with_failure

    def connect():
        if fail_at == 0:
            raise psycopg.OperationalError("private connection details")
        return cast(psycopg.Connection, conn)

    output = io.StringIO()
    with pytest.raises(psycopg.OperationalError):
        calibrate_clock(
            connect, output, padding="views", catalog_objects=60, boundary="before_idle"
        )
    records = [json.loads(line) for line in output.getvalue().splitlines()]
    assert [r["status"] for r in records] == (["ok", "error"] if fail_at else ["error"])
    assert records[-1]["sample"] == (1 if fail_at else 0)
    assert "private" not in output.getvalue()
    assert conn.closed == bool(fail_at)
