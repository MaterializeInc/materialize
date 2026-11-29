# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

import json
import re
from contextlib import contextmanager
from unittest.mock import MagicMock, patch

import pytest

from materialize.cluster_spec_sheet_trace import (
    FILTERS,
    _pod_forward,
    diagnostic_filters,
    internal_sql,
    kubernetes_trace_ports,
    retrieve_traces,
    set_filter,
)


@pytest.mark.parametrize("failure", [None, "forward", "identity"])
def test_owned_forwards_close_on_partial_setup_and_identity_change(tmp_path, failure):
    def pods(container):
        return MagicMock(
            stdout=json.dumps(
                {
                    "items": [
                        {
                            "metadata": {"name": container, "uid": container + "-uid"},
                            "spec": {
                                "containers": [
                                    {"name": container, "image": "test-image"}
                                ]
                            },
                            "status": {
                                "conditions": [{"type": "Ready", "status": "True"}]
                            },
                        }
                    ]
                }
            )
        )

    opened, closed = [], []

    @contextmanager
    def forward(base, namespace, pod, port, log):
        if failure == "forward" and pod == "tempo":
            raise RuntimeError("forward failed")
        opened.append(pod)
        try:
            yield port + 10000
        finally:
            closed.append(pod)

    with (
        patch("subprocess.run") as run,
        patch("materialize.cluster_spec_sheet_trace._pod_forward", forward),
    ):
        run.side_effect = [
            pods("environmentd"),
            pods("tempo"),
            MagicMock(
                stdout="changed" if failure == "identity" else "environmentd-uid"
            ),
            MagicMock(stdout="tempo-uid"),
        ]

        def enter():
            with kubernetes_trace_ports(
                "test-context", "runtime", "collector", tmp_path
            ) as ports:
                assert ports == (16878, 13200)

        if failure:
            with pytest.raises(RuntimeError):
                enter()
        else:
            enter()
    assert closed == list(reversed(opened))
    assert (
        json.loads((tmp_path / "pods.json").read_text())["pods"][0]["uid"]
        == "environmentd-uid"
    )


def test_forward_uses_ephemeral_loopback_port_and_closes_on_body_failure(tmp_path):
    process = MagicMock()
    process.poll.return_value = None

    def start(command, **kwargs):
        assert command[-2:] == ["pod/runtime-pod", "0:6878"]
        assert "--address=127.0.0.1" in command
        kwargs["stdout"].write("Forwarding from 127.0.0.1:12345 -> 6878\n")
        kwargs["stdout"].flush()
        return process

    with (
        patch("subprocess.Popen", side_effect=start),
        pytest.raises(ValueError, match="probe"),
    ):
        with _pod_forward(
            ["kubectl"], "runtime", "runtime-pod", 6878, tmp_path / "forward.log"
        ) as port:
            assert port == 12345
            raise ValueError("probe failed")
    process.terminate.assert_called_once()
    process.wait.assert_called_once_with(timeout=5)


def test_trace_retrieval_retries_not_found_and_saves_raw_response(tmp_path):
    trace_id = "a" * 32
    missing = MagicMock(status_code=404)
    found = MagicMock(status_code=200, content=b'{"batches":[{"spans":[]}]}')
    found.json.return_value = {"batches": [{}]}
    events = []
    with patch("requests.Session") as factory, patch("time.sleep"):
        session = factory.return_value.__enter__.return_value
        session.get.side_effect = [missing, found]
        retrieve_traces(12345, {trace_id}, tmp_path, events.append)
    assert (tmp_path / f"{trace_id}.json").read_bytes() == found.content
    assert events == [{"event": "trace_retrieved", "trace_id": trace_id}]
    assert session.get.call_count == 2


def test_trace_retrieval_has_a_shared_deadline(tmp_path):
    trace_id = "b" * 32
    events = []
    with patch("time.monotonic", side_effect=[0, 61]):
        with pytest.raises(RuntimeError, match="not retrieved"):
            retrieve_traces(12345, {trace_id}, tmp_path, events.append)
    assert events == [{"event": "traces_missing", "trace_ids": [trace_id]}]


@pytest.mark.parametrize(
    "body, expected",
    [
        ({"results": [{"rows": [["mz_system"]]}]}, [["mz_system"]]),
        ({"results": [{"ok": "ALTER SYSTEM"}]}, []),
        ({"results": [{"error": {"message": "permission denied"}}]}, None),
        ({"results": []}, None),
        ({"results": [{"ok": "ONE"}, {"ok": "TWO"}]}, None),
        ({"results": [{}]}, None),
    ],
)
def test_internal_sql_checks_sql_errors_even_on_http_success(body, expected):
    session = MagicMock()
    response = session.post.return_value
    response.status_code = 200
    response.json.return_value = body
    with patch("requests.Session") as factory:
        factory.return_value.__enter__.return_value = session
        if expected is None:
            with pytest.raises(RuntimeError):
                internal_sql(12345, "SELECT current_user")
        else:
            assert internal_sql(12345, "SELECT current_user") == expected
    assert session.trust_env is False
    session.post.assert_called_once_with(
        "http://127.0.0.1:12345/api/sql",
        headers={"x-materialize-user": "mz_system"},
        json={"queries": [{"query": "SELECT current_user"}]},
        timeout=30,
        allow_redirects=False,
    )


class Filters:
    def __init__(self, overrides):
        self.defaults = {"opentelemetry_filter": "off", "log_filter": "info"}
        self.overrides = dict(overrides)
        self.calls = []
        self.fail_after_write = None

    def query(self, sql):
        self.calls.append(sql)
        if sql.startswith("SHOW "):
            name = sql.removeprefix("SHOW ")
            return [[self.overrides.get(name, self.defaults[name])]]
        if sql.startswith("SELECT "):
            return list(self.overrides.items())
        if sql.startswith("ALTER SYSTEM RESET "):
            self.overrides.pop(sql.removeprefix("ALTER SYSTEM RESET "), None)
        else:
            match = re.fullmatch(r"ALTER SYSTEM SET (\w+) = '(.*)'", sql)
            assert match is not None
            self.overrides[match[1]] = match[2].replace("''", "'")
        if self.fail_after_write == sql:
            self.fail_after_write = None
            raise RuntimeError("write response lost")
        return []


@pytest.mark.parametrize("overrides", [{}, {"log_filter": "info"}, dict(FILTERS)])
@pytest.mark.parametrize("failure", [None, "probe", "enable", "cancel"])
def test_filters_restore_override_presence_after_success_or_failure(overrides, failure):
    state = Filters(overrides)
    events = []
    if failure == "enable":
        state.fail_after_write = set_filter("log_filter", FILTERS["log_filter"])

    def emit(event):
        if event["event"] == "trace_filters_saved":
            assert not any(sql.startswith("ALTER") for sql in state.calls)
        events.append(event)

    def run():
        with diagnostic_filters(state.query, emit):
            assert state.overrides == FILTERS
            if failure == "probe":
                raise ValueError("probe failed")
            if failure == "cancel":
                raise KeyboardInterrupt("diagnostic interrupted")

    if failure:
        expected = {
            "probe": ValueError,
            "enable": RuntimeError,
            "cancel": KeyboardInterrupt,
        }[failure]
        with pytest.raises(expected):
            run()
    else:
        run()
    assert state.overrides == overrides
    assert events[-1]["event"] == "trace_filters_restored"
    assert events[-1]["overrides"] == overrides


def test_restore_failure_does_not_hide_probe_failure_or_skip_other_filters():
    state = Filters({})
    with pytest.raises(ExceptionGroup) as caught:
        with diagnostic_filters(state.query, lambda _: None):
            state.fail_after_write = "ALTER SYSTEM RESET opentelemetry_filter"
            raise ValueError("probe failed")
    assert any(isinstance(error, ValueError) for error in caught.value.exceptions)
    assert any(str(error) == "write response lost" for error in caught.value.exceptions)
    assert "ALTER SYSTEM RESET log_filter" in state.calls
    assert state.overrides == {}


def test_default_drift_is_reported_without_installing_a_masking_override():
    state = Filters({})
    with pytest.raises(RuntimeError, match="drifted"):
        with diagnostic_filters(state.query, lambda _: None):
            state.defaults["log_filter"] = "warn"
    assert state.overrides == {}


def test_filter_literal_quoting():
    assert set_filter("log_filter", "a'b") == "ALTER SYSTEM SET log_filter = 'a''b'"
    with pytest.raises(ValueError):
        set_filter("unrelated_parameter", "off")
