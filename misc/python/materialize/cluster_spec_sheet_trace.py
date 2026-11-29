# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Scoped runtime tracing for isolated staging read diagnostics."""

import json
import re
import subprocess
import time
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path

import requests

FILTERS = {
    "opentelemetry_filter": "debug",
    "log_filter": "info,mz_compute_client::controller::instance=debug",
}


@contextmanager
def kubernetes_trace_ports(
    context: str, namespace: str, collector_namespace: str, directory: Path
) -> Iterator[tuple[int, int]]:
    """Own pod-pinned private forwards for an already initialized runtime."""
    directory.mkdir(parents=True, exist_ok=True)
    base = ["kubectl", "--context", context]
    selected = []
    for ns, container in [(namespace, "environmentd"), (collector_namespace, "tempo")]:
        result = subprocess.run(
            [*base, "--request-timeout=20s", "-n", ns, "get", "pods", "-o", "json"],
            capture_output=True,
            text=True,
            check=True,
            timeout=30,
        )
        pods = [
            pod
            for pod in json.loads(result.stdout)["items"]
            if not pod["metadata"].get("deletionTimestamp")
            and any(c["name"] == container for c in pod["spec"]["containers"])
            and any(
                c["type"] == "Ready" and c["status"] == "True"
                for c in pod.get("status", {}).get("conditions", [])
            )
        ]
        if len(pods) != 1:
            raise RuntimeError(f"expected exactly one ready {container} pod")
        pod = pods[0]
        selected.append(
            {
                "namespace": ns,
                "name": pod["metadata"]["name"],
                "uid": pod["metadata"]["uid"],
                "containers": [
                    {"name": c["name"], "image": c["image"]}
                    for c in pod["spec"]["containers"]
                ],
            }
        )
    (directory / "pods.json").write_text(
        json.dumps({"context": context, "pods": selected})
    )
    with ExitStack() as stack:
        ports = [
            stack.enter_context(
                _pod_forward(
                    base, pod["namespace"], pod["name"], port, directory / f"{port}.log"
                )
            )
            for pod, port in zip(selected, (6878, 3200))
        ]
        for pod in selected:
            current = subprocess.run(
                [
                    *base,
                    "--request-timeout=20s",
                    "-n",
                    pod["namespace"],
                    "get",
                    "pod",
                    pod["name"],
                    "-o",
                    "jsonpath={.metadata.uid}",
                ],
                capture_output=True,
                text=True,
                check=True,
                timeout=30,
            )
            if current.stdout != pod["uid"]:
                raise RuntimeError(
                    "diagnostic pod changed while establishing its forward"
                )
        yield ports[0], ports[1]


@contextmanager
def _pod_forward(
    base: list[str], namespace: str, pod: str, port: int, log: Path
) -> Iterator[int]:
    with log.open("w") as output:
        process = subprocess.Popen(
            [
                *base,
                "-n",
                namespace,
                "port-forward",
                "--address=127.0.0.1",
                f"pod/{pod}",
                f"0:{port}",
            ],
            stdout=output,
            stderr=subprocess.STDOUT,
        )
        try:
            deadline = time.monotonic() + 30
            while True:
                if process.poll() is not None:
                    raise RuntimeError(f"private port-forward exited; see {log}")
                match = re.search(
                    r"Forwarding from 127\.0\.0\.1:(\d+) -> " + str(port),
                    log.read_text(),
                )
                if match:
                    break
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"private port-forward did not bind; see {log}")
                time.sleep(0.05)
            yield int(match[1])
        finally:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


def internal_sql(port: int, sql: str) -> list:
    """Execute one statement through a caller-owned private SQL port-forward.

    The caller must verify the forwarded pod belongs to the diagnostic runtime.
    Writes are not retried when their outcome is uncertain.
    """
    if not 0 < port < 65536:
        raise ValueError("invalid internal SQL port")
    with requests.Session() as session:
        session.trust_env = False
        response = session.post(
            f"http://127.0.0.1:{port}/api/sql",
            headers={"x-materialize-user": "mz_system"},
            json={"queries": [{"query": sql}]},
            timeout=30,
            allow_redirects=False,
        )
        response.raise_for_status()
        if response.status_code != 200:
            raise RuntimeError(f"unexpected internal SQL HTTP {response.status_code}")
        results = response.json().get("results")
        if not isinstance(results, list) or len(results) != 1:
            raise RuntimeError("expected one internal SQL result")
        result = results[0]
        if "error" in result:
            raise RuntimeError(f"internal SQL failed: {result['error']}")
        if isinstance(result.get("rows"), list):
            return result["rows"]
        if isinstance(result.get("ok"), str):
            return []
        raise RuntimeError("unrecognized internal SQL result")


def retrieve_traces(
    port: int, trace_ids: set[str], directory: Path, emit: Callable
) -> None:
    """Save available Tempo responses within a shared 60-second retry budget.

    Retrieval does not establish that every remote span has reached Tempo.
    """
    if not 0 < port < 65536 or any(
        re.fullmatch(r"[0-9a-f]{32}", trace_id) is None for trace_id in trace_ids
    ):
        raise ValueError("invalid trace retrieval address")
    directory.mkdir(parents=True, exist_ok=True)
    pending = set(trace_ids)
    deadline = time.monotonic() + 60
    with requests.Session() as session:
        session.trust_env = False
        while pending and time.monotonic() < deadline:
            for trace_id in sorted(pending):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                response = session.get(
                    f"http://127.0.0.1:{port}/api/traces/{trace_id}",
                    timeout=min(5, remaining),
                    allow_redirects=False,
                )
                if response.status_code == 404:
                    continue
                response.raise_for_status()
                if response.status_code != 200:
                    raise RuntimeError(f"unexpected Tempo HTTP {response.status_code}")
                if not response.json().get("batches"):
                    continue
                (directory / f"{trace_id}.json").write_bytes(response.content)
                emit({"event": "trace_retrieved", "trace_id": trace_id})
                pending.remove(trace_id)
            if pending:
                time.sleep(min(0.25, max(0, deadline - time.monotonic())))
    if pending:
        emit({"event": "traces_missing", "trace_ids": sorted(pending)})
        raise RuntimeError(f"{len(pending)} diagnostic traces were not retrieved")


def filter_snapshot(query: Callable[[str], list]) -> dict:
    effective = {}
    for name in FILTERS:
        rows = query(f"SHOW {name}")
        if len(rows) != 1 or len(rows[0]) != 1 or not isinstance(rows[0][0], str):
            raise RuntimeError(f"invalid effective filter response for {name}")
        effective[name] = rows[0][0]
    overrides = dict(
        query(
            "SELECT name, value FROM mz_internal.mz_overridden_system_parameters "
            "WHERE name IN ('opentelemetry_filter', 'log_filter') ORDER BY name"
        )
    )
    if not overrides.keys() <= FILTERS.keys():
        raise RuntimeError("unexpected trace-filter override")
    return {"effective": effective, "overrides": overrides}


def set_filter(name: str, value: str) -> str:
    if name not in FILTERS:
        raise ValueError("not a diagnostic tracing parameter")
    return f"ALTER SYSTEM SET {name} = '" + value.replace("'", "''") + "'"


@contextmanager
def diagnostic_filters(
    query: Callable[[str], list], emit: Callable[[dict], None]
) -> Iterator[None]:
    """Enable tracing and restore both override presence and effective values.

    The caller must persist emitted records before returning from `emit`, and
    drain diagnostic requests before leaving the context. No other writer may
    change these overrides during the diagnostic. The query callback
    must raise for SQL errors as well as transport errors.
    """
    saved = filter_snapshot(query)
    emit({"event": "trace_filters_saved", **saved})
    errors: list[BaseException] = []
    try:
        for name, value in FILTERS.items():
            query(set_filter(name, value))
        active = filter_snapshot(query)
        if active["effective"] != FILTERS:
            raise RuntimeError("diagnostic tracing filters did not take effect")
        emit({"event": "trace_filters_enabled", **active})
        yield
    except BaseException as error:
        errors.append(error)
    finally:
        # SETting an old effective default would leave a new durable override.
        for name in FILTERS:
            try:
                if name in saved["overrides"]:
                    query(set_filter(name, saved["overrides"][name]))
                else:
                    query(f"ALTER SYSTEM RESET {name}")
            except BaseException as error:
                errors.append(error)
        try:
            restored = filter_snapshot(query)
            if restored != saved:
                raise RuntimeError("trace-filter restoration or defaults drifted")
            emit({"event": "trace_filters_restored", **restored})
        except BaseException as error:
            errors.append(error)
    if len(errors) == 1:
        raise errors[0]
    if errors:
        raise BaseExceptionGroup("diagnostic and filter cleanup failures", errors)
