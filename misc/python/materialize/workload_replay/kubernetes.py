# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Run workload replay against a temporary operator-managed deployment."""

import json
import re
import subprocess
import time
from collections.abc import Callable, Generator
from contextlib import ExitStack, contextmanager
from threading import Thread
from typing import Any

from materialize.mzcompose.composition import Composition
from materialize.workload_replay import qualification as q
from materialize.workload_replay.config import captured_replica_sizes
from materialize.workload_replay.util import get_paths, load_workload

NAMESPACE = "materialize-environment"
KUBECTL = ["kubectl", "-n", NAMESPACE]
INSTANCE = "materializes.v1.materialize.cloud/main"


def select_workload(smoke: bool) -> dict[str, Any]:
    """Select by metadata so capture names never become part of CI configuration."""
    selected = None
    for path in get_paths(["*.yml"]):
        workload = load_workload(path)
        settings = workload.get("settings", {})
        if not settings.get("scale_data", True) or not workload["queries"]:
            continue
        if smoke:
            if selected and len(workload["clusters"]) >= len(selected["clusters"]):
                continue
        elif not settings.get("large"):
            continue
        elif selected:
            raise ValueError("Expected a single large scalable workload")
        selected = workload
    if not selected:
        raise ValueError("No matching workload")
    print(
        f"Selected {len(selected['clusters'])} clusters and {len(selected['queries'])} recorded queries"
    )
    for cluster in selected["clusters"].values():
        cluster["create_sql"] = operator_cluster_sql(cluster["create_sql"])
    return selected


def operator_cluster_sql(sql: str) -> str:
    """Map captured sizes to the operator sizes that fit a single worker node."""

    def size(match: re.Match[str]) -> str:
        cpu = float(captured_replica_sizes[match[1]]["cpu_limit"])
        cc = next(n for n in (25, 50, 100, 200) if n >= min(cpu * 50, 200))
        return f"SIZE = '{cc}cc'"

    result, count = re.subn(r"\bSIZE\s*=?\s*'([^']+)'", size, sql)
    assert count == 1, "Expected a managed cluster with a single replica size"
    return result


def _get(*args: str) -> dict[str, Any]:
    return json.loads(
        subprocess.check_output([*KUBECTL, "get", *args, "-o", "json"], timeout=45)
    )


def _wait_for(reason: str, timeout: int) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while True:
        instance = _get(INSTANCE)
        status = instance["status"]
        for condition in status.get("conditions", []):
            if (
                condition["type"] == "UpToDate"
                and condition.get("observedGeneration")
                == instance["metadata"]["generation"]
            ):
                if condition["reason"] == reason:
                    return status
                if condition["status"] == "False":
                    raise RuntimeError(condition)
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Waiting for {reason}: {status.get('conditions')}")
        time.sleep(2)


@contextmanager
def _forward(pod: str, *ports: int) -> Generator[dict[int, int]]:
    # Bind through kubectl itself. A listener left by another run must never
    # receive the destructive catalog setup statements.
    with subprocess.Popen(
        [
            *KUBECTL,
            "port-forward",
            "--address=127.0.0.1",
            f"pod/{pod}",
            *("19092:19092" if port == 19092 else f":{port}" for port in ports),
        ],
        stdout=subprocess.PIPE,
        text=True,
    ) as process:
        try:
            assert process.stdout
            forwarded = {}
            for port in ports:
                line = process.stdout.readline()
                match = re.fullmatch(
                    r"Forwarding from 127\.0\.0\.1:(\d+) -> (\d+)\n", line
                )
                if not match:
                    raise RuntimeError(f"Failed to forward {pod}: {line}")
                forwarded[int(match[2])] = int(match[1])
            assert set(forwarded) == set(ports)

            # kubectl logs each connection to stdout. Drain it throughout replay
            # or a full pipe stalls the next SQL or Kafka connection.
            def discard_output() -> None:
                assert process.stdout
                for _ in process.stdout:
                    pass

            drain = Thread(target=discard_output, daemon=True)
            drain.start()
            yield forwarded
        finally:
            process.terminate()


class ForwardedPorts(Composition):
    """Use the composition SQL helpers with pod-local endpoints."""

    def __init__(self, ports: dict[int, int]):
        self.conns = {}
        self.ports = ports

    def port(self, service: str, private_port: int | str) -> int:
        return self.ports[int(private_port)]

    def default_port(self, service: str) -> int:
        return self.ports[
            {
                "postgres": 5432,
                "kafka": 19092,
                "schema-registry": 8081,
            }[service]
        ]


def _environmentd(tag: str) -> str:
    pods = _get("pods", "-l", "app=environmentd")["items"]
    names = [
        pod["metadata"]["name"]
        for pod in pods
        if not pod["metadata"].get("deletionTimestamp")
        and any(c["image"].endswith(":" + tag) for c in pod["spec"]["containers"])
    ]
    assert len(names) == 1, f"Expected one environmentd running {tag}, found {names}"
    return names[0]


@contextmanager
def _connect(pod: str, ports: dict[int, int]) -> Generator[ForwardedPorts]:
    _ready(pod)
    with _forward(pod, 6877, 6878) as forwarded:
        c = ForwardedPorts(ports | forwarded)
        try:
            with q.catalog_connection(c) as conn:
                print(conn.execute("SELECT mz_version()").fetchone())
            yield c
        finally:
            for connection in c.conns.values():
                connection.close()


def _ready(pod: str) -> None:
    subprocess.run(
        [
            *KUBECTL,
            "wait",
            "--for=condition=Ready",
            f"pod/{pod}",
            f"--timeout={q.BOOT_SECONDS}s",
        ],
        check=True,
    )


def _restart(pod: str) -> None:
    previous = _get("pod", pod)["metadata"]["uid"]
    start = time.monotonic()
    subprocess.run(
        [
            *KUBECTL,
            "delete",
            "pod",
            pod,
            "--grace-period=1",
            f"--timeout={q.BOOT_SECONDS}s",
        ],
        check=True,
    )
    while True:
        if any(
            p["metadata"]["name"] == pod and p["metadata"]["uid"] != previous
            for p in _get("pods", "-l", "app=environmentd")["items"]
        ):
            return
        if time.monotonic() - start > q.BOOT_SECONDS:
            raise TimeoutError("environmentd was not replaced")
        time.sleep(1)


def _memory_reader(pod: str, generation: int) -> q.MemoryReader:
    identities: dict[str, str] = {}

    def read(replicas: dict[str, str]) -> dict[str, float]:
        nodes: set[str] = set()
        names = {pod: "environmentd"}
        for item in _get("pods")["items"]:
            name = item["metadata"]["name"]
            if (
                name != pod
                and f"-gen-{generation}-" not in name
                and name not in ("postgres", "kafka")
            ):
                continue
            uid = item["metadata"]["uid"]
            for container in item["status"].get("containerStatuses", []):
                # Preflight halts environmentd (exit 166) to reboot as leader.
                # Every subsequent restart, including another halt, is a failure.
                last = container.get("lastState", {}).get("terminated", {})
                takeover = name == pod and last.get("exitCode") == 166
                restarts = container["restartCount"]
                assert (
                    restarts == int(takeover) and "terminated" not in container["state"]
                ), f"{name}: restartCount={restarts}, last exit={last.get('exitCode')}"
            assert identities.setdefault(name, uid) == uid, f"Pod {name} was replaced"
            for replica, cluster in replicas.items():
                if f"{replica}-gen-" in name:
                    names[name] = cluster
            if name in names:
                nodes.add(item["spec"]["nodeName"])

        result: dict[str, float] = {}
        for node in nodes:
            summary = json.loads(
                subprocess.check_output(
                    [
                        "kubectl",
                        "get",
                        "--raw",
                        f"/api/v1/nodes/{node}/proxy/stats/summary",
                    ],
                    timeout=45,
                )
            )
            for stats in summary["pods"]:
                ref = stats["podRef"]
                if ref["namespace"] == NAMESPACE and ref["name"] in names:
                    key = names[ref["name"]]
                    result[key] = (
                        result.get(key, 0) + stats["memory"]["rssBytes"] / 2**20
                    )
        return result

    return read


def qualify(
    workload: dict[str, Any],
    previous: str,
    tag: str,
    request_upgrade: Callable[[str], None],
    scale: float,
    runtime: int,
    factor_initial_data: float,
) -> None:
    with ExitStack() as stack:
        _ready("kafka")
        _ready("postgres")
        ports = stack.enter_context(_forward("postgres", 5432))
        ports.update(stack.enter_context(_forward("kafka", 19092)))
        ports.update(stack.enter_context(_forward("kafka", 8081)))
        old = _environmentd(previous)
        with _connect(old, ports) as c:
            catalog = q.prepare_catalog(
                c,
                workload,
                None,
                factor_initial_data,
                scale,
                external=True,
            )
        if scale == 1 and workload.get("settings", {}).get("large"):
            assert catalog.sizes["items"] >= 30_000, catalog.sizes
        with q.timed("Restart", q.BOOT_SECONDS):
            _restart(old)
            leader = stack.enter_context(_connect(old, ports))
        with q.upgrade_churn(leader, "materialized") as promoting:
            with q.timed("Catch-up", q.CATCHUP_SECONDS):
                request_upgrade(tag)
                status = _wait_for("ReadyToPromote", q.CATCHUP_SECONDS)
                candidate = _environmentd(tag)
            q.check_coordinator(leader, "materialized")
            with _forward(candidate, 6878) as metrics:
                q.check_coordinator(ForwardedPorts(metrics), "candidate")
            with q.timed("Promotion", q.PROMOTION_SECONDS):
                promoting.set()
                patch = {"spec": {"forcePromote": status["requestedRolloutHash"]}}
                subprocess.run(
                    [
                        *KUBECTL,
                        "patch",
                        INSTANCE,
                        "--type=merge",
                        "-p",
                        json.dumps(patch),
                    ],
                    check=True,
                )
                promoted = _wait_for("Applied", q.PROMOTION_SECONDS)
                assert promoted["activeGeneration"] > status["activeGeneration"]
                assert _environmentd(tag) == candidate
                current = stack.enter_context(_connect(candidate, ports))
        q.replay_promoted(
            current,
            workload,
            runtime,
            catalog,
            _memory_reader(candidate, promoted["activeGeneration"]),
        )
