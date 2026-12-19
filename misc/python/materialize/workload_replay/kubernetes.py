# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Run workload replay against a temporary operator-managed deployment."""

import io
import json
import re
import subprocess
import tarfile
import time
from collections.abc import Callable
from itertools import count
from pathlib import Path
from threading import Event
from typing import Any

from materialize import MZ_ROOT
from materialize.util import PropagatingThread
from materialize.workload_replay import qualification as q
from materialize.workload_replay.config import captured_replica_sizes
from materialize.workload_replay.util import get_paths, load_workload

NAMESPACE = "materialize-environment"
KUBECTL = ["kubectl", "-n", NAMESPACE]
INSTANCE = "materializes.v1.materialize.cloud/main"


def select_workload(smoke: bool) -> Path:
    """Select by metadata so capture names never become part of CI configuration."""
    selected: Path | None = None
    clusters = queries = 0
    for path in get_paths(["*.yml"]):
        workload = load_workload(path)
        settings = workload.get("settings", {})
        if not settings.get("scale_data", True) or not workload["queries"]:
            continue
        if smoke:
            if selected and len(workload["clusters"]) >= clusters:
                continue
        elif not settings.get("large"):
            continue
        elif selected:
            raise ValueError("Expected a single large scalable workload")
        selected = path
        clusters, queries = len(workload["clusters"]), len(workload["queries"])
    if not selected:
        raise ValueError("No matching workload")
    print(f"Selected {clusters} clusters and {queries} recorded queries")
    return selected


def operator_cluster_sql(sql: str) -> str:
    """Map captured replicas to operator sizes that fit the replay node pool."""

    def size(match: re.Match[str]) -> str:
        cpu = float(captured_replica_sizes[match[1]]["cpu_limit"])
        # Share the scratch quota between generations. Keep small replicas
        # intact and leave room for system pods on the largest 32-vCPU node.
        target = min(cpu, max(4, cpu / 2), 24)
        cc = next(
            n for n in (25, 50, 100, 200, 300, 400, 600, 800, 1200) if n >= target * 50
        )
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


def _send_client(path: Path, **options: Any) -> None:
    # Send only the selected input and Python sources. In particular, keep the
    # credentials used to fetch the private repository outside the cluster.
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz", compresslevel=1) as archive:
        root = MZ_ROOT / "misc" / "python"
        sources = subprocess.check_output(
            ["git", "ls-files", "-z", "--", "materialize/*.py"], cwd=root
        ).decode()
        for source in sources.rstrip("\0").split("\0"):
            archive.add(root / source, arcname=source)
        name = "capture.zst" if path.suffix == ".zst" else "capture"
        archive.add(path, arcname=name)
        data = json.dumps(dict(capture=name, **options)).encode()
        info = tarfile.TarInfo("input.json")
        info.size = len(data)
        archive.addfile(info, io.BytesIO(data))
    subprocess.run(
        [
            *KUBECTL,
            "exec",
            "-i",
            "replay",
            "--",
            "sh",
            "-ec",
            "tar xzf - && touch start",
        ],
        input=buffer.getvalue(),
        check=True,
        timeout=300,
    )


def _check_setup_pods() -> None:
    # A replica in a restart loop may never finish hydrating.
    for pod in _get("pods")["items"]:
        for container in pod["status"].get("containerStatuses", []):
            for state in ("state", "lastState"):
                exit_status = container.get(state, {}).get("terminated", {})
                if exit_status.get("reason") == "OOMKilled":
                    raise AssertionError(
                        f"{pod['metadata']['name']}/{container['name']} OOMKilled during setup"
                    )


def _exchange(seq: int, reply: Any) -> tuple[str, Any]:
    # Only repeat the transfer for the current barrier if the API stream drops.
    # Limit each wait to a minute so disconnects hours apart during setup
    # don't exhaust a single retry budget.
    script = """
        if test "$1" -gt 0 && ! test -f "response-$(($1-1))"; then
            printf '%s' "$2" > response-$$.tmp
            mv response-$$.tmp "response-$(($1-1))"
        fi
        for i in $(seq 1 300); do
            if test -f "request-$1"; then exec cat "request-$1"; fi
            sleep 0.2
        done
    """
    failures = 0
    while True:
        result = subprocess.run(
            [
                *KUBECTL,
                "exec",
                "replay",
                "--",
                "sh",
                "-ec",
                script,
                "--",
                str(seq),
                json.dumps(reply),
            ],
            capture_output=True,
        )
        if result.returncode == 0:
            if seq == 0:
                _check_setup_pods()
            if not result.stdout:
                failures = 0
                continue
            action, payload = json.loads(result.stdout)
            return action, payload
        # A normal client exit also kills any outstanding exec. Only the
        # main container's exit status tells us whether replay succeeded.
        status = _get("pod", "replay")["status"]
        if status["phase"] == "Succeeded":
            return "finished", None
        failures += 1
        if status["phase"] != "Running" or failures >= 4:
            raise RuntimeError(
                f"Replay client failed: {status.get('containerStatuses')}, {result.stderr!r}"
            )
        time.sleep(2)


def _client_logs(stop: Event) -> None:
    # EKS can close a long-lived log stream with HTTP/2 GOAWAY. Resume from
    # the last container timestamp, even if the CI agent's clock differs.
    cursor = ""
    while True:
        final = stop.is_set()
        cmd = [*KUBECTL, "logs", "replay", "--timestamps", "--request-timeout=30s"]
        if cursor:
            cmd.append(f"--since-time={cursor}")
        result = subprocess.run(cmd, stdout=subprocess.PIPE, text=True)
        if result.returncode == 0:
            # --since-time can repeat the entire last second. Compare UTC
            # timestamps at nanosecond precision, including whole seconds.
            previous = cursor.removesuffix("Z")
            for line in result.stdout.splitlines():
                timestamp, _, message = line.partition(" ")
                if timestamp.removesuffix("Z") > previous:
                    print(message, flush=True)
                    cursor = timestamp
        if final:
            return
        stop.wait(30)


def _pod_ip(pod: str) -> str:
    _ready(pod)
    return _get("pod", pod)["status"]["podIP"]


def qualify(
    workload: Path,
    previous: str,
    tag: str,
    request_upgrade: Callable[[str], None],
    scale: float,
    runtime: int,
    factor_initial_data: float,
    seed: str = "1",
) -> None:
    for pod in ("kafka", "postgres", "replay"):
        _ready(pod)
    old = _environmentd(previous)
    _send_client(
        workload,
        ip=_pod_ip(old),
        scale=scale,
        runtime=runtime,
        factor=factor_initial_data,
        seed=seed,
    )
    stop = Event()
    logs = PropagatingThread(target=_client_logs, args=(stop,), name="replay-logs")
    logs.start()
    try:
        _drive_upgrade(old, tag, request_upgrade)
    finally:
        stop.set()
        logs.join()


def _drive_upgrade(old: str, tag: str, request_upgrade: Callable[[str], None]) -> None:
    seq = count()

    def expect(expected: str, reply: Any = None) -> None:
        action, _ = _exchange(next(seq), reply)
        assert action == expected, f"Expected {expected}, got {action}"

    expect("restart")
    with q.timed("Restart", q.BOOT_SECONDS):
        _restart(old)
        expect("upgrade", _pod_ip(old))
    with q.timed("Catch-up", q.CATCHUP_SECONDS):
        request_upgrade(tag)
        status = _wait_for("ReadyToPromote", q.CATCHUP_SECONDS)
        candidate = _environmentd(tag)
    expect("promote", _pod_ip(candidate))
    with q.timed("Promotion", q.PROMOTION_SECONDS):
        patch = {"spec": {"forcePromote": status["requestedRolloutHash"]}}
        subprocess.run(
            [*KUBECTL, "patch", INSTANCE, "--type=merge", "-p", json.dumps(patch)],
            check=True,
        )
        promoted = _wait_for("Applied", q.PROMOTION_SECONDS)
        assert promoted["activeGeneration"] > status["activeGeneration"]
        assert _environmentd(tag) == candidate
        expect("ready", _pod_ip(candidate))
    read = _memory_reader(candidate, promoted["activeGeneration"])
    reply = None
    while True:
        action, replicas = _exchange(next(seq), reply)
        if action == "finished":
            return
        assert action == "rss", action
        reply = read(replicas)
