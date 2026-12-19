# Copyright Materialize, Inc. and contributors. All rights reserved.  #
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""
Tests the mz command line tool against a real Cloud instance
"""

import argparse
import datetime
import getpass
import hashlib
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import MutableMapping, Sequence
from pathlib import Path
from textwrap import dedent
from typing import IO

import psycopg
import requests
import yaml

from materialize import MZ_ROOT, ci_util, gcp_oidc, spawn, ui
from materialize.docker import is_internal_image_tag
from materialize.mz_version import MzVersion
from materialize.mzcompose.composition import (
    Composition,
    Service,
    WorkflowArgumentParser,
)
from materialize.mzcompose.services.testdrive import Testdrive
from materialize.ui import UIError
from materialize.version_list import get_self_managed_versions

SERVICES = [
    Testdrive(),  # overridden below
]

TD_CMD = [
    "--var=default-replica-size=25cc",
    "--var=default-storage-size=25cc",
    "--var=multi-worker-replica-size=100cc",
]

COMPATIBLE_TESTDRIVE_FILES = [
    "array.td",
    "cancel-subscribe.td",
    "char-varchar-distinct.td",
    "char-varchar-joins.td",
    "char-varchar-multibyte.td",
    "constants.td",
    "coordinator-multiplicities.td",
    "create-views.td",
    "date_func.td",
    "decimal-distinct.td",
    "decimal-join.td",
    "decimal-order.td",
    "decimal-overflow.td",
    "decimal-sum.td",
    "decimal-zero.td",
    "delete-using.td",
    "drop.td",
    "duplicate-table-names.td",
    "fetch-tail-large-diff.td",
    "fetch-tail-limit-timeout.td",
    "fetch-tail-timestamp-zero.td",
    "fetch-timeout.td",
    "float_sum.td",
    "get-started.td",
    "github-11563.td",
    "github-1947.td",
    "github-3281.td",
    "github-5502.td",
    "github-5774.td",
    "github-5873.td",
    "github-5983.td",
    "github-5984.td",
    "github-6335.td",
    "github-6744.td",
    "github-6950.td",
    "github-7171.td",
    "github-7191.td",
    "github-795.td",
    "joins.td",
    "jsonb.td",
    "list.td",
    # Flaky on Azure: https://buildkite.com/materialize/nightly/builds/11906#019661aa-2f41-43e1-b08f-6195c66a7ab9
    # "load-generator-key-value.td",
    "logging.td",
    "map.td",
    "multijoins.td",
    "numeric-sum.td",
    "numeric.td",
    "oid.td",
    "orms.td",
    "pg-catalog.td",
    "runtime-errors.td",
    "search_path.td",
    "self-test.td",
    "string.td",
    "subquery-scalar-errors.td",
    "system-functions.td",
    "test-skip-if.td",
    "tpch.td",
    "type_char_quoted.td",
    "version.td",
    # Hangs on GCP in check-shard-tombstone
    # "webhook.td",
]

# Testdrive files of this composition, which run after the requested files.
# They live in a subdirectory of test/testdrive: testdrive only finds files
# below its working directory, and the testdrive suite's `*.td` glob
# (test/testdrive/mzcompose.py) does not descend into subdirectories.
TERRAFORM_TESTDRIVE_FILES = ["terraform/hedged-blob-gets.td"]


def add_arguments_temporary_test(parser: WorkflowArgumentParser) -> None:
    parser.add_argument(
        "--setup",
        default=True,
        action=argparse.BooleanOptionalAction,
        help="Run setup steps",
    )
    parser.add_argument(
        "--cleanup",
        default=True,
        action=argparse.BooleanOptionalAction,
        help="Destroy the region at the end of the workflow.",
    )
    parser.add_argument(
        "--test",
        default=True,
        action=argparse.BooleanOptionalAction,
        help="Run the actual test part",
    )
    parser.add_argument(
        "--run-testdrive-files",
        default=True,
        action=argparse.BooleanOptionalAction,
        help="Run testdrive files",
    )
    parser.add_argument(
        "--run-mz-debug",
        default=True,
        action=argparse.BooleanOptionalAction,
        help="Run mz-debug",
    )
    parser.add_argument(
        "--orchestratord-override",
        default=True,
        action=argparse.BooleanOptionalAction,
        help="Override orchestratord tag",
    )
    parser.add_argument(
        "--tag",
        type=str,
        help="Custom version tag to use",
    )
    parser.add_argument(
        "files",
        nargs="*",
        default=COMPATIBLE_TESTDRIVE_FILES,
        help="run against the specified files",
    )


def run_ignore_error(
    args: Sequence[Path | str],
    cwd: Path | None = None,
    stdin: None | int | IO[bytes] | bytes = None,
    env: dict[str, str] | None = None,
):
    try:
        spawn.runv(args, cwd=cwd, stdin=stdin, env=env)
    except subprocess.CalledProcessError:
        pass


def run_terraform(
    args: Sequence[Path | str],
    cwd: Path,
    env: dict[str, str] | None = None,
    stderr: IO[bytes] | None = None,
) -> None:
    """Run a terraform command that changes cloud resources, holding back
    SIGTERM and SIGINT until terraform has stopped.

    Terraform stops gracefully on its first interrupt and records in its state
    the resources it was still creating, so that a destroy removes them.
    Without this, the SIGTERM of a cancelled CI job ends this process and with
    it the container, which kills terraform first. An EKS cluster lost that way
    keeps its fixed name and fails every later run on "Cluster already exists".
    """
    print("$", ui.shell_quote(["terraform", *args]), file=sys.stderr)
    # In its own session, neither terraform nor its provider plugins get the
    # SIGTERM that `timeout` in the mzcompose plugin sends to its whole process
    # group. A provider exits on SIGTERM and loses the resource it is creating,
    # and terraform exits at once on a second interrupt, without writing state.
    process = subprocess.Popen(
        ["terraform", *args],
        cwd=cwd,
        env=env,
        stderr=stderr,
        start_new_session=True,
    )
    received: list[int] = []

    def interrupt(signum: int, frame: object) -> None:
        if not received:
            process.send_signal(signal.SIGINT)
        received.append(signum)

    previous = {
        signum: signal.signal(signum, interrupt)
        for signum in (signal.SIGTERM, signal.SIGINT)
        if signal.getsignal(signum) != signal.SIG_IGN
    }
    try:
        returncode = process.wait()
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)
    if received:
        signal.raise_signal(received[0])
    if returncode:
        raise subprocess.CalledProcessError(returncode, process.args)


def testdrive(no_reset: bool, use_https: bool = True) -> Testdrive:
    return Testdrive(
        materialize_url="postgres://materialize@127.0.0.1:6875/materialize",
        materialize_url_internal="postgres://mz_system:materialize@127.0.0.1:6877/materialize",
        materialize_use_https=use_https,
        no_consistency_checks=True,
        set_persist_urls=False,
        network_mode="host",
        volume_workdir="../testdrive:/workdir",
        no_reset=no_reset,
        default_timeout="360s",
        # For full testdrive support we'll need:
        # kafka_url=...
        # schema_registry_url=...
        # aws_endpoint=...
    )


def pass_license_key(env: MutableMapping[str, str]) -> None:
    """Hands the CI license key to the Terraform invocations run with `env`."""
    license_key = os.getenv("MZ_CI_LICENSE_KEY", "")
    if license_key:
        env["TF_VAR_license_key"] = license_key


def get_tag(tag: str | None) -> str:
    return tag or ci_util.dev_docker_tag()


def check_deployable(tag: str) -> None:
    """Fail if the clusters cannot pull the images of `tag`.

    Call this only when about to deploy. A cleanup-only run resolves the
    default tag of the checkout, whatever the setup run deployed, and has to
    reach its destroy.
    """
    # The clusters pull images by their plain names and without credentials.
    if is_internal_image_tag(tag):
        raise UIError(
            f"cannot deploy the private images of {tag}",
            hint="Pass --tag with a released version.",
        )


def get_operator_version() -> str:
    with open(MZ_ROOT / "misc" / "helm-charts" / "operator" / "Chart.yaml") as f:
        content = yaml.load(f, Loader=yaml.Loader)
        return content["version"]


def build_mz_debug_async(env: dict[str, str] | None = None) -> threading.Thread:
    def run():
        spawn.capture(
            [
                "cargo",
                "build",
                "--bin",
                "mz-debug",
            ],
            cwd=MZ_ROOT,
            stderr=subprocess.STDOUT,
            env=env,
        )

    thread = threading.Thread(target=run)
    thread.start()
    return thread


def run_mz_debug(env: dict[str, str] | None = None) -> None:
    print("--- Running mz-debug")
    try:
        instances = spawn.capture(
            [
                "kubectl",
                "get",
                "materializes",
                "-n",
                "materialize-environment",
                "-o",
                "jsonpath={.items[*].metadata.name}",
            ],
            env=env,
        ).split()
        if len(instances) != 1:
            print(
                f"Skipping mz-debug, expected one Materialize instance but found {instances}"
            )
            return
        spawn.capture(
            [
                "cargo",
                "run",
                "--bin",
                "mz-debug",
                "--",
                "self-managed",
                "--k8s-namespace",
                "materialize-environment",
                "--mz-instance-name",
                instances[0],
                "--additional-k8s-namespace",
                "materialize",
            ],
            cwd=MZ_ROOT,
            stderr=subprocess.STDOUT,
            env=env,
        )
    except subprocess.CalledProcessError as e:
        print(f"mz-debug failed: {e}\n{e.output}")
    except Exception as e:
        print(f"mz-debug failed: {e}")


class State:
    path: Path
    port_forward_processes: list[subprocess.Popen[bytes]]
    version: int
    use_https: bool

    def __init__(self, path: Path, endpoint_output: str, use_https: bool = True):
        """`use_https` must match whether the setup sets `issuer_ref`."""
        self.path = path
        self.endpoint_output = endpoint_output
        self.use_https = use_https
        self.port_forward_processes = []
        self.version = 0

    def _kubectl_get_pods(self, namespace: str) -> None:
        """Get and display all pods in a namespace."""
        print(f"Getting all pods in {namespace}:")
        spawn.runv(
            ["kubectl", "get", "pods", "-n", namespace],
            cwd=self.path,
        )

    def _kubectl_describe_pods(self, namespace: str) -> None:
        """Describe all pods in a namespace."""
        print(f"Describing all pods in {namespace}:")
        spawn.runv(
            ["kubectl", "describe", "pods", "-n", namespace],
            cwd=self.path,
        )

    def _kubectl_log_all_pods(
        self, namespace: str, all_containers: bool = False
    ) -> None:
        """Get logs from all pods in a namespace."""
        print(f"Logging all pods in {namespace}:")
        try:
            pod_names = (
                spawn.capture(
                    [
                        "kubectl",
                        "get",
                        "pods",
                        "-n",
                        namespace,
                        "-o",
                        "name",
                    ],
                    cwd=self.path,
                )
                .strip()
                .split("\n")
            )
            for pod_name in pod_names:
                if pod_name:
                    cmd = ["kubectl", "logs", pod_name, "-n", namespace]
                    if all_containers:
                        cmd.append("--all-containers=true")
                    spawn.runv(cmd, cwd=self.path)
        except subprocess.CalledProcessError:
            print(f"Failed to get logs from pods in {namespace}")

    def _kubectl_log_and_describe_specific_pods(
        self, namespace: str, pod_filter: str = ""
    ) -> None:
        """Get logs and describe specific pods in a namespace, optionally filtered by name pattern."""
        try:
            pod_names = spawn.capture(
                [
                    "kubectl",
                    "get",
                    "pods",
                    "-n",
                    namespace,
                    "-o",
                    "jsonpath={.items[*].metadata.name}",
                ],
                cwd=self.path,
            ).strip()

            pods = [p for p in pod_names.split() if not pod_filter or pod_filter in p]
            for pod in pods:
                print(f"Describing pod {pod}:")
                spawn.runv(
                    [
                        "kubectl",
                        "describe",
                        "pod",
                        pod,
                        "-n",
                        namespace,
                    ],
                    cwd=self.path,
                )
                print(f"Getting logs from pod {pod}:")
                spawn.runv(
                    [
                        "kubectl",
                        "logs",
                        pod,
                        "-n",
                        namespace,
                    ],
                    cwd=self.path,
                )
        except subprocess.CalledProcessError:
            print(f"Failed to get logs/describe pods in {namespace}")

    def _kubectl_debug_namespace(self, namespace: str) -> None:
        """Comprehensive debugging output for a namespace - get, describe, and log all pods."""
        self._kubectl_get_pods(namespace)
        self._kubectl_describe_pods(namespace)
        # self._kubectl_log_all_pods(namespace)

    def kubectl_setup(self) -> None:
        spawn.runv(["kubectl", "get", "nodes"])

        for i in range(60):
            try:
                spawn.runv(
                    ["kubectl", "get", "pods", "-n", "materialize"],
                    cwd=self.path,
                )
                self._kubectl_log_all_pods("materialize", all_containers=True)
                status = spawn.capture(
                    [
                        "kubectl",
                        "get",
                        "pods",
                        "-n",
                        "materialize",
                        "-o",
                        "jsonpath={.items[0].status.phase}",
                    ],
                    cwd=self.path,
                )
                if status == "Running":
                    break
            except subprocess.CalledProcessError:
                time.sleep(1)
        else:
            raise ValueError("Never completed")

        for i in range(60):
            try:
                spawn.runv(
                    [
                        "kubectl",
                        "get",
                        "materializes",
                        "-n",
                        "materialize-environment",
                    ],
                    cwd=self.path,
                )
                break
            except subprocess.CalledProcessError:
                time.sleep(1)
        else:
            raise ValueError("Never completed")
        # Give the pods a chance to start and then check:
        time.sleep(30)
        for i in range(240):
            try:
                time.sleep(2)
                spawn.runv(
                    ["kubectl", "get", "pods", "-n", "materialize-environment"],
                    cwd=self.path,
                )
                self._kubectl_log_and_describe_specific_pods(
                    "materialize-environment", "environmentd"
                )
                status = spawn.capture(
                    [
                        "kubectl",
                        "get",
                        "pods",
                        "-l",
                        "app=environmentd",
                        "-n",
                        "materialize-environment",
                        "-o",
                        "jsonpath={.items[0].status.phase}",
                    ],
                    cwd=self.path,
                )
                if status == "Running":
                    break
                time.sleep(1)
            except subprocess.CalledProcessError:
                time.sleep(1)
        else:
            self._kubectl_debug_namespace("materialize-environment")
            raise ValueError("Never completed")

        # Can take a while for balancerd to come up
        for i in range(300):
            try:
                status = spawn.capture(
                    [
                        "kubectl",
                        "get",
                        "pods",
                        "-l",
                        "app=balancerd",
                        "-n",
                        "materialize-environment",
                        "-o",
                        "jsonpath={.items[0].status.phase}",
                    ],
                    cwd=self.path,
                )
                if status == "Running":
                    break
                time.sleep(1)
            except subprocess.CalledProcessError:
                time.sleep(1)
        else:
            self._kubectl_debug_namespace("materialize-environment")
            raise ValueError("Never completed")

    def cleanup(self) -> None:
        for process in self.port_forward_processes:
            os.killpg(os.getpgid(process.pid), signal.SIGTERM)
        self.port_forward_processes = []

    def _delete_namespaces(self, env: dict[str, str] | None) -> None:
        # Setup can fail before the credentials command selects this cluster.
        try:
            endpoint = json.loads(
                spawn.capture(
                    ["terraform", "output", "-json", self.endpoint_output],
                    cwd=self.path,
                    env=env,
                )
            )
            server = spawn.capture(
                [
                    "kubectl",
                    "config",
                    "view",
                    "--minify",
                    "-o",
                    "jsonpath={.clusters[0].cluster.server}",
                ],
                env=env,
            ).strip()
        except (subprocess.CalledProcessError, json.JSONDecodeError):
            print("Skipping namespace deletion: could not verify the cluster")
            return
        # The GKE output is a bare host. EKS and AKS include the scheme.
        if not server.startswith("https://") or endpoint not in (
            server,
            server.removeprefix("https://"),
        ):
            print("Skipping namespace deletion: kubeconfig does not match Terraform")
            return

        # Pin the verified server even if the current context changes.
        for namespace in ("materialize-environment", "materialize"):
            run_ignore_error(
                ["kubectl", "--server", server, "delete", "namespace", namespace],
                env=env,
            )

    def destroy(self, env=None) -> None:
        print("--- Destroying")
        self._delete_namespaces(env)

        # Retry terraform destroy up to 3 times with delays
        # Security groups may fail to delete if ENIs are still being released
        for attempt in range(3):
            try:
                # A cancelled job's cleanup starts this while the interrupted
                # apply can still hold the state lock.
                run_terraform(
                    ["destroy", "-auto-approve", "-lock-timeout=5m"],
                    cwd=self.path,
                    env=env,
                )
                break
            except subprocess.CalledProcessError:
                if attempt < 2:
                    print(
                        f"terraform destroy failed (attempt {attempt + 1}/3), "
                        "waiting 60s for resources to be released..."
                    )
                    self.unblock_destroy()
                    time.sleep(60)
                else:
                    raise

    def unblock_destroy(self) -> None:
        """Clear state that a failed `terraform destroy` cannot clear itself.

        Called between destroy attempts, so it must tolerate a partially
        destroyed deployment and must never raise: whatever it cannot fix is
        the next attempt's problem, not a new failure.
        """

    def test(
        self, c: Composition, tag: str, run_testdrive_files: bool, files: list[str]
    ) -> None:
        print("--- Running tests")
        self.connect(c)
        time.sleep(10)

        with psycopg.connect(
            "postgres://materialize@127.0.0.1:6875/materialize"
        ) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                results = cur.fetchall()
                assert results == [(1,)], results
                cur.execute("SELECT mz_version()")
                version = cur.fetchall()[0][0]
                assert version.startswith(tag.split("--")[0] + " ")
                helm_chart_version = get_operator_version()
                assert version.endswith(
                    f", helm chart: {helm_chart_version})"
                ), f"Actual version: {version}, expected to contain {helm_chart_version}"

        if run_testdrive_files:
            with c.override(testdrive(no_reset=False, use_https=self.use_https)):
                c.up(Service("testdrive", idle=True))
                c.run_testdrive_files(*TD_CMD, *files, *TERRAFORM_TESTDRIVE_FILES)

    def _find_service(self, pattern: str) -> str:
        """Find a service in materialize-environment namespace by name pattern."""
        all_svcs = spawn.capture(
            [
                "kubectl",
                "get",
                "svc",
                "-n",
                "materialize-environment",
                "-o",
                "jsonpath={.items[*].metadata.name}",
            ],
            cwd=self.path,
        ).strip()
        for svc in all_svcs.split():
            if pattern in svc:
                return svc
        raise ValueError(f"No service matching '{pattern}' found in namespace")

    def _port_forward(self, target: str, *ports: str) -> subprocess.Popen[bytes]:
        # kubectl port-forward terminates as soon as any forwarded connection
        # errors (e.g. a connection reset from the pod), leaving every
        # subsequent connection attempt with "connection refused", so keep
        # restarting it.
        cmd = " ".join(
            ["kubectl", "port-forward", target, "-n", "materialize-environment"]
            + list(ports)
        )
        return subprocess.Popen(
            [
                "bash",
                "-c",
                f"while true; do {cmd}; echo 'port-forward to {target} exited, restarting'; sleep 1; done",
            ],
            preexec_fn=os.setpgrp,
        )

    def environmentd_metric(self, name: str) -> float:
        """Value of the unlabeled metric `name` on environmentd, which must be
        forwarded by `connect`."""
        metrics = requests.get("http://127.0.0.1:6878/metrics", timeout=30)
        metrics.raise_for_status()
        for line in metrics.text.splitlines():
            if line.startswith(f"{name} "):
                return float(line.split()[1])
        raise ValueError(f"environmentd has no metric {name}")

    def connect(self, c: Composition) -> None:
        # Find services by name pattern (they're named like mz<id>-environmentd)
        environmentd_svc = self._find_service("environmentd")
        print(f"Got environmentd service: {environmentd_svc}")

        balancerd_svc = self._find_service("balancerd")
        print(f"Got balancerd service: {balancerd_svc}")

        self.port_forward_processes = [
            self._port_forward(f"svc/{environmentd_svc}", "6877:6877"),
            self._port_forward(f"svc/{environmentd_svc}", "6878:6878"),
            self._port_forward(f"svc/{balancerd_svc}", "6875:6875", "6876:6876"),
        ]
        time.sleep(10)

        with psycopg.connect(
            "postgres://mz_system:materialize@127.0.0.1:6877/materialize",
            autocommit=True,
        ) as conn:
            with conn.cursor() as cur:
                # Required for some testdrive tests
                cur.execute("ALTER CLUSTER mz_system SET (REPLICATION FACTOR 2)")
                cur.execute("ALTER SYSTEM SET enable_create_table_from_source = true")

        with c.override(testdrive(no_reset=False, use_https=self.use_https)):
            c.up(Service("testdrive", idle=True))
            c.testdrive(dedent("""
               > SELECT 1
               1
            """))


class AWS(State):
    base_vars: list[str]

    def __init__(self, path: Path):
        super().__init__(path, "eks_cluster_endpoint")
        self.base_vars = []

    def _list_node_groups(self, cluster: str) -> list[str]:
        """Node groups attached to `cluster`, empty if the cluster is gone."""
        try:
            return json.loads(
                spawn.capture(
                    [
                        "aws",
                        "eks",
                        "list-nodegroups",
                        "--cluster-name",
                        cluster,
                        "--region",
                        "us-east-1",
                        "--output",
                        "json",
                    ]
                )
            )["nodegroups"]
        except (subprocess.CalledProcessError, json.JSONDecodeError):
            return []

    def _node_group_status(self, cluster: str, node_group: str) -> str:
        """Node group status, empty if it cannot be read."""
        try:
            return json.loads(
                spawn.capture(
                    [
                        "aws",
                        "eks",
                        "describe-nodegroup",
                        "--cluster-name",
                        cluster,
                        "--nodegroup-name",
                        node_group,
                        "--region",
                        "us-east-1",
                        "--output",
                        "json",
                    ]
                )
            )["nodegroup"]["status"]
        except (subprocess.CalledProcessError, json.JSONDecodeError, KeyError):
            return ""

    def _eks_cluster_name(self) -> str:
        """EKS cluster name from Terraform state, empty if none is left in it.

        Read from the resources rather than from `terraform output`: a destroy
        removes the root outputs before the resources they reference, so once a
        destroy has failed the state has no outputs left while the cluster is
        still there. `terraform output -raw` then exits 0 and writes a "No
        outputs found" warning to stdout, which only a validated match tells
        apart from a real name.
        """
        try:
            state = json.loads(
                spawn.capture(["terraform", "state", "pull"], cwd=self.path)
            )
        except (subprocess.CalledProcessError, json.JSONDecodeError):
            return ""
        for resource in state.get("resources", []):
            if resource.get("type") != "aws_eks_cluster":
                continue
            for instance in resource.get("instances", []):
                name = instance.get("attributes", {}).get("name", "")
                if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", name):
                    return name
        return ""

    def unblock_destroy(self) -> None:
        # A node group whose creation failed keeps its cluster undeletable
        # ("ResourceInUseException: Cluster has nodegroups attached"), and
        # Terraform does not retry the node group once the cluster delete
        # fails, so every attempt hits the same wall. The cluster, its VPC and
        # its KMS key then leak, and since each test root uses a fixed name
        # prefix, the leak fails every later run on "already exists".
        cluster = self._eks_cluster_name()
        if not cluster:
            # Distinguish this from a hook that ran and found nothing to do.
            print("No EKS cluster in Terraform state, nothing to unblock")
            return

        # Only the node groups Terraform cannot clear by itself. An ACTIVE one
        # is Terraform's to delete in its own dependency order: the base node
        # group is where Karpenter runs, so deleting it out from under a
        # destroy that failed earlier takes the controller down while its
        # provisioned instances are still live, and the next attempt then
        # wedges on EC2NodeClass finalizers and DependencyViolation. That is
        # the leak this hook exists to prevent. A status that cannot be read
        # is left alone for the same reason.
        deleted = []
        for node_group in self._list_node_groups(cluster):
            status = self._node_group_status(cluster, node_group)
            if status in ("ACTIVE", "DELETING", ""):
                print(f"Leaving EKS node group {node_group} ({status or 'unknown'})")
                continue
            print(f"Deleting EKS node group {node_group} ({status}) to unblock")
            run_ignore_error(
                [
                    "aws",
                    "eks",
                    "delete-nodegroup",
                    "--cluster-name",
                    cluster,
                    "--nodegroup-name",
                    node_group,
                    "--region",
                    "us-east-1",
                ]
            )
            deleted.append(node_group)

        if not deleted:
            return

        # Deletion is asynchronous and the cluster stays undeletable until it
        # finishes, so give it a moment before the next attempt. Only best
        # effort, and deliberately far shorter than the deletion can take: the
        # next `terraform destroy` waits on a node group already in DELETING
        # properly, while cleanup as a whole has ~30 minutes of step budget
        # left, so overrunning here risks the timeout leaking the very cluster
        # this is trying to free.
        deadline = time.time() + 300
        while remaining := [n for n in self._list_node_groups(cluster) if n in deleted]:
            if time.time() > deadline:
                print(f"EKS node groups still deleting, leaving them: {remaining}")
                break
            time.sleep(15)

    def setup(
        self,
        prefix: str,
        setup: bool,
        tag: str,
        orchestratord_tag: str | None = None,
        orchestratord_override: bool = True,
    ) -> None:
        if not setup:
            spawn.runv(
                [
                    "aws",
                    "eks",
                    "update-kubeconfig",
                    "--name",
                    f"{prefix}-dev-eks",
                    "--region",
                    "us-east-1",
                ]
            )
            return

        # Build base vars (without environmentd_version) that stay constant during upgrades
        self.base_vars = [
            "-var",
            f"operator_version={get_operator_version()}",
        ]
        if orchestratord_override:
            self.base_vars += [
                "-var",
                f"orchestratord_version={get_tag(orchestratord_tag or tag)}",
            ]

        pass_license_key(os.environ)

        if prefix == PREFIX_AWS_PERSISTENT:
            delete_after = "2099-12-31T00:00:00Z"
        else:
            delete_after = (
                datetime.datetime.now(datetime.UTC) + datetime.timedelta(hours=24)
            ).strftime("%Y-%m-%dT%H:%M:%SZ")
        owner = os.getenv("BUILDKITE_BUILD_CREATOR_EMAIL") or getpass.getuser()
        tags = {
            "Environment": "dev",
            "Terraform": "true",
            # AWS rejects tag values outside [\p{L}\p{Z}\p{N}_.:/=+\-@], and
            # emails of builds a GitHub app creates contain "[bot]".
            "owner": re.sub(r"[^\w .:/=+\-@]", "", owner),
            "reason": "materialize test/terraform CI run",
            "team": "qa",
            "deleteAfter": delete_after,
        }
        self.base_vars += [
            "-var",
            f"tags={json.dumps(tags)}",
        ]

        # Full vars includes environmentd_version for initial setup
        vars = self.base_vars + [
            "-var",
            f"environmentd_version={tag}",
        ]

        print("--- Setup")
        spawn.runv(
            ["helm", "package", "../../../misc/helm-charts/operator/"], cwd=self.path
        )
        spawn.runv(["terraform", "init"], cwd=self.path)
        spawn.runv(["terraform", "validate"], cwd=self.path)
        spawn.runv(["terraform", "plan", *vars], cwd=self.path)
        try:
            run_terraform(["apply", "-auto-approve", *vars], cwd=self.path)
        except subprocess.CalledProcessError:
            # Sometimes fails for unknown reason, so just retry:
            # > Error: namespaces is forbidden: User "arn:aws:sts::400121260767:assumed-role/ci/ci" cannot create resource "namespaces" in API group "" at the cluster scope
            run_terraform(["apply", "-auto-approve", *vars], cwd=self.path)

        spawn.runv(
            [
                "aws",
                "eks",
                "update-kubeconfig",
                "--name",
                f"{prefix}-dev-eks",
                "--region",
                "us-east-1",
            ]
        )

        self.kubectl_setup()

    def request_upgrade(self, tag: str, *, manual_promotion: bool = False) -> None:
        """Upgrade Materialize to a new version using Terraform.

        This matches how customers perform upgrades - by running terraform apply
        with updated environmentd_version and request_rollout variables.
        """
        print(f"--- Upgrading to {tag}")
        self.version += 1

        # Generate a new rollout UUID to trigger the upgrade
        # Format: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx (last segment must be 12 chars)
        rollout_uuid = f"12345678-9012-3456-7890-{(self.version + 3):012d}"

        # Use base_vars from setup() + updated environmentd_version and request_rollout
        vars = self.base_vars + [
            "-var",
            f"environmentd_version={tag}",
            "-var",
            f"request_rollout={rollout_uuid}",
        ]

        if manual_promotion:
            vars += ["-var", "manual_promotion=true"]

        # Run terraform apply to perform the upgrade
        run_terraform(["apply", "-auto-approve", *vars], cwd=self.path)

    def upgrade(self, tag: str) -> None:
        self.request_upgrade(tag)

        # Wait for the Materialize CR to be updated
        for i in range(60):
            try:
                spawn.runv(
                    [
                        "kubectl",
                        "get",
                        "materializes",
                        "-n",
                        "materialize-environment",
                    ],
                    cwd=self.path,
                )
                break
            except subprocess.CalledProcessError:
                time.sleep(1)
        else:
            raise ValueError("Never completed")

        # Wait for environmentd pod to be running
        for i in range(240):
            try:
                spawn.runv(
                    ["kubectl", "get", "pods", "-n", "materialize-environment"],
                    cwd=self.path,
                )
                status = spawn.capture(
                    [
                        "kubectl",
                        "get",
                        "pods",
                        "-l",
                        "app=environmentd",
                        "-n",
                        "materialize-environment",
                        "-o",
                        "jsonpath={.items[0].status.phase}",
                    ],
                    cwd=self.path,
                )
                if status == "Running":
                    break
            except subprocess.CalledProcessError:
                time.sleep(1)
        else:
            raise ValueError("Never completed")

        # Can take a while for balancerd to come up
        for i in range(300):
            try:
                status = spawn.capture(
                    [
                        "kubectl",
                        "get",
                        "pods",
                        "-l",
                        "app=balancerd",
                        "-n",
                        "materialize-environment",
                        "-o",
                        "jsonpath={.items[0].status.phase}",
                    ],
                    cwd=self.path,
                )
                if status == "Running":
                    break
            except subprocess.CalledProcessError:
                time.sleep(1)
        else:
            raise ValueError("Never completed")

        # Wait a bit for the status to stabilize
        print("Waiting and get status:")
        time.sleep(120)
        self._kubectl_debug_namespace("materialize-environment")

        self._verify_upgrade_completed(tag)

    def _verify_upgrade_completed(self, expected_tag: str) -> None:
        """Verify that the upgrade has completed by checking the Docker image of environmentd pods."""
        print(
            f"Verifying upgrade to {expected_tag} completed by checking Docker images"
        )

        expected_image = f"materialize/environmentd:{expected_tag}"

        # See QAR-129
        for i in range(180):
            try:
                # Get all environmentd pod images
                pod_images = (
                    spawn.capture(
                        [
                            "kubectl",
                            "get",
                            "pods",
                            "-l",
                            "app=environmentd",
                            "-n",
                            "materialize-environment",
                            "-o",
                            "jsonpath={.items[*].spec.containers[0].image}",
                        ],
                        cwd=self.path,
                    )
                    .strip()
                    .split()
                )

                print(f"Found environmentd pod images: {pod_images}")

                # Check if all pods are using the expected image
                if pod_images and all(image == expected_image for image in pod_images):
                    pod_count = len(pod_images)
                    if pod_count == 1:
                        print(
                            f"Upgrade verification successful: Single pod running {expected_image}"
                        )
                        return
                    else:
                        print(
                            f"Still {pod_count} environmentd pods running, waiting for rollout to complete..."
                        )
                else:
                    print(
                        f"Pod images don't match expected {expected_image}, waiting..."
                    )

                time.sleep(5)
            except subprocess.CalledProcessError as e:
                print(f"Failed to get pod images: {e}")
                time.sleep(5)
        else:
            print("WARNING: Upgrade verification timed out after 15 minutes")
            # Still log the final state for debugging
            pod_images = (
                spawn.capture(
                    [
                        "kubectl",
                        "get",
                        "pods",
                        "-l",
                        "app=environmentd",
                        "-n",
                        "materialize-environment",
                        "-o",
                        "jsonpath={.items[*].spec.containers[0].image}",
                    ],
                    cwd=self.path,
                )
                .strip()
                .split()
            )
            raise ValueError(
                f"Final pod images: {pod_images}, expected: {expected_image}"
            )


def workflow_aws_temporary(c: Composition, parser: WorkflowArgumentParser) -> None:
    """To run locally use `aws sso login` first."""
    add_arguments_temporary_test(parser)
    args = parser.parse_args()

    tag = get_tag(args.tag)
    if args.setup:
        check_deployable(tag)
    path = MZ_ROOT / "test" / "terraform" / "aws-temporary"
    aws = AWS(path)
    mz_debug_build_thread: threading.Thread | None = None
    try:
        if args.run_mz_debug:
            mz_debug_build_thread = build_mz_debug_async()
        aws.setup(
            "aws-test",
            args.setup,
            tag,
            orchestratord_override=args.orchestratord_override,
        )
        if args.test:
            aws.test(c, tag, args.run_testdrive_files, args.files)
    finally:
        aws.cleanup()

        if args.run_mz_debug:
            assert mz_debug_build_thread
            mz_debug_build_thread.join()
            run_mz_debug()

        if args.cleanup:
            aws.destroy()


def workflow_aws_upgrade(c: Composition, parser: WorkflowArgumentParser) -> None:
    """To run locally use `aws sso login` first."""
    add_arguments_temporary_test(parser)
    args = parser.parse_args()

    all_versions = get_self_managed_versions()
    # Upgrading through every released minor version takes ~5 minutes per step
    # on EKS and grows with every release, blowing through the CI timeout.
    # Only walk the minimal supported upgrade path instead (see
    # doc/user/content/self-managed-deployments/upgrading/_index.md):
    # - pre-v26 versions must be upgraded one minor version at a time
    # - upgrading to v26.1+ requires going through v26.0 first
    # - from v26.0 on, minor versions can be skipped
    v26 = MzVersion.parse_mz("v26.0.0")
    previous_tags = [v for v in all_versions if v < v26]
    for major in sorted({v.major for v in all_versions if v >= v26}):
        previous_tags.append(min(v for v in all_versions if v.major == major))
    tag = get_tag(args.tag)
    if args.setup:
        check_deployable(tag)
    path = MZ_ROOT / "test" / "terraform" / "aws-upgrade"
    aws = AWS(path)
    mz_debug_build_thread: threading.Thread | None = None
    try:
        if args.run_mz_debug:
            mz_debug_build_thread = build_mz_debug_async()
        if args.setup:
            aws.setup(
                "aws-up",
                args.setup,
                str(previous_tags[0]),
                str(tag),
                orchestratord_override=args.orchestratord_override,
            )
            for previous_tag in previous_tags[1:]:
                aws.upgrade(str(previous_tag))
            aws.upgrade(tag)
        if args.test:
            print("--- Running tests")
            # Try waiting a bit, otherwise connection error, should be handled better
            time.sleep(180)
            aws.connect(c)

            with psycopg.connect(
                "postgres://materialize@127.0.0.1:6875/materialize"
            ) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                    results = cur.fetchall()
                    assert results == [(1,)], results
                    cur.execute("SELECT mz_version()")
                    version = cur.fetchall()[0][0]
                    assert version.startswith(
                        tag.split("--")[0] + " "
                    ), f"Version expected to start with {tag.split('--')[0]}, but is actually {version}"
                    with open(
                        MZ_ROOT / "misc" / "helm-charts" / "operator" / "Chart.yaml"
                    ) as f:
                        content = yaml.load(f, Loader=yaml.Loader)
                        helm_chart_version = content["version"]
                    assert version.endswith(
                        f", helm chart: {helm_chart_version})"
                    ), f"Actual version: {version}, expected to contain {helm_chart_version}"

            if args.run_testdrive_files:
                with c.override(testdrive(no_reset=False)):
                    c.up(Service("testdrive", idle=True))
                    c.run_testdrive_files(*TD_CMD, *args.files)
    finally:
        aws.cleanup()

        if args.run_mz_debug:
            assert mz_debug_build_thread
            mz_debug_build_thread.join()
            run_mz_debug()

        if args.cleanup:
            aws.destroy()


PATH_AWS_PERSISTENT = MZ_ROOT / "test" / "terraform" / "aws-persistent"
PREFIX_AWS_PERSISTENT = "aws-persistent"


def workflow_aws_workload_replay(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """Upgrade a temporary deployment with a captured workload and replay for 12 hours.

    For a short run use --smoke --tag with a released version. Use the scratch
    profile for local runs. The deployment is destroyed on exit by default.
    """
    from materialize.mzcompose.services.redpanda import REDPANDA_VERSION
    from materialize.version_list import get_previous_published_version
    from materialize.workload_replay import kubernetes
    from materialize.workload_replay.config import additional_system_parameter_defaults
    from materialize.workload_replay.util import update_captured_workloads_repo

    add_arguments_temporary_test(parser)
    parser.add_argument(
        "--smoke",
        action="store_true",
        help="Use a small capture and scaled-down defaults",
    )
    parser.add_argument(
        "--scale", type=float, help="Multiplier for added schemas and clusters"
    )
    parser.add_argument("--factor-initial-data", type=float)
    parser.add_argument("--seed", default="1")
    parser.add_argument("--runtime", type=int, help="Seconds of replay after promotion")
    args = parser.parse_args()
    scale = args.scale if args.scale is not None else (0.003 if args.smoke else 1.0)
    factor = (
        args.factor_initial_data
        if args.factor_initial_data is not None
        else (0.0001 if args.smoke else 1.0)
    )
    runtime = (
        args.runtime if args.runtime is not None else (180 if args.smoke else 12 * 3600)
    )
    if not (0 < scale <= 1 and factor > 0 and runtime > 0):
        parser.error("Expected 0 < scale <= 1, factor-initial-data > 0 and runtime > 0")
    if args.test and not args.setup:
        parser.error("Replay replaces the catalog and requires a fresh deployment")

    aws = AWS(MZ_ROOT / "test" / "terraform" / "aws-upgrade")
    # Keep state and kubectl cleanup isolated from ordinary upgrade tests.
    if config := os.getenv("CI_SCRATCH_AWS_CONFIG_FILE"):
        os.environ["AWS_CONFIG_FILE"] = config
    os.environ["TF_WORKSPACE"] = "replay"
    os.environ["KUBECONFIG"] = str(aws.path / ".terraform" / "replay-kubeconfig")
    job = os.getenv("BUILDKITE_JOB_ID")
    prefix = f"rp-{job[-8:]}" if job else "replay-qar"
    os.environ["TF_VAR_name_prefix"] = f"{prefix}-dev"
    client_tag = subprocess.check_output(
        [MZ_ROOT / "bin" / "ci-builder", "tag", "min"],
        text=True,
        env={**os.environ, "MZ_DEV_CI_BUILDER_ARCH": "aarch64"},
    ).strip()
    parameters = {
        k: v
        for k, v in additional_system_parameter_defaults.items()
        if k != "ore_overflowing_behavior"
    }
    if args.setup:
        tag = get_tag(args.tag or os.getenv("BUILDKITE_TAG"))
        check_deployable(tag)
        previous_version = get_previous_published_version(
            MzVersion.parse_mz(tag.split("--")[0]), previous_minor=True
        )
        # Both generations must support READ COMMITTED on the metadata database.
        if previous_version >= MzVersion.parse_mz("v26.33.0"):
            parameters["persist_pg_consensus_read_committed"] = "true"
        previous = str(previous_version)
        if args.test:
            update_captured_workloads_repo()
            workload = kubernetes.select_workload(args.smoke)

    os.environ["TF_VAR_replay"] = json.dumps(
        {
            "client_image": f"ghcr.io/materializeinc/materialize/ci-builder:{client_tag}",
            "broker_image": f"redpandadata/redpanda:{REDPANDA_VERSION}",
            "system_parameters": parameters,
        }
    )
    try:
        if args.setup:
            aws.setup(
                prefix,
                True,
                previous,
                tag,
                orchestratord_override=args.orchestratord_override,
            )
            if args.test:
                kubernetes.qualify(
                    workload,
                    previous,
                    tag,
                    lambda version: aws.request_upgrade(version, manual_promotion=True),
                    scale,
                    runtime,
                    factor,
                    args.seed,
                )
    finally:
        if args.cleanup:
            aws.destroy()


def workflow_aws_persistent_setup(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """Setup the AWS persistent Terraform and Helm Chart"""
    parser.add_argument(
        "--tag",
        type=str,
        help="Custom version tag to use",
    )

    args = parser.parse_args()

    tag = get_tag(args.tag)
    check_deployable(tag)
    aws = AWS(PATH_AWS_PERSISTENT)
    try:
        aws.setup(PREFIX_AWS_PERSISTENT, True, tag)
        with c.override(testdrive(no_reset=True)):
            aws.connect(c)
            c.testdrive(dedent("""
               > CREATE SOURCE counter FROM LOAD GENERATOR COUNTER
               > CREATE TABLE table (c INT)
               > CREATE MATERIALIZED VIEW mv AS SELECT count(*) FROM table
            """))
    finally:
        aws.cleanup()


def workflow_aws_persistent_test(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """Run a test workload against the AWS persistent setup"""
    parser.add_argument(
        "--tag",
        type=str,
        help="Custom version tag to use",
    )

    parser.add_argument("--runtime", default=600, type=int, help="Runtime in seconds")

    args = parser.parse_args()

    start_time = time.time()

    tag = get_tag(args.tag)
    aws = AWS(PATH_AWS_PERSISTENT)
    try:
        aws.setup(PREFIX_AWS_PERSISTENT, False, tag)
        with c.override(testdrive(no_reset=True)):
            aws.connect(c)

            count = 1

            c.testdrive(dedent("""
               > DELETE FROM table
                """))

            while time.time() - start_time < args.runtime:
                c.testdrive(dedent(f"""
                   > SELECT 1
                   1

                   > INSERT INTO table VALUES ({count})

                   > SELECT count(*) FROM table
                   {count}

                   > SELECT * FROM mv
                   {count}

                   > DROP VIEW IF EXISTS temp

                   > CREATE VIEW temp AS SELECT * FROM mv

                   > SELECT * FROM temp
                   {count}
                """))

                count += 1

                with psycopg.connect(
                    "postgres://materialize@127.0.0.1:6875/materialize", autocommit=True
                ) as conn:
                    with conn.cursor() as cur:
                        cur.execute("SELECT max(counter) FROM counter")
                        old_max = cur.fetchall()[0][0]
                    time.sleep(5)
                    with conn.cursor() as cur:
                        cur.execute("SELECT max(counter) FROM counter")
                        new_max = cur.fetchall()[0][0]
                assert new_max > old_max, f"{new_max} should be greater than {old_max}"
    finally:
        aws.cleanup()


def workflow_aws_persistent_destroy(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """Setup the AWS persistent Terraform and Helm Chart"""
    aws = AWS(PATH_AWS_PERSISTENT)
    aws.destroy()


GCP_SHARED_PROJECT = "materialize-ci"

# The APIs the gcp-temporary root needs in a fresh project.
GCP_RUN_PROJECT_APIS = [
    "cloudresourcemanager.googleapis.com",
    "compute.googleapis.com",
    "container.googleapis.com",
    "iam.googleapis.com",
    "iamcredentials.googleapis.com",
    "servicenetworking.googleapis.com",
    "sqladmin.googleapis.com",
    "storage.googleapis.com",
]


def gcp_run_project() -> str | None:
    """This job attempt's own GCP project, or None for the shared project.

    A job that authenticates through Buildkite OIDC (with
    GCP_WORKLOAD_IDENTITY_PROVIDER set) deploys into a project of
    its own and deletes it at the end, so whatever a wedged `terraform
    destroy` leaves behind goes with it. The ID is derived from the job ID,
    which is unique across pipelines and retries. A random ID would not do:
    the mzcompose plugin's cleanup pass runs as a separate invocation in the
    same job and must find the same project.
    """
    if not os.getenv("GCP_WORKLOAD_IDENTITY_PROVIDER"):
        return None
    build = os.environ["BUILDKITE_BUILD_NUMBER"]
    job = hashlib.sha256(os.environ["BUILDKITE_JOB_ID"].encode()).hexdigest()[:8]
    return f"mz-ci-{build}-{job}"


def gcp_authenticate_oidc() -> None:
    """Authenticates gcloud and Terraform as GCP_SERVICE_ACCOUNT_EMAIL
    through Buildkite OIDC and workload identity federation."""
    config_path = gcp_oidc.authenticate()
    spawn.runv(["gcloud", "auth", "login", f"--cred-file={config_path}", "--quiet"])


def gcp_create_run_project(project: str) -> None:
    spawn.runv(
        [
            "gcloud",
            "projects",
            "create",
            project,
            f"--folder={os.environ['GCP_CI_FOLDER_ID']}",
            "--labels=purpose=integration-test,managed-by=buildkite",
            "--no-enable-cloud-apis",
        ]
    )
    spawn.runv(
        [
            "gcloud",
            "billing",
            "projects",
            "link",
            project,
            f"--billing-account={os.environ['GCP_BILLING_ACCOUNT']}",
        ]
    )
    spawn.runv(
        ["gcloud", "services", "enable", *GCP_RUN_PROJECT_APIS, f"--project={project}"]
    )


def gcp_delete_run_project(project: str) -> None:
    """Deletes the job attempt's project, including anything that
    `terraform destroy` left behind. A project that was never created or is
    already being deleted is fine."""
    try:
        lifecycle = spawn.capture(
            [
                "gcloud",
                "projects",
                "describe",
                project,
                "--format=value(lifecycleState)",
            ]
        ).strip()
    except subprocess.CalledProcessError as e:
        print(f"Project {project} not found, nothing to delete: {e}")
        return
    if lifecycle == "ACTIVE":
        print(f"--- Deleting project {project}")
        spawn.runv(["gcloud", "projects", "delete", project, "--quiet"])


def _terraform_apply_gcp(path: Path, vars: list[str], project: str) -> None:
    """Run `terraform apply` for the GCP setup, recovering from a known flake.

    Cloud SQL instance creation occasionally fails on the Terraform side while
    waiting for the create operation to finish ("Error waiting for Create
    Instance"), even though GCP goes on to actually create the instance.
    Terraform never records it in state, so a plain retry then fails with
    "Error 409: The Cloud SQL instance already exists". When we detect that, we
    import the orphaned instance into state so the next apply can proceed.

    Terraform's progress (stdout) keeps streaming live; only its diagnostics
    (stderr) are captured so we can parse the instance name out of the 409.
    """
    for attempt in range(3):
        with tempfile.TemporaryFile() as stderr_file:
            try:
                run_terraform(
                    ["apply", "-auto-approve", *vars], cwd=path, stderr=stderr_file
                )
                stderr_file.seek(0)
                sys.stderr.write(stderr_file.read().decode("utf-8", "replace"))
                return
            except subprocess.CalledProcessError:
                stderr_file.seek(0)
                last_err = stderr_file.read().decode("utf-8", "replace")
                sys.stderr.write(last_err)
                if attempt == 2:
                    raise

        match = re.search(
            r"failed to create instance (\S+): googleapi: Error 409", last_err
        )
        if match:
            instance_name = match.group(1)
            print(
                f"--- Importing orphaned Cloud SQL instance {instance_name} "
                "(created on GCP but missing from Terraform state), then retrying"
            )
            # Best effort: if the import fails (e.g. it raced into state
            # already), fall through to the retry regardless.
            try:
                run_terraform(
                    [
                        "import",
                        *vars,
                        "module.database.module.postgresql.google_sql_database_instance.default",
                        f"{project}/{instance_name}",
                    ],
                    cwd=path,
                )
            except subprocess.CalledProcessError:
                pass
        else:
            print("terraform apply failed, retrying")
        time.sleep(5)


def workflow_gcp_temporary(c: Composition, parser: WorkflowArgumentParser) -> None:
    add_arguments_temporary_test(parser)
    args = parser.parse_args()

    tag = get_tag(args.tag)
    if args.setup:
        check_deployable(tag)
    path = MZ_ROOT / "test" / "terraform" / "gcp-temporary"
    state = State(path, "gke_cluster_endpoint", use_https=False)
    run_project = gcp_run_project()
    project = run_project or GCP_SHARED_PROJECT

    mz_debug_build_thread: threading.Thread | None = None
    try:
        if args.run_mz_debug:
            mz_debug_build_thread = build_mz_debug_async()

        if run_project:
            gcp_authenticate_oidc()
            # Without an explicit billing project, the google provider bills
            # some API calls (e.g. Service Networking operation polling) to
            # the service account's home project, which lacks these APIs.
            os.environ["USER_PROJECT_OVERRIDE"] = "true"
            os.environ["GOOGLE_BILLING_PROJECT"] = run_project
            os.environ["TF_VAR_project_id"] = run_project
            if args.setup:
                gcp_create_run_project(run_project)
        # Outside Buildkite, gcloud and Terraform use the caller's own gcloud
        # login and application default credentials.
        spawn.runv(["gcloud", "config", "set", "project", project])

        vars = [
            "-var",
            f"operator_version={get_operator_version()}",
        ]
        if args.orchestratord_override:
            vars += [
                "-var",
                f"orchestratord_version={get_tag(tag)}",
            ]

        pass_license_key(os.environ)

        vars += [
            "-var",
            f"environmentd_version={tag}",
        ]

        if args.setup:
            print("--- Setup")
            spawn.runv(
                ["helm", "package", "../../../misc/helm-charts/operator/"],
                cwd=path,
            )
            spawn.runv(["terraform", "init"], cwd=path)
            spawn.runv(["terraform", "validate"], cwd=path)
            spawn.runv(["terraform", "plan", *vars], cwd=path)
            _terraform_apply_gcp(path, vars, project)

        gke_cluster = json.loads(
            spawn.capture(
                ["terraform", "output", "-json", "gke_cluster"], cwd=path
            ).strip()
        )
        spawn.runv(
            [
                "gcloud",
                "container",
                "clusters",
                "get-credentials",
                gke_cluster["name"],
                "--region",
                gke_cluster["location"],
                "--project",
                project,
            ]
        )

        if args.setup:
            state.kubectl_setup()
            # Wait for environmentd pod to be ready (not just Running)
            print("--- Waiting for environmentd pod to be ready...")
            for i in range(60):
                try:
                    ready = spawn.capture(
                        [
                            "kubectl",
                            "get",
                            "pods",
                            "-l",
                            "app=environmentd",
                            "-n",
                            "materialize-environment",
                            "-o",
                            "jsonpath={.items[0].status.conditions[?(@.type=='Ready')].status}",
                        ],
                        cwd=path,
                    ).strip()
                    if ready == "True":
                        print("environmentd pod is ready!")
                        break
                except subprocess.CalledProcessError:
                    pass
                time.sleep(5)
            else:
                print("Warning: Timed out waiting for environmentd to be ready")

        if args.test:
            state.test(c, tag, args.run_testdrive_files, args.files)
            # Persist data lives in GCS, and `persist_blob_http_pool` defaults
            # to 'gcs', which uses the pool only if `S3Blob` recognizes the
            # endpoint as GCS.
            pool_requests = state.environmentd_metric(
                "mz_persist_s3_http_pool_requests"
            )
            assert pool_requests > 0, "no persist request went through the pool"
    finally:
        state.cleanup()

        if args.run_mz_debug:
            assert mz_debug_build_thread
            mz_debug_build_thread.join()
            run_mz_debug()

        if args.cleanup:
            try:
                state.destroy()
            finally:
                if run_project:
                    gcp_delete_run_project(run_project)


def azure_run_names() -> tuple[str, str]:
    """Resource group and name prefix of this azure-temporary run.

    In CI both are derived from the job ID, which is unique across pipelines
    and retries, so a run cannot collide with what a failed run left behind,
    and its forced cleanup cannot delete another run's resources. A random
    suffix would not do: the mzcompose plugin's cleanup pass runs as a
    separate invocation in the same job and must derive the same names.

    NOTE: the storage module names its account from the prefix without
    hyphens plus 9 characters, and Azure caps storage account names at 24,
    so the prefix has at most 15 characters besides its hyphens."""
    build = os.getenv("BUILDKITE_BUILD_NUMBER")
    if not build:
        return "mz-tf-test-rg", "mz-tf-test"
    job = hashlib.sha256(os.environ["BUILDKITE_JOB_ID"].encode()).hexdigest()[:5]
    prefix = f"mzci-{build}-{job}"
    return f"{prefix}-rg", prefix


def azure_group_subscription(
    path: Path, resource_group: str, env: dict[str, str]
) -> str | None:
    """Return the subscription of this run's resource group, if recorded."""
    # A partial apply can leave a resource group without any root outputs.
    try:
        state = json.loads(
            spawn.capture(["terraform", "state", "pull"], cwd=path, env=env)
        )
    except (subprocess.CalledProcessError, json.JSONDecodeError):
        return None
    for resource in state.get("resources", []):
        if (
            resource.get("module")
            or resource.get("type") != "azurerm_resource_group"
            or resource.get("name") != "materialize"
        ):
            continue
        for instance in resource.get("instances", []):
            group_id = instance.get("attributes", {}).get("id") or ""
            match = re.fullmatch(
                rf"/subscriptions/([^/]+)/resourceGroups/{re.escape(resource_group)}",
                group_id,
                re.IGNORECASE,
            )
            if match:
                return match[1]
    return None


def delete_azure_resource_groups(
    resource_group: str, subscription: str, env: dict[str, str]
) -> None:
    """Requests deletion of the run's resource group and its AKS node resource
    groups, whatever `terraform destroy` left behind.

    Everything a run creates lives in these groups, so this cleans up even
    when resources fell out of Terraform state. The AKS node groups
    (MC_<group>_*) go first: deleting the parent does not always cascade to
    them, and their NICs can block the parent's subnet deletion. Deletions are
    submitted with --no-wait, because Azure finishes an accepted deletion
    server-side even if this job is killed before it completes.
    """
    scope = ["--subscription", subscription]
    groups = spawn.capture(
        [
            "az",
            "group",
            "list",
            *scope,
            "--query",
            f"[?starts_with(name, 'MC_{resource_group}_')].name",
            "--output",
            "tsv",
        ],
        env=env,
    ).split()
    failed = []
    for group in [*groups, resource_group]:
        try:
            exists = spawn.capture(
                ["az", "group", "exists", *scope, "--name", group], env=env
            ).strip()
            if exists != "true":
                continue
            print(f"--- Requesting deletion of resource group {group}")
            spawn.runv(
                [
                    "az",
                    "group",
                    "delete",
                    *scope,
                    "--name",
                    group,
                    "--yes",
                    "--no-wait",
                ],
                env=env,
            )
        except subprocess.CalledProcessError:
            failed.append(group)
    assert not failed, f"Could not request deletion of resource groups {failed}"


def workflow_azure_temporary(c: Composition, parser: WorkflowArgumentParser) -> None:
    add_arguments_temporary_test(parser)
    args = parser.parse_args()

    tag = get_tag(args.tag)
    if args.setup:
        check_deployable(tag)
    path = MZ_ROOT / "test" / "terraform" / "azure-temporary"
    state = State(path, "aks_cluster_endpoint")
    resource_group, name_prefix = azure_run_names()

    spawn.runv(
        [
            "bin/ci-builder",
            "run",
            "stable",
            "uv",
            "venv",
            "--clear",
            str(path / "venv"),
        ],
    )
    venv_env = os.environ.copy()
    venv_env["PATH"] = f"{path/'venv'/'bin'}:{os.getenv('PATH')}"
    venv_env["VIRTUAL_ENV"] = str(path / "venv")
    # Every terraform invocation, including the cleanup pass's destroy, must
    # see the same names.
    venv_env["TF_VAR_resource_group_name"] = resource_group
    venv_env["TF_VAR_name_prefix"] = name_prefix
    spawn.runv(
        ["uv", "pip", "install", "-r", "requirements.txt", "--prerelease=allow"],
        cwd=path,
        env=venv_env,
    )

    if os.getenv("CI"):
        username = os.getenv("AZURE_SERVICE_ACCOUNT_USERNAME")
        password = os.getenv("AZURE_SERVICE_ACCOUNT_PASSWORD")
        tenant = os.getenv("AZURE_SERVICE_ACCOUNT_TENANT")
        assert username, "AZURE_SERVICE_ACCOUNT_USERNAME has to be set"
        assert password, "AZURE_SERVICE_ACCOUNT_PASSWORD has to be set"
        assert tenant, "AZURE_SERVICE_ACCOUNT_TENANT has to be set"
        login = subprocess.run(
            [
                "az",
                "login",
                "--service-principal",
                "--username",
                username,
                "--password",
                password,
                "--tenant",
                tenant,
            ],
            env=venv_env,
        )
        # CalledProcessError would include the password in the command line.
        if login.returncode:
            raise UIError("az login failed")

    mz_debug_build_thread: threading.Thread | None = None
    try:
        if args.run_mz_debug:
            mz_debug_build_thread = build_mz_debug_async()

        vars = [
            "-var",
            f"operator_version={get_operator_version()}",
        ]
        if args.orchestratord_override:
            vars += [
                "-var",
                f"orchestratord_version={get_tag(tag)}",
            ]

        pass_license_key(venv_env)

        vars += [
            "-var",
            f"environmentd_version={tag}",
        ]

        if args.setup:
            print("--- Setup")
            spawn.runv(
                ["helm", "package", "../../../misc/helm-charts/operator/"],
                cwd=path,
            )
            spawn.runv(["terraform", "init"], cwd=path, env=venv_env)
            spawn.runv(["terraform", "validate"], cwd=path, env=venv_env)
            spawn.runv(["terraform", "plan", *vars], cwd=path, env=venv_env)
            try:
                run_terraform(["apply", "-auto-approve", *vars], cwd=path, env=venv_env)
            except subprocess.CalledProcessError:
                print("terraform apply failed, retrying")
                run_terraform(["apply", "-auto-approve", *vars], cwd=path, env=venv_env)

        aks_cluster = json.loads(
            spawn.capture(
                ["terraform", "output", "-json", "aks_cluster"], cwd=path, env=venv_env
            ).strip()
        )
        resource_group_name = spawn.capture(
            ["terraform", "output", "-raw", "resource_group_name"],
            cwd=path,
            env=venv_env,
        ).strip()

        subscription = azure_group_subscription(path, resource_group_name, venv_env)
        if not subscription:
            raise UIError(
                "could not verify the cluster subscription in Terraform state"
            )
        spawn.runv(
            [
                "az",
                "aks",
                "get-credentials",
                "--subscription",
                subscription,
                "--overwrite-existing",
                "--resource-group",
                resource_group_name,
                "--name",
                aks_cluster["name"],
            ],
            env=venv_env,
        )

        if args.setup:
            state.kubectl_setup()
            print("--- Waiting for environmentd pod to be ready...")
            for i in range(60):
                try:
                    ready = spawn.capture(
                        [
                            "kubectl",
                            "get",
                            "pods",
                            "-l",
                            "app=environmentd",
                            "-n",
                            "materialize-environment",
                            "-o",
                            "jsonpath={.items[0].status.conditions[?(@.type=='Ready')].status}",
                        ],
                        cwd=path,
                    ).strip()
                    if ready == "True":
                        print("environmentd pod is ready!")
                        break
                except subprocess.CalledProcessError:
                    pass
                time.sleep(5)
            else:
                print("Warning: Timed out waiting for environmentd to be ready")

        if args.test:
            state.test(c, tag, args.run_testdrive_files, args.files)
    finally:
        state.cleanup()

        if args.run_mz_debug:
            assert mz_debug_build_thread
            mz_debug_build_thread.join()
            run_mz_debug(env=venv_env)

        if args.cleanup:
            subscription = azure_group_subscription(path, resource_group, venv_env)
            try:
                state.destroy(env=venv_env)
            finally:
                if subscription:
                    delete_azure_resource_groups(resource_group, subscription, venv_env)
                else:
                    print("Skipping forced group deletion: no matching group in state")
