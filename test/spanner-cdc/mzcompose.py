# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""
Spanner source tests against the Cloud Spanner emulator.
"""

import glob
import threading
from collections.abc import Callable

from materialize import MZ_ROOT, buildkite
from materialize.mzcompose.composition import (
    Composition,
    Service,
    WorkflowArgumentParser,
)
from materialize.mzcompose.services.clusterd import Clusterd
from materialize.mzcompose.services.materialized import Materialized
from materialize.mzcompose.services.spanner_emulator import SpannerEmulator
from materialize.mzcompose.services.testdrive import Testdrive

SERVICES = [
    # Testdrive runs ALTER SYSTEM RESET ALL at the start of every file, so the
    # connector gate must be a startup default, not set by a setup file.
    Materialized(
        support_external_clusterd=True,
        additional_system_parameter_defaults={"enabled_source_connectors": "spanner"},
    ),
    Clusterd(),
    SpannerEmulator(),
    Testdrive(
        entrypoint_extra=[
            "--spanner-emulator-host=spanner-emulator:9010",
            "--spanner-emulator-rest-host=spanner-emulator:9020",
        ],
        default_timeout="120s",
    ),
]


def workflow_default(c: Composition, parser: WorkflowArgumentParser) -> None:
    def process(name: str) -> None:
        if name == "default":
            return
        with c.test_case(name):
            c.workflow(name)

    workflows_with_internal_sharding = ["cdc"]
    sharded_workflows = workflows_with_internal_sharding + buildkite.shard_list(
        sorted([w for w in c.workflows if w not in workflows_with_internal_sharding]),
        lambda w: w,
    )
    print(
        f"Workflows in shard with index {buildkite.get_parallelism_index()}: {sharded_workflows}"
    )
    c.test_parts(sharded_workflows, process)


def workflow_cdc(c: Composition, parser: WorkflowArgumentParser) -> None:
    """Run the top-level .td files, each after setup/setup.td."""
    parser.add_argument(
        "filter",
        nargs="*",
        default=["*.td"],
        help="limit to only the files matching filter",
    )
    args = parser.parse_args()

    matching_files: list[str] = []
    for filter in args.filter:
        matching_files.extend(
            glob.glob(filter, root_dir=MZ_ROOT / "test" / "spanner-cdc")
        )
    sharded_files: list[str] = buildkite.shard_list(
        sorted(matching_files), lambda file: file
    )
    print(f"Filter: {args.filter} Files: {sharded_files}")

    c.down(destroy_volumes=True, sanity_restart_mz=False)
    c.up("materialized", "spanner-emulator", Service("testdrive", idle=True))

    def run(file: str) -> None:
        c.run_testdrive_files("--max-errors=1", "setup/setup.td", file)

    c.test_parts(sharded_files, run)


def workflow_partition_churn(c: Composition, parser: WorkflowArgumentParser) -> None:
    """The write loop of 70-partition-churn.td with partitions retired every 5
    to 10 seconds instead of 20 to 40."""
    with c.override(SpannerEmulator(partition_token_alive_seconds=5)):
        c.down(destroy_volumes=True, sanity_restart_mz=False)
        c.up("materialized", "spanner-emulator", Service("testdrive", idle=True))
        c.run_testdrive_files(
            "--max-errors=1", "setup/setup.td", "70-partition-churn.td"
        )


def workflow_restart_clusterd(c: Composition, parser: WorkflowArgumentParser) -> None:
    """Kill the source's replica repeatedly while transactions commit."""
    c.down(destroy_volumes=True, sanity_restart_mz=False)
    c.up(
        "materialized",
        "clusterd",
        "spanner-emulator",
        Service("testdrive", idle=True),
    )
    c.run_testdrive_files("--max-errors=1", "restart/create-external-cluster.td")

    def restart() -> None:
        c.kill("clusterd")
        c.sleep(3)
        c.up("clusterd")

    run_restart_workload(c, "spanner_cluster", restart)


def workflow_restart_materialized(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """Kill environmentd and its replicas repeatedly while transactions
    commit."""
    c.down(destroy_volumes=True, sanity_restart_mz=False)
    c.up("materialized", "spanner-emulator", Service("testdrive", idle=True))

    def restart() -> None:
        c.kill("materialized")
        c.sleep(3)
        c.up("materialized")

    run_restart_workload(c, "quickstart", restart)


def run_restart_workload(
    c: Composition, cluster: str, restart: Callable[[], None]
) -> None:
    """Run restart/workload.td in the background, call `restart` three times
    while it commits, then check that every transaction arrived exactly once."""
    # Without --no-reset, testdrive would drop the cluster made for clusterd.
    c.run_testdrive_files(
        "--no-reset", "--max-errors=1", f"--var=cluster={cluster}", "restart/setup.td"
    )

    # After connecting, the workload issues only Spanner commands, so it can
    # keep committing while Materialize restarts. Exceptions in a thread are
    # lost unless collected.
    errors: list[BaseException] = []

    def workload() -> None:
        try:
            c.run_testdrive_files(
                "--no-reset",
                "--max-errors=1",
                "--consistency-checks=disable",
                "restart/workload.td",
            )
        except BaseException as e:
            errors.append(e)

    thread = threading.Thread(target=workload)
    thread.start()
    for _ in range(3):
        c.sleep(15)
        restart()
    thread.join()
    if errors:
        raise errors[0]

    c.run_testdrive_files("--no-reset", "--max-errors=1", "restart/verify.td")
