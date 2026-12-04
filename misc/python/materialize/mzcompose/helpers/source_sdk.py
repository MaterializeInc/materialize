# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""The Materialize service and workflows of every Source SDK connector's
end-to-end tests, `test/<name>-cdc/mzcompose.py`.

A composition declares its Materialize service with `materialized`, a
`clusterd` service and its upstream's services, and delegates its workflows
here. `upstream` names the upstream's services, which each workflow starts
along with Materialize. See doc/developer/source-sdk.md.
"""

import glob
import threading
from collections.abc import Callable, Sequence

from materialize import buildkite
from materialize.mzcompose.composition import (
    Composition,
    Service,
    WorkflowArgumentParser,
)
from materialize.mzcompose.services.materialized import Materialized


def materialized(connector: str) -> Materialized:
    """Materialize with `connector` enabled, accepting the external clusterd
    that `restart_clusterd` kills."""
    # Testdrive runs ALTER SYSTEM RESET ALL at the start of every file, so the
    # connector gate must be a startup default, not set by a setup file.
    return Materialized(
        support_external_clusterd=True,
        additional_system_parameter_defaults={"enabled_source_connectors": connector},
    )


def default(c: Composition) -> None:
    """Runs every other workflow, sharded across Buildkite jobs. `cdc` runs in
    every job, since it shards its files itself."""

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


def cdc(
    c: Composition, parser: WorkflowArgumentParser, upstream: Sequence[str]
) -> None:
    """Runs the composition's top-level .td files, each after setup/setup.td."""
    parser.add_argument(
        "filter",
        nargs="*",
        default=["*.td"],
        help="limit to only the files matching filter",
    )
    args = parser.parse_args()

    matching_files: list[str] = []
    for filter in args.filter:
        matching_files.extend(glob.glob(filter, root_dir=c.path))
    sharded_files: list[str] = buildkite.shard_list(
        sorted(matching_files), lambda file: file
    )
    print(f"Filter: {args.filter} Files: {sharded_files}")

    c.down(destroy_volumes=True, sanity_restart_mz=False)
    c.up("materialized", *upstream, Service("testdrive", idle=True))

    def run(file: str) -> None:
        c.run_testdrive_files("--max-errors=1", "setup/setup.td", file)

    c.test_parts(sharded_files, run)


def restart_clusterd(c: Composition, cluster: str, upstream: Sequence[str]) -> None:
    """Kills the source's replica repeatedly while transactions commit.
    restart/create-external-cluster.td must create `cluster` on the clusterd
    service."""
    c.down(destroy_volumes=True, sanity_restart_mz=False)
    c.up("materialized", "clusterd", *upstream, Service("testdrive", idle=True))
    c.run_testdrive_files("--max-errors=1", "restart/create-external-cluster.td")

    def restart() -> None:
        c.kill("clusterd")
        c.sleep(3)
        c.up("clusterd")

    _run_restart_workload(c, cluster, restart)


def restart_materialized(c: Composition, upstream: Sequence[str]) -> None:
    """Kills environmentd and its replicas repeatedly while transactions
    commit."""
    c.down(destroy_volumes=True, sanity_restart_mz=False)
    c.up("materialized", *upstream, Service("testdrive", idle=True))

    def restart() -> None:
        c.kill("materialized")
        c.sleep(3)
        c.up("materialized")

    _run_restart_workload(c, "quickstart", restart)


def _run_restart_workload(
    c: Composition, cluster: str, restart: Callable[[], None]
) -> None:
    """Runs restart/workload.td in the background, calls `restart` three times
    while it commits, then checks that every transaction arrived exactly
    once."""
    # Without --no-reset, testdrive would drop the cluster made for clusterd.
    c.run_testdrive_files(
        "--no-reset", "--max-errors=1", f"--var=cluster={cluster}", "restart/setup.td"
    )

    # The workload must write only to the upstream, so it survives Materialize
    # restarts. Exceptions in a thread are lost unless collected.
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
