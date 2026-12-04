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

from materialize.mzcompose.composition import (
    Composition,
    Service,
    WorkflowArgumentParser,
)
from materialize.mzcompose.helpers import source_sdk
from materialize.mzcompose.services.clusterd import Clusterd
from materialize.mzcompose.services.spanner_emulator import SpannerEmulator
from materialize.mzcompose.services.testdrive import Testdrive

UPSTREAM = ["spanner-emulator"]

SERVICES = [
    source_sdk.materialized("spanner"),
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

    source_sdk.run_sharded(c, process)


def workflow_cdc(c: Composition, parser: WorkflowArgumentParser) -> None:
    """Run the top-level .td files, each after setup/setup.td."""
    source_sdk.cdc(c, parser, UPSTREAM)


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
    source_sdk.restart_clusterd(c, "spanner_cluster", UPSTREAM)


def workflow_restart_materialized(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """Kill environmentd and its replicas repeatedly while transactions
    commit."""
    source_sdk.restart_materialized(c, UPSTREAM)
