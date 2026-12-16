# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""
Tests the Apache Arrow ADBC PostgreSQL driver against Materialize, and hands
the resulting Arrow tables to DuckDB.
"""

from materialize.mzcompose.composition import Composition
from materialize.mzcompose.service import Service
from materialize.mzcompose.services.materialized import Materialized

SERVICES = [
    Materialized(),
    Service(
        name="adbc",
        config={
            # renovate: datasource=docker depName=python versioning=docker
            "image": "python:3.15.3-trixie@sha256:4150102bd245c4ac13cad52d3ab4f6e9ecfc725283a6b3775fcb00a6934fdeeb",
            "volumes": [
                "../../:/workdir",
            ],
            "environment": [
                "PGHOST=materialized",
            ],
        },
    ),
]


def workflow_default(c: Composition) -> None:
    c.up("materialized")
    c.run("adbc", "/workdir/test/adbc/test.sh")
