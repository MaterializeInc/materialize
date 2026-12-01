# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""
Power loss of the materialized emulator image as users run it, without the
settings the Materialized service overrides (such as --environment-id). /mzdata
is on LazyFS, so killing the container loses every write that was not fsynced.
"""

from materialize.mzcompose.composition import Composition
from materialize.mzcompose.service import Service

SERVICES = [
    Service(
        "materialized",
        {
            "mzbuild": "materialized-lazyfs",
            "devices": ["/dev/fuse"],
            "cap_add": ["SYS_ADMIN"],
            # LazyFS's backing directory, see lazyfs-entrypoint.sh.
            "volumes": ["mzdata:/mzdata", "mzdata:/mzdata-lazyfs"],
            "ports": [6875],
            "healthcheck": {
                "test": ["CMD", "curl", "-f", "localhost:6878/api/readyz"],
                "interval": "1s",
                "start_period": "600s",
            },
        },
    ),
]


def workflow_default(c: Composition) -> None:
    # In CI, `mzcompose run` leaves images to Docker Compose, which cannot pull
    # the unpublished materialized-lazyfs image.
    c.dependencies.acquire()
    c.up("materialized")
    c.sql("CREATE TABLE t (x int)")
    c.sql("INSERT INTO t VALUES (1)")
    c.kill("materialized")
    c.up("materialized")
    assert c.sql_query("SELECT x FROM t", reuse_connection=False) == [(1,)]
