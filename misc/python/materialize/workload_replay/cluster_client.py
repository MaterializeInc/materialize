# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Run replay inside the temporary cluster without Kubernetes credentials."""

import json
import random
import time
from collections.abc import Generator
from contextlib import contextmanager
from itertools import count
from pathlib import Path
from typing import Any

from materialize.mzcompose.composition import Composition
from materialize.workload_replay import qualification as q
from materialize.workload_replay.kubernetes import operator_cluster_sql
from materialize.workload_replay.util import load_workload


class ClusterServices(Composition):
    """Use the composition SQL helpers with in-cluster services."""

    def __init__(self, environmentd: str):
        self.conns = {}
        self.environmentd = environmentd

    def host(self, service: str) -> str:
        return self.environmentd if service == "materialized" else service

    def port(self, service: str, private_port: int | str) -> int:
        return int(private_port)

    def default_port(self, service: str) -> int:
        return {"postgres": 5432, "kafka": 9092, "schema-registry": 8081}[service]


@contextmanager
def _connect(ip: str) -> Generator[ClusterServices]:
    c = ClusterServices(ip)
    try:
        with q.catalog_connection(c) as conn:
            print(conn.execute("SELECT mz_version()").fetchone())
        yield c
    finally:
        for connection in c.conns.values():
            connection.close()


_sequence = count()


def _request(action: str, payload: Any = None) -> Any:
    # Each barrier has its own files. Reconnecting kubectl can repeat a read
    # or a reply without advancing the client twice.
    seq = next(_sequence)
    temp = Path("request.tmp")
    temp.write_text(json.dumps((action, payload)))
    temp.rename(f"request-{seq}")
    response = Path(f"response-{seq}")
    while not response.exists():
        time.sleep(0.2)
    return json.loads(response.read_text())


def run(
    capture: str, ip: str, scale: float, runtime: int, factor: float, seed: str
) -> None:
    random.seed(seed)
    workload = load_workload(Path(capture))
    for cluster in workload["clusters"].values():
        cluster["create_sql"] = operator_cluster_sql(cluster["create_sql"])

    with _connect(ip) as c:
        catalog = q.prepare_catalog(c, workload, None, factor, scale, external=True)
    if scale == 1 and workload.get("settings", {}).get("large"):
        assert catalog.sizes["items"] >= 30_000, catalog.sizes

    with _connect(_request("restart")) as leader:
        with q.upgrade_churn(
            leader, "materialized", catalog.baseline_failures
        ) as promoting:
            candidate = _request("upgrade")
            q.check_coordinator(
                leader, "materialized", deferred=catalog.baseline_failures
            )
            previous = q.check_coordinator(ClusterServices(candidate), "materialized")
            promoting.set()
            promoted = _request("promote")
    with _connect(promoted) as current:
        _request("ready")
        q.replay_promoted(
            current,
            workload,
            runtime,
            catalog,
            lambda replicas: _request("check", replicas),
            previous=previous,
        )


if __name__ == "__main__":
    run(**json.loads(Path("input.json").read_bytes()))
