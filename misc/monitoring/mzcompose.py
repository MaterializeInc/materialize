# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

from materialize import MZ_ROOT
from materialize.mzcompose.composition import Composition
from materialize.mzcompose.service import Service

SERVICES = [
    Service(
        "prometheus",
        {
            # renovate: datasource=docker depName=prom/prometheus versioning=docker
            "image": "prom/prometheus:v3.16.0@sha256:e04987641b57704f408e31f6373ba4138ecf27cb4a165d24aabb6c38fddd0f06",
            "ports": ["9090:9090"],
            "volumes": [
                "./prometheus.yml:/etc/prometheus/prometheus.yml",
                "../../mzdata/prometheus:/mnt/services",
            ],
            "command": [
                "--config.file=/etc/prometheus/prometheus.yml",
                "--web.enable-remote-write-receiver",
            ],
            "extra_hosts": ["host.docker.internal:host-gateway"],
            "allow_host_ports": True,
        },
    ),
    Service(
        "tempo",
        {
            # renovate: datasource=docker depName=grafana/tempo versioning=docker
            "image": "grafana/tempo:2.10.10@sha256:12b0820f13ffa10ce956b6e9acc3b03f3cffded99109be6cc09d106fe56e5d38",
            "ports": ["4317:4317", "3200:3200"],
            "volumes": [
                "./tempo.yml:/etc/tempo.yml",
                "../../mzdata/tempo:/tmp/tempo",
            ],
            "command": ["-config.file=/etc/tempo.yml"],
            "user": "root",
            "allow_host_ports": True,
        },
    ),
    Service(
        "grafana",
        {
            # renovate: datasource=docker depName=grafana/grafana versioning=docker
            "image": "grafana/grafana:13.3.2@sha256:81556409ba48b2b922e0adb69a2511337d8ba7578f11962eefa6149a2d815101",
            "ports": ["3000:3000"],
            "environment": [
                "GF_AUTH_ANONYMOUS_ENABLED=true",
                "GF_AUTH_ANONYMOUS_ORG_ROLE=Admin",
            ],
            "volumes": [
                "./grafana/datasources:/etc/grafana/provisioning/datasources",
            ],
            "allow_host_ports": True,
        },
    ),
]


def workflow_default(c: Composition) -> None:
    # Create the `mzdata/prometheus|tempo` directories that will be bind mounted into
    # the containers before invoking Docker Compose, since otherwise the Docker daemon
    # will create the directory as root, and `environmentd` won't be able to write to them.
    (MZ_ROOT / "mzdata" / "prometheus").mkdir(parents=True, exist_ok=True)
    (MZ_ROOT / "mzdata" / "tempo").mkdir(parents=True, exist_ok=True)
    c.up()
    print(f"Prometheus running at http://localhost:{c.default_port('prometheus')}")
    print(f"Tempo running at http://localhost:{c.default_port('tempo')}")
    print(f"Grafana running at http://localhost:{c.default_port('grafana')}")
