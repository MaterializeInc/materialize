# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

from materialize.mzcompose.service import (
    Service,
    ServiceConfig,
)


class PolarisBootstrap(Service):
    def __init__(
        self,
        name: str = "polaris-bootstrap",
        image: str = "apache/polaris-admin-tool",
        # renovate: datasource=docker depName=apache/polaris-admin-tool versioning=docker
        tag: str = "1.9.1@sha256:813fddcd6e335e31e754d50fd47c3a3fb3e7fbbd20f015556a45990152c57e56",
        environment: list[str] = [
            "POLARIS_BOOTSTRAP_CREDENTIALS=POLARIS,root,root",
            "POLARIS_PERSISTENCE_TYPE=relational-jdbc",
            "QUARKUS_DATASOURCE_USERNAME=postgres",
            "QUARKUS_DATASOURCE_PASSWORD=postgres",
            "QUARKUS_DATASOURCE_JDBC_URL=jdbc:postgresql://postgres:5432/polaris",
            "POLARIS_PERSISTENCE_RELATIONAL_JDBC_MAX_RETRIES=5",
            "POLARIS_PERSISTENCE_RELATIONAL_JDBC_INITIAL_DELAY_IN_MS=100",
            "POLARIS_PERSISTENCE_RELATIONAL_JDBC_MAX_DURATION_IN_MS=5000",
        ],
    ):
        config: ServiceConfig = {
            "image": f"{image}:{tag}",
            "environment": environment,
            "command": [
                "bootstrap",
                "--realm",
                "POLARIS",
                "--credential",
                "POLARIS,root,root",
            ],
            "depends_on": {"postgres": {"condition": "service_started"}},
        }
        super().__init__(name, config)


class Polaris(Service):
    def __init__(
        self,
        name: str = "polaris",
        image: str = "apache/polaris",
        # Fails with 1.1.0-incubating. Releases from 1.4.0 on drop the
        # `-incubating` suffix, so keep this tag in sync with the admin tool's.
        # renovate: datasource=docker depName=apache/polaris versioning=docker
        tag: str = "1.9.1@sha256:f2a9a03f4e6ef40045c629bbd0d83d404f638e5900759438f5f4b6711a93d61c",
        # 8181: api port, 8182: management port
        ports: list[str | int] = [8181, 8182],
        environment: list[str] = [
            "QUARKUS_DATASOURCE_USERNAME=postgres",
            "QUARKUS_DATASOURCE_PASSWORD=postgres",
            "QUARKUS_DATASOURCE_JDBC_URL=jdbc:postgresql://postgres:5432/polaris",
            "POLARIS_PERSISTENCE_TYPE=relational-jdbc",
            "POLARIS_PERSISTENCE_RELATIONAL_JDBC_MAX_RETRIES=5",
            "POLARIS_PERSISTENCE_RELATIONAL_JDBC_INITIAL_DELAY_IN_MS=100",
            "POLARIS_PERSISTENCE_RELATIONAL_JDBC_MAX_DURATION_IN_MS=5000",
            "POLARIS_BOOTSTRAP_CREDENTIALS=POLARIS,root,root",
            'polaris.features."ALLOW_INSECURE_STORAGE_TYPES"=true',
            'polaris.features."SUPPORTED_CATALOG_STORAGE_TYPES"=["FILE","S3","GCS","AZURE"]',
            "polaris.readiness.ignore-severe-issues=true",
            "AWS_REGION=minio",
        ],
        extra_environment: list[str] = [],
    ) -> None:
        config: ServiceConfig = {
            "image": f"{image}:{tag}",
            "ports": ports,
            "environment": [
                # The default heap limit of 80% of host RAM can crowd out other services.
                "JAVA_OPTS_APPEND=-Xmx2g",
                *environment,
                *extra_environment,
            ],
            "depends_on": {
                "polaris-bootstrap": {"condition": "service_completed_successfully"},
                "postgres": {"condition": "service_started"},
            },
            "healthcheck": {
                "test": [
                    "CMD",
                    "curl",
                    "--fail",
                    "http://localhost:8182/q/health/live",
                ],
                "interval": "1s",
                "timeout": "5s",
                "retries": 10,
                # The Quarkus JVM plus its JDBC connection to Postgres can take
                # well over a minute to start listening on the management port
                # when the CI host is under heavy load (every container starting
                # at once). A short start_period made `docker compose up --wait`
                # declare Polaris unhealthy, which triggered an `up` retry that
                # re-ran polaris-bootstrap and failed with "realm already
                # bootstrapped" (exit 3). Give Polaris generous time to come up
                # so it reliably passes its health check on the first attempt.
                "start_period": "120s",
            },
        }
        super().__init__(name, config)
