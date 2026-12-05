# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.


from materialize.mzcompose.service import Service


class SpannerEmulator(Service):
    """The Cloud Spanner emulator: gRPC on 9010, the REST gateway (instance and
    database admin APIs) on 9020.

    NOTE: The image is distroless, with no shell or network tools, so the
    container cannot declare a healthcheck. Testdrive's `spanner-connect`
    retries until the emulator answers, which is the readiness check.
    """

    DEFAULT_PROJECT = "test-project"
    DEFAULT_INSTANCE = "test-instance"
    DEFAULT_DATABASE = "test-db"

    def __init__(
        self,
        name: str = "spanner-emulator",
        # renovate: datasource=docker depName=gcr.io/cloud-spanner-emulator/emulator versioning=docker
        image: str = "gcr.io/cloud-spanner-emulator/emulator:1.5.59@sha256:5f71fecd6330211789b75065ade9587d67b3a6b4678e7e5408e42c22f778c63e",
        # The emulator retires each change stream partition after a random
        # 20 to 40 seconds by default, splitting, merging or moving it. A value
        # X makes that X to 2X seconds, to exercise partition churn faster.
        partition_token_alive_seconds: int | None = None,
        ports: list[int | str] = [9010, 9020],
        allow_host_ports: bool = False,
    ) -> None:
        command = ["./gateway_main", "--hostname", "0.0.0.0"]
        if partition_token_alive_seconds is not None:
            command.append(
                f"--override_change_stream_partition_token_alive_seconds={partition_token_alive_seconds}"
            )
        super().__init__(
            name=name,
            config={
                "image": image,
                "ports": ports,
                "allow_host_ports": allow_host_ports,
                "command": command,
            },
        )
