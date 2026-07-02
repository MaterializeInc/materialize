# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.


import random

from materialize.mzcompose.service import (
    Service,
)


class Toxiproxy(Service):
    def __init__(
        self,
        name: str = "toxiproxy",
        # renovate: datasource=docker depName=jauderho/toxiproxy versioning=docker
        image: str = "jauderho/toxiproxy:v2.13.0@sha256:0048ec7940d6de555e0157276e9036bd7c29103fe0b8190436860cce4400729b",
        port: int = 8474,
        seed: int = random.randrange(2**63),
        restart: str = "no",
    ) -> None:
        super().__init__(
            name=name,
            config={
                "image": image,
                "command": ["-host=0.0.0.0", f"-seed={seed}"],
                "restart": restart,
                "ports": [port],
                "healthcheck": {
                    "test": ["CMD", "/toxiproxy-cli", "list"],
                    "interval": "1s",
                    "start_period": "30s",
                },
            },
        )
