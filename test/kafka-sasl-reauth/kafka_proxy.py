# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""
TCP proxy for Kafka that adds latency and slows SASL re-authentication.

Every Kafka frame is forwarded `--latency-ms` after it arrives, in both
directions. A re-authentication request, meaning any SaslAuthenticate after the
first on a connection, is held a further `--reauth-delay-ms`, standing in for a
broker that is slow to re-authenticate. Frames never overtake each other, so
the client's later requests on that connection wait behind it, as they would
behind a slow broker.

NOTE: Holding the broker's response instead would be wrong. The broker starts
the new session when it processes the request, the client schedules its next
re-authentication from when the response arrives, and with a delay over 10% of
the session lifetime the broker closes the connection before the client
re-authenticates.

The first-SaslAuthenticate rule assumes PLAIN, which sends one SaslAuthenticate
per authentication. SCRAM sends two.
"""

import argparse
import asyncio
import struct
import time
from collections.abc import Callable
from datetime import UTC, datetime

SASL_AUTHENTICATE = 36


def log(msg: str) -> None:
    print(f"{datetime.now(UTC).isoformat()} {msg}", flush=True)


async def forward(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    latency_s: float,
    extra_delay_s: Callable[[bytes], float],
) -> None:
    """Copies Kafka frames from `reader` to `writer` in order, each delayed by
    `latency_s` plus `extra_delay_s(frame body)`."""
    queue: asyncio.Queue[tuple[float, bytes] | None] = asyncio.Queue()

    async def send() -> None:
        try:
            while (item := await queue.get()) is not None:
                deliver_at, frame = item
                await asyncio.sleep(max(0.0, deliver_at - time.monotonic()))
                writer.write(frame)
                await writer.drain()
        except ConnectionError:
            pass
        finally:
            writer.close()

    sender = asyncio.create_task(send())
    deliver_at = 0.0
    try:
        while True:
            header = await reader.readexactly(4)
            body = await reader.readexactly(struct.unpack(">i", header)[0])
            deliver_at = max(
                deliver_at, time.monotonic() + latency_s + extra_delay_s(body)
            )
            queue.put_nowait((deliver_at, header + body))
    except (asyncio.IncompleteReadError, ConnectionError):
        pass
    queue.put_nowait(None)
    await sender


async def proxy(
    client_reader: asyncio.StreamReader,
    client_writer: asyncio.StreamWriter,
    upstream: tuple[str, int],
    latency_s: float,
    reauth_delay_s: float,
) -> None:
    try:
        broker_reader, broker_writer = await asyncio.open_connection(*upstream)
    except OSError as e:
        log(f"connect to {upstream} failed: {e}")
        client_writer.close()
        return

    peer = client_writer.get_extra_info("peername")
    authentications = 0

    def on_request(body: bytes) -> float:
        nonlocal authentications
        api_key, _, correlation_id = struct.unpack_from(">hhi", body)
        if api_key != SASL_AUTHENTICATE:
            return 0.0
        authentications += 1
        if authentications == 1:
            return 0.0
        log(
            f"{peer} -> {upstream[0]}:{upstream[1]}: holding re-authentication "
            f"request {correlation_id} for {reauth_delay_s:.3f}s"
        )
        return reauth_delay_s

    await asyncio.gather(
        forward(client_reader, broker_writer, latency_s, on_request),
        forward(broker_reader, client_writer, latency_s, lambda _: 0.0),
    )


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--route",
        action="append",
        required=True,
        help="LISTEN_PORT:UPSTREAM_HOST:UPSTREAM_PORT, repeatable",
    )
    parser.add_argument("--latency-ms", type=float, default=0.0)
    parser.add_argument("--reauth-delay-ms", type=float, default=0.0)
    args = parser.parse_args()

    servers = []
    for route in args.route:
        listen_port, host, port = route.split(":")
        upstream = (host, int(port))

        async def handle(
            r: asyncio.StreamReader,
            w: asyncio.StreamWriter,
            upstream: tuple[str, int] = upstream,
        ) -> None:
            await proxy(
                r, w, upstream, args.latency_ms / 1000, args.reauth_delay_ms / 1000
            )

        servers.append(await asyncio.start_server(handle, "0.0.0.0", int(listen_port)))
        log(f"listening on {listen_port}, forwarding to {host}:{port}")
    await asyncio.gather(*(s.serve_forever() for s in servers))


if __name__ == "__main__":
    asyncio.run(main())
