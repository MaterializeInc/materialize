# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Serves a `Connector` over the `materialize.source.v1` protocol.

The protocol's comments own its rules.
"""

import asyncio
import contextlib
import hmac
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import TypeVar

import grpc

from materialize_source_sdk._proto import source_pb2 as pb
from materialize_source_sdk._proto import source_pb2_grpc as pb_grpc
from materialize_source_sdk.connector import Connector, Reader, StreamEnd
from materialize_source_sdk.convert import (
    config_from_json,
    discovery_to_proto,
    error_to_proto,
    info_to_proto,
    reader_from_proto,
)
from materialize_source_sdk.errors import ConnectorError, ContractViolation
from materialize_source_sdk.testing import Upstream, UpstreamServicer
from materialize_source_sdk.types import OpenRequest, SnapshotTable
from materialize_source_sdk.writers import (
    MAX_MESSAGE_BYTES,
    ChangeWriter,
    SnapshotWriter,
)

VERSION = 1
"""The protocol revision this server speaks."""

VERSION_HEADER = "materialize-protocol-version"

logger = logging.getLogger(__name__)

T = TypeVar("T")
E = TypeVar("E", pb.SnapshotResponse, pb.StreamResponse)

# Events buffered between the connector and the transport. A full buffer
# blocks the connector's next writer call.
_BUFFER = 16

# A kept reader with no call in flight for this long is closed. While
# Materialize uses a reader, it probes the reader's frontier every second or so.
_IDLE_SECONDS = 300.0


def _error(e: BaseException) -> pb.Error:
    match e:
        case ConnectorError():
            return error_to_proto(e)
        case ContractViolation():
            return error_to_proto(
                ConnectorError.internal(f"connector broke the contract: {e}")
            )
        case OSError():
            return error_to_proto(
                ConnectorError.transient(f"connector raised {type(e).__name__}: {e}")
            )
        case _:
            logger.error("connector raised an unexpected exception", exc_info=e)
            return error_to_proto(
                ConnectorError.internal(
                    f"connector raised {type(e).__name__}: {e}",
                    hint="This is a bug in the connector.",
                )
            )


async def _run(call: Callable[[], Awaitable[T]]) -> tuple[T | None, pb.Error | None]:
    try:
        return await call(), None
    except Exception as e:
        return None, _error(e)


class _Guard:
    """Checks a call's credentials and protocol version."""

    def __init__(self, token: str | None) -> None:
        self._authorization = f"Bearer {token}".encode() if token else None

    async def check(
        self, context: grpc.aio.ServicerContext, versioned: bool = True
    ) -> None:
        metadata = {k: v for k, v in context.invocation_metadata() or ()}
        if self._authorization is not None:
            given = metadata.get("authorization", "")
            given = given.encode() if isinstance(given, str) else given
            if not hmac.compare_digest(given, self._authorization):
                await context.abort(
                    grpc.StatusCode.UNAUTHENTICATED, "missing or wrong token"
                )
        if versioned and metadata.get(VERSION_HEADER) != str(VERSION):
            await context.abort(
                grpc.StatusCode.FAILED_PRECONDITION,
                f"this server speaks protocol version {VERSION} only, "
                "so negotiate with Info first",
            )


class _Kept:
    """The reader the server keeps for one id, opened by the id's first call."""

    def __init__(self, connector: Connector, request: OpenRequest) -> None:
        self.request = request
        self.reader: Reader | None = None
        self.calls = 0
        self.idle_since = time.monotonic()
        self._connector = connector
        self._opening = asyncio.Lock()

    async def open(self) -> Reader:
        async with self._opening:
            if self.reader is None:
                self.reader = await self._connector.open(self.request)
            return self.reader

    async def call(self, call: Callable[[Reader], Awaitable[T]]) -> T:
        return await call(await self.open())


class _Servicer(pb_grpc.SourceConnectorServicer):
    def __init__(self, connector: Connector, guard: _Guard) -> None:
        self._connector = connector
        self._guard = guard
        # Running connector tasks, which asyncio holds only weakly.
        self._tasks: set[asyncio.Task[None]] = set()
        self._readers: dict[bytes, _Kept] = {}

    async def Info(self, request, context):
        await self._guard.check(context, versioned=False)
        supported = request.min_version <= VERSION <= request.max_version
        return pb.InfoResponse(
            version=VERSION if supported else 0,
            info=info_to_proto(self._connector.info()),
        )

    async def CheckConnection(self, request, context):
        await self._guard.check(context)
        _, error = await _run(self._connector.check_connection)
        return pb.CheckConnectionResponse(error=error)

    async def Discover(self, request, context):
        await self._guard.check(context)
        config = config_from_json(request.config_json)
        discovery, error = await _run(lambda: self._connector.discover(config))
        if discovery is None:
            return pb.DiscoverResponse(error=error)
        return discovery_to_proto(discovery)

    async def UpstreamFrontier(self, request, context):
        await self._guard.check(context)
        config = config_from_json(request.config_json)
        frontier, error = await _run(lambda: self._connector.upstream_frontier(config))
        return pb.UpstreamFrontierResponse(error=error, frontier=frontier or 0)

    async def Open(self, request, context):
        await self._guard.check(context)
        async with self._reader(request.reader, context) as kept:
            _, error = await _run(kept.open)
        return pb.OpenResponse(error=error)

    async def ReaderFrontier(self, request, context):
        await self._guard.check(context)
        async with self._reader(request.reader, context) as kept:
            frontier, error = await _run(
                lambda: kept.call(lambda r: r.upstream_frontier())
            )
        return pb.ReaderFrontierResponse(error=error, frontier=frontier or 0)

    async def Committed(self, request, context):
        await self._guard.check(context)
        async with self._reader(request.reader, context) as kept:
            _, error = await _run(
                lambda: kept.call(lambda r: r.committed(request.frontier))
            )
        return pb.CommittedResponse(error=error)

    async def Revalidate(self, request, context):
        await self._guard.check(context)
        async with self._reader(request.reader, context) as kept:
            _, error = await _run(lambda: kept.call(lambda r: r.revalidate()))
        return pb.RevalidateResponse(error=error)

    async def Snapshot(self, request, context):
        await self._guard.check(context)
        async with self._reader(request.reader, context) as kept:
            tables = {t.id: t for t in kept.request.tables}
            requested = [SnapshotTable(t.table, t.frontier) for t in request.tables]
            if any(r.table not in tables for r in requested):
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    "snapshot of a table that is not a reader table",
                )

            def make(emit: Callable[[pb.SnapshotResponse], Awaitable[None]]):
                writer = SnapshotWriter(tables, requested, emit)

                async def work() -> None:
                    await kept.call(lambda r: r.snapshot(requested, writer))
                    writer.returned()

                return writer, work

            async for event in self._events(
                make,
                request.heartbeat_millis,
                heartbeat=lambda: pb.SnapshotResponse(heartbeat=pb.Heartbeat()),
                end=lambda: pb.SnapshotResponse(end=pb.SnapshotEnd()),
                error=lambda e: pb.SnapshotResponse(error=e),
            ):
                yield event

    async def Stream(self, request, context):
        await self._guard.check(context)
        async with self._reader(request.reader, context) as kept:
            tables = {t.id: t for t in kept.request.tables}

            def make(emit: Callable[[pb.StreamResponse], Awaitable[None]]):
                writer = ChangeWriter(tables, request.from_frontier, emit)

                async def work() -> None:
                    end = await kept.call(
                        lambda r: r.stream(request.from_frontier, writer)
                    )
                    if end is not StreamEnd.UPSTREAM_CLOSED:
                        raise ConnectorError.internal(
                            f"Reader.stream returned {end!r}, which is not a StreamEnd",
                            hint="A stream that is caught up must wait for new changes.",
                        )

                return writer, work

            closed = pb.StreamEnd(reason=pb.STREAM_END_REASON_UPSTREAM_CLOSED)
            async for event in self._events(
                make,
                request.heartbeat_millis,
                heartbeat=lambda: pb.StreamResponse(heartbeat=pb.Heartbeat()),
                end=lambda: pb.StreamResponse(end=closed),
                error=lambda e: pb.StreamResponse(error=e),
            ):
                yield event

    @contextlib.asynccontextmanager
    async def _reader(
        self, ref: pb.ReaderRef, context: grpc.aio.ServicerContext
    ) -> AsyncIterator[_Kept]:
        """The reader `ref` names, which counts as in use until the block
        ends."""
        await self._close_idle()
        kept = self._readers.get(ref.id)
        if kept is None:
            if not ref.HasField("reader"):
                await context.abort(grpc.StatusCode.NOT_FOUND, "unknown reader")
            request = await self._open_request(ref.reader, context)
            kept = self._readers[ref.id] = _Kept(self._connector, request)
        kept.calls += 1
        try:
            yield kept
        finally:
            kept.calls -= 1
            kept.idle_since = time.monotonic()

    async def _close_idle(self) -> None:
        cutoff = time.monotonic() - _IDLE_SECONDS
        idle = [
            key
            for key, kept in self._readers.items()
            if kept.calls == 0 and kept.idle_since < cutoff
        ]
        # Removed before the first await, so no call can pick one up.
        for kept in [self._readers.pop(key) for key in idle]:
            if kept.reader is not None:
                try:
                    await kept.reader.close()
                except Exception:
                    logger.exception("closing an idle reader failed")

    async def _open_request(
        self, reader: pb.Reader, context: grpc.aio.ServicerContext
    ) -> OpenRequest:
        try:
            return reader_from_proto(reader)
        except (ValueError, KeyError) as e:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(e))
            raise

    async def _events(
        self,
        make: Callable[
            [Callable[[E], Awaitable[None]]],
            tuple[SnapshotWriter | ChangeWriter, Callable[[], Awaitable[None]]],
        ],
        heartbeat_millis: int,
        heartbeat: Callable[[], E],
        end: Callable[[], E],
        error: Callable[[pb.Error], E],
    ) -> AsyncIterator[E]:
        """Runs the connector's work in a task and yields its events, then
        one terminal event."""
        queue: asyncio.Queue[tuple[E, bool]] = asyncio.Queue(maxsize=_BUFFER)

        async def emit(event: E) -> None:
            await queue.put((event, False))

        writer, work = make(emit)

        async def run() -> None:
            try:
                await work()
                terminal = end()
            except Exception as e:
                terminal = error(_error(e))
            # A violation the connector caught still ends the call.
            if writer.violation is not None:
                terminal = error(_error(writer.violation))
            await queue.put((terminal, True))

        task = asyncio.create_task(run())
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        interval = heartbeat_millis / 1000 if heartbeat_millis else None
        try:
            while True:
                try:
                    event, last = await asyncio.wait_for(queue.get(), interval)
                except TimeoutError:
                    yield heartbeat()
                    continue
                yield event
                if last:
                    return
        finally:
            # Materialize cancelled the call, or it ended. Either way the
            # connector must stop writing.
            task.cancel()


async def serve_async(
    connector: Connector,
    port: int,
    *,
    host: str = "127.0.0.1",
    token: str | None = None,
    credentials: grpc.ServerCredentials | None = None,
    upstream: Upstream | None = None,
) -> None:
    """Serves `connector` until cancelled.

    `token`, if set, is the bearer token every call must carry. `credentials`
    enables TLS. Without it the server speaks plaintext, which Materialize
    accepts only in unsafe mode. `upstream`, if set, is also served as the
    conformance suite's control service. Prints `listening on HOST:PORT` once
    the server accepts calls, with the bound port if `port` is 0.
    """
    options = [
        ("grpc.max_send_message_length", MAX_MESSAGE_BYTES),
        ("grpc.max_receive_message_length", MAX_MESSAGE_BYTES),
    ]
    server = grpc.aio.server(options=options)
    guard = _Guard(token)
    pb_grpc.add_SourceConnectorServicer_to_server(_Servicer(connector, guard), server)
    if upstream is not None:
        servicer = UpstreamServicer(upstream, lambda c: guard.check(c, versioned=False))
        pb_grpc.add_ConformanceUpstreamServicer_to_server(servicer, server)
    address = f"{host}:{port}"
    if credentials is None:
        bound = server.add_insecure_port(address)
    else:
        bound = server.add_secure_port(address, credentials)
    await server.start()
    print(f"listening on {host}:{bound}", flush=True)
    try:
        await server.wait_for_termination()
    finally:
        await server.stop(grace=None)


def serve(
    connector: Connector,
    port: int,
    *,
    host: str = "127.0.0.1",
    token: str | None = None,
    credentials: grpc.ServerCredentials | None = None,
    upstream: Upstream | None = None,
) -> None:
    """Serves `connector` until interrupted, as `serve_async` does."""
    asyncio.run(
        serve_async(
            connector,
            port,
            host=host,
            token=token,
            credentials=credentials,
            upstream=upstream,
        )
    )
