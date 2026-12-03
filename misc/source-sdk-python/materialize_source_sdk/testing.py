# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Hooks for running the conformance suite against a connector.

The suite in the `mz-source-sdk` crate drives an upstream through the
`ConformanceUpstream` service while it reads the connector through
Materialize's side of the protocol. Implement `Upstream` for a test upstream
and pass it to `serve`. Never serve it in production: it changes upstream
data.
"""

import abc
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass

import grpc

from materialize_source_sdk._proto import source_pb2 as pb
from materialize_source_sdk._proto import source_pb2_grpc as pb_grpc
from materialize_source_sdk.convert import (
    column_from_proto,
    decode_row,
    encode_row,
    table_desc_from_proto,
    table_ref_from_proto,
)
from materialize_source_sdk.types import ChangeKind, Column, Row, TableDesc, TableRef


@dataclass(frozen=True)
class Mutation:
    """A change to `table`, whose values are in `table.columns`, or in its key
    columns for `DELETE`."""

    table: TableDesc
    kind: ChangeKind
    values: tuple[object, ...]


class Upstream(abc.ABC):
    """An upstream the suite can change and inspect, mirroring
    `testkit::Upstream`. Raise `NotImplementedError` from an optional method
    the upstream cannot support, and the suite skips the checks that need it.
    Any other exception fails the check.
    """

    @abc.abstractmethod
    async def apply(self, txn: Sequence[Mutation]) -> None:
        """Applies `txn` as one upstream transaction."""

    @abc.abstractmethod
    async def read_table(self, table: TableDesc) -> list[Row]:
        """Reads the current contents of `table`, independently of the
        connector, as rows of `table.columns`."""

    async def apply_tied(self, txns: Sequence[Sequence[Mutation]]) -> None:
        """Applies each of `txns` as its own transaction, in order, such that
        the connector reports all of them at one offset."""
        raise NotImplementedError

    async def add_column(self, table: TableRef, column: Column) -> None:
        """Appends a nullable column to `table`. Existing rows hold null."""
        raise NotImplementedError

    async def drop_column(self, table: TableRef, column: str) -> None:
        """Drops the column named `column`, which is not part of a key."""
        raise NotImplementedError

    async def drop_table(self, table: TableRef) -> None:
        raise NotImplementedError

    async def fail_reads(self, reads: int) -> None:
        """Makes the connector's next `reads` reads from the upstream fail the
        way a lost connection would. Zero disarms faults not yet spent."""
        raise NotImplementedError


def _mutation(msg: pb.Mutation) -> Mutation:
    table = table_desc_from_proto(msg.table)
    match msg.WhichOneof("kind"):
        case "upsert":
            return Mutation(table, ChangeKind.UPSERT, decode_row(msg.upsert))
        case "delete":
            return Mutation(table, ChangeKind.DELETE, decode_row(msg.delete))
        case "insert":
            return Mutation(table, ChangeKind.INSERT, decode_row(msg.insert))
        case "retract":
            return Mutation(table, ChangeKind.RETRACT, decode_row(msg.retract))
        case other:
            raise ValueError(f"unknown mutation kind {other}")


def _transaction(msg: pb.Transaction) -> list[Mutation]:
    return [_mutation(m) for m in msg.mutations]


class UpstreamServicer(pb_grpc.ConformanceUpstreamServicer):
    """Serves an `Upstream` as the `ConformanceUpstream` service."""

    def __init__(
        self,
        upstream: Upstream,
        check: Callable[[grpc.aio.ServicerContext], Awaitable[None]],
    ) -> None:
        self._upstream = upstream
        self._check = check

    async def _call(
        self, context: grpc.aio.ServicerContext, call: Callable[[], Awaitable[None]]
    ) -> None:
        await self._check(context)
        try:
            await call()
        except NotImplementedError:
            await context.abort(grpc.StatusCode.UNIMPLEMENTED, "unsupported")
        except Exception as e:
            await context.abort(grpc.StatusCode.FAILED_PRECONDITION, str(e))

    async def Apply(self, request, context):
        txn = _transaction(request.transaction)
        await self._call(context, lambda: self._upstream.apply(txn))
        return pb.ApplyResponse()

    async def ReadTable(self, request, context):
        table = table_desc_from_proto(request.table)
        rows: list[pb.Row] = []

        async def read() -> None:
            for row in await self._upstream.read_table(table):
                rows.append(encode_row(table.columns, row))

        await self._call(context, read)
        return pb.ReadTableResponse(rows=rows)

    async def ApplyTied(self, request, context):
        txns = [_transaction(t) for t in request.transactions]
        await self._call(context, lambda: self._upstream.apply_tied(txns))
        return pb.ApplyTiedResponse()

    async def AddColumn(self, request, context):
        table = table_ref_from_proto(request.table)
        column = column_from_proto(request.column)
        await self._call(context, lambda: self._upstream.add_column(table, column))
        return pb.AddColumnResponse()

    async def DropColumn(self, request, context):
        table = table_ref_from_proto(request.table)
        await self._call(
            context, lambda: self._upstream.drop_column(table, request.column)
        )
        return pb.DropColumnResponse()

    async def DropTable(self, request, context):
        table = table_ref_from_proto(request.table)
        await self._call(context, lambda: self._upstream.drop_table(table))
        return pb.DropTableResponse()

    async def FailReads(self, request, context):
        await self._call(context, lambda: self._upstream.fail_reads(request.reads))
        return pb.FailReadsResponse()
