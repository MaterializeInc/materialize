# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""The writers a reader sends its output to.

They follow `SnapshotWriter` and `ChangeWriter` in the `mz-source-sdk` crate,
which own the rules, and Materialize checks every call against them. A writer
checks only what it needs to encode a call: that the table is one of the
reader's, and that each value fits its column. The first failure raises
`ContractViolation`. Every later call raises it again, so a connector that
catches it cannot carry on.

The calls wait while Materialize is not reading, which is how backpressure
reaches the connector.
"""

from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence

from materialize_source_sdk._proto import source_pb2 as pb
from materialize_source_sdk.convert import column_to_proto, encode_row
from materialize_source_sdk.errors import ContractViolation
from materialize_source_sdk.types import (
    Change,
    ChangeKind,
    Column,
    ReaderTable,
    Row,
    Upsert,
)

MAX_MESSAGE_BYTES = 4 << 20
"""The largest message the protocol carries."""

# Rows are sent in batches of about this size, well below the message limit.
_BATCH_BYTES = 1 << 20
# A single row may use the message limit, less room for the event around it.
_MAX_ROW_BYTES = MAX_MESSAGE_BYTES - (64 << 10)

SnapshotEmit = Callable[[pb.SnapshotResponse], Awaitable[None]]
StreamEmit = Callable[[pb.StreamResponse], Awaitable[None]]


class _Table:
    """A reader table and the schema the connector declared for it last."""

    def __init__(self, table: ReaderTable) -> None:
        self.name = ".".join(table.reference)
        key = table.shape.key if isinstance(table.shape, Upsert) else ()
        self.key = tuple(table.columns[i] for i in key)
        self.columns: tuple[Column, ...] = ()
        self.key_columns: tuple[Column, ...] = ()
        self.declare(table.columns)

    def declare(self, columns: Sequence[Column]) -> None:
        self.columns = tuple(columns)
        # Deletes carry the key in the declared types of the key columns,
        # found by name, or in their discovered types if a declared schema
        # lacks one.
        declared = {c.name: c for c in self.columns}
        self.key_columns = tuple(declared.get(k.name, k) for k in self.key)


def _batches(rows: Iterable[pb.Row]) -> Iterable[list[pb.Row]]:
    batch: list[pb.Row] = []
    size = 0
    for row in rows:
        row_size = row.ByteSize()
        if row_size > _MAX_ROW_BYTES:
            raise ValueError(
                f"a row of {row_size} bytes exceeds the protocol's message limit"
            )
        if batch and size + row_size > _BATCH_BYTES:
            yield batch
            batch, size = [], 0
        batch.append(row)
        size += row_size
    if batch:
        yield batch


class _Writer:
    def __init__(self, tables: Mapping[int, ReaderTable]) -> None:
        self._tables = {i: _Table(table) for i, table in tables.items()}
        self.violation: ContractViolation | None = None

    def _check(self) -> None:
        if self.violation is not None:
            raise self.violation

    def _fail(self, message: str) -> ContractViolation:
        self.violation = ContractViolation(message)
        return self.violation

    def _table(self, table: int) -> _Table:
        state = self._tables.get(table)
        if state is None:
            raise self._fail(f"table {table} is not a table of this reader")
        return state

    def _declare(self, table: int, columns: Sequence[Column]) -> pb.Schema:
        self._check()
        self._table(table).declare(columns)
        return pb.Schema(table=table, columns=[column_to_proto(c) for c in columns])


class SnapshotWriter(_Writer):
    """Receives the output of one `Reader.snapshot` call.

    For each requested table, call `start` once, then `schema` and `rows` any
    number of times, then `finish` once. Tables may interleave.
    """

    def __init__(self, tables: Mapping[int, ReaderTable], emit: SnapshotEmit) -> None:
        super().__init__(tables)
        self._emit = emit

    async def start(self, table: int, frontier: int) -> None:
        """Begins `table`'s snapshot, taken at `frontier`."""
        self._check()
        await self._emit(
            pb.SnapshotResponse(start=pb.SnapshotStart(table=table, frontier=frontier))
        )

    async def schema(self, table: int, columns: Sequence[Column]) -> None:
        """Declares the columns of `table`'s following rows, as
        `ChangeWriter.schema` does."""
        await self._emit(pb.SnapshotResponse(schema=self._declare(table, columns)))

    async def rows(self, table: int, rows: Iterable[Row]) -> None:
        """Writes rows of `table`."""
        self._check()
        state = self._table(table)
        try:
            batches = list(_batches(encode_row(state.columns, row) for row in rows))
        except ValueError as e:
            raise self._fail(f"{state.name}: {e}") from None
        for batch in batches:
            await self._emit(pb.SnapshotResponse(rows=pb.Rows(table=table, rows=batch)))

    async def finish(self, table: int) -> None:
        """Ends `table`'s snapshot. Materialize treats it as complete only
        after this call."""
        self._check()
        await self._emit(pb.SnapshotResponse(finish=pb.SnapshotFinish(table=table)))


class ChangeWriter(_Writer):
    """Receives the output of `Reader.stream`.

    All changes that share an offset form one atomic unit and may span several
    `changes` calls. Offsets are never 0, never decrease, and are never below
    the last progress frontier.
    """

    def __init__(self, tables: Mapping[int, ReaderTable], emit: StreamEmit) -> None:
        super().__init__(tables)
        self._emit = emit

    async def schema(self, table: int, columns: Sequence[Column]) -> None:
        """Declares the columns of `table`'s following rows. Declare the new
        columns after an upstream schema change, before sending rows in the
        new shape."""
        await self._emit(pb.StreamResponse(schema=self._declare(table, columns)))

    async def changes(self, offset: int, changes: Iterable[Change]) -> None:
        """Writes changes at `offset`."""
        self._check()
        encoded = [(c, c.ByteSize()) for c in map(self._encode, changes)]
        for _, change_size in encoded:
            if change_size > _MAX_ROW_BYTES:
                raise self._fail(
                    f"a change of {change_size} bytes exceeds the protocol's "
                    "message limit"
                )
        batch: list[pb.Change] = []
        size = 0
        for change, change_size in encoded:
            if batch and size + change_size > _BATCH_BYTES:
                await self._send(offset, batch)
                batch, size = [], 0
            batch.append(change)
            size += change_size
        if batch or not encoded:
            await self._send(offset, batch)

    async def progress(self, frontier: int) -> None:
        """States that no later change will have an offset below
        `frontier`."""
        self._check()
        await self._emit(pb.StreamResponse(progress=pb.Progress(frontier=frontier)))

    async def _send(self, offset: int, batch: list[pb.Change]) -> None:
        await self._emit(
            pb.StreamResponse(changes=pb.Changes(offset=offset, changes=batch))
        )

    def _encode(self, change: Change) -> pb.Change:
        state = self._table(change.table)
        kind = change.kind
        columns = state.key_columns if kind == ChangeKind.DELETE else state.columns
        try:
            row = encode_row(columns, change.values)
        except ValueError as e:
            raise self._fail(f"{state.name}: {e}") from None
        match kind:
            case ChangeKind.UPSERT:
                return pb.Change(table=change.table, upsert=row)
            case ChangeKind.DELETE:
                return pb.Change(table=change.table, delete=row)
            case ChangeKind.INSERT:
                return pb.Change(table=change.table, insert=row)
            case ChangeKind.RETRACT:
                return pb.Change(table=change.table, retract=row)
