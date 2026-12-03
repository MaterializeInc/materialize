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
which own the rules. Each call is checked where that is cheap, and the first
violation raises `ContractViolation`. Every later call raises it again, so a
connector that catches it cannot carry on. Materialize checks everything again
on its side.

The calls wait while Materialize is not reading, which is how backpressure
reaches the connector.
"""

import enum
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence

from materialize_source_sdk._proto import source_pb2 as pb
from materialize_source_sdk.convert import column_to_proto, encode_row
from materialize_source_sdk.errors import ContractViolation
from materialize_source_sdk.types import (
    Change,
    ChangeKind,
    Column,
    Kind,
    ReaderTable,
    Row,
    SnapshotMode,
    SnapshotTable,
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
        self.id = table.id
        self.name = ".".join(table.reference)
        self.upsert = isinstance(table.shape, Upsert)
        key = table.shape.key if isinstance(table.shape, Upsert) else ()
        self.key = tuple(table.columns[i] for i in key)
        self.columns: tuple[Column, ...] = ()
        self.key_columns: tuple[Column, ...] = ()
        self.declare(table.columns)

    def declare(self, columns: Sequence[Column]) -> None:
        names = set()
        for column in columns:
            if column.name in names:
                raise ValueError(f"column {column.name} appears twice")
            names.add(column.name)
            element = column.type.element
            if element is not None and element.kind == Kind.ARRAY:
                raise ValueError(f"column {column.name} is an array of arrays")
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
    def __init__(self) -> None:
        self.violation: ContractViolation | None = None

    def _check(self) -> None:
        if self.violation is not None:
            raise self.violation

    def _fail(self, message: str) -> ContractViolation:
        self.violation = ContractViolation(message)
        return self.violation


class _Phase(enum.Enum):
    WAITING = enum.auto()
    STARTED = enum.auto()
    FINISHED = enum.auto()


class SnapshotWriter(_Writer):
    """Receives the output of one `Reader.snapshot` call.

    For each requested table, call `start` once, then `schema` and `rows` any
    number of times, then `finish` once. Tables may interleave.
    """

    def __init__(
        self,
        tables: Mapping[int, ReaderTable],
        requested: Sequence[SnapshotTable],
        mode: SnapshotMode,
        emit: SnapshotEmit,
    ) -> None:
        super().__init__()
        self._mode = mode
        self._emit = emit
        self._tables = {r.table: _Table(tables[r.table]) for r in requested}
        self._requested = {r.table: r.frontier for r in requested}
        self._phases = {r.table: _Phase.WAITING for r in requested}

    async def start(self, table: int, frontier: int) -> None:
        """Begins `table`'s snapshot, taken at `frontier`."""
        self._check()
        state = self._state(table, "start")
        if self._phases[table] != _Phase.WAITING:
            raise self._fail(f"{state.name}: snapshot started twice")
        requested = self._requested[table]
        exact = self._mode == SnapshotMode.EXACT_AT
        if frontier < requested or (exact and frontier != requested):
            raise self._fail(
                f"{state.name}: snapshot started at frontier {frontier}, but "
                f"{self._mode.name} requires {'' if exact else 'at least '}"
                f"{requested}"
            )
        self._phases[table] = _Phase.STARTED
        await self._emit(
            pb.SnapshotResponse(start=pb.SnapshotStart(table=table, frontier=frontier))
        )

    async def schema(self, table: int, columns: Sequence[Column]) -> None:
        """Declares the columns of `table`'s following rows, as
        `ChangeWriter.schema` does."""
        self._check()
        state = self._started(table, "schema")
        try:
            state.declare(columns)
        except ValueError as e:
            raise self._fail(f"{state.name}: {e}") from None
        await self._emit(
            pb.SnapshotResponse(
                schema=pb.Schema(
                    table=table, columns=[column_to_proto(c) for c in columns]
                )
            )
        )

    async def rows(self, table: int, rows: Iterable[Row]) -> None:
        """Writes rows of `table`."""
        self._check()
        state = self._started(table, "rows")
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
        self._started(table, "finish")
        self._phases[table] = _Phase.FINISHED
        await self._emit(pb.SnapshotResponse(finish=pb.SnapshotFinish(table=table)))

    def returned(self) -> None:
        """Checks that every requested table finished."""
        self._check()
        for table, phase in self._phases.items():
            if phase != _Phase.FINISHED:
                name = self._tables[table].name
                raise self._fail(f"{name}: snapshot returned before finishing")

    def _state(self, table: int, call: str) -> _Table:
        state = self._tables.get(table)
        if state is None:
            raise self._fail(f"{call} for table {table}, not part of this snapshot")
        return state

    def _started(self, table: int, call: str) -> _Table:
        state = self._state(table, call)
        match self._phases[table]:
            case _Phase.WAITING:
                raise self._fail(f"{state.name}: {call} before start")
            case _Phase.FINISHED:
                raise self._fail(f"{state.name}: {call} after finish")
        return state


class ChangeWriter(_Writer):
    """Receives the output of `Reader.stream`.

    All changes that share an offset form one atomic unit and may span several
    `changes` calls. Offsets are never 0, never decrease, and are never below
    the last progress frontier.
    """

    def __init__(
        self, tables: Mapping[int, ReaderTable], from_frontier: int, emit: StreamEmit
    ) -> None:
        super().__init__()
        self._emit = emit
        self._tables = {i: _Table(table) for i, table in tables.items()}
        self._progress = from_frontier
        self._last_offset: int | None = None

    async def schema(self, table: int, columns: Sequence[Column]) -> None:
        """Declares the columns of `table`'s following rows. Declare the new
        columns after an upstream schema change, before sending rows in the
        new shape."""
        self._check()
        state = self._table(table)
        try:
            state.declare(columns)
        except ValueError as e:
            raise self._fail(f"{state.name}: {e}") from None
        await self._emit(
            pb.StreamResponse(
                schema=pb.Schema(
                    table=table, columns=[column_to_proto(c) for c in columns]
                )
            )
        )

    async def changes(self, offset: int, changes: Iterable[Change]) -> None:
        """Writes changes at `offset`."""
        self._check()
        if offset == 0:
            raise self._fail("offset 0 is reserved for snapshots")
        if self._last_offset is not None and offset < self._last_offset:
            raise self._fail(
                f"changes at offset {offset} after changes at offset "
                f"{self._last_offset}"
            )
        if offset < self._progress:
            raise self._fail(
                f"changes at offset {offset} below the progress frontier "
                f"{self._progress}"
            )
        encoded = [(c, c.ByteSize()) for c in map(self._encode, changes)]
        for _, change_size in encoded:
            if change_size > _MAX_ROW_BYTES:
                raise self._fail(
                    f"a change of {change_size} bytes exceeds the protocol's "
                    "message limit"
                )
        self._last_offset = offset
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
        if frontier < self._progress:
            raise self._fail(
                f"progress to {frontier} after progress to {self._progress}"
            )
        self._progress = frontier
        await self._emit(pb.StreamResponse(progress=pb.Progress(frontier=frontier)))

    async def _send(self, offset: int, batch: list[pb.Change]) -> None:
        await self._emit(
            pb.StreamResponse(changes=pb.Changes(offset=offset, changes=batch))
        )

    def _table(self, table: int) -> _Table:
        state = self._tables.get(table)
        if state is None:
            raise self._fail(f"table {table} is not a table of this reader")
        return state

    def _encode(self, change: Change) -> pb.Change:
        state = self._table(change.table)
        kind = change.kind
        if state.upsert != (kind in (ChangeKind.UPSERT, ChangeKind.DELETE)):
            shape = "Upsert" if state.upsert else "Differential"
            raise self._fail(f"{state.name}: {kind.name} change for a {shape} table")
        try:
            if kind == ChangeKind.DELETE:
                if len(change.values) != len(state.key_columns):
                    raise ValueError(
                        f"key has {len(change.values)} values, but the table's "
                        f"key has {len(state.key_columns)} columns"
                    )
                row = encode_row(state.key_columns, change.values)
            else:
                row = encode_row(state.columns, change.values)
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
