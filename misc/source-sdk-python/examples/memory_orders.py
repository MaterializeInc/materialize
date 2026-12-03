# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""A connector over an in-memory upstream with two tables.

The upstream is a log of transactions and schema changes, which readers replay
to answer any snapshot frontier exactly. It also serves the conformance
suite's control service, so this file is both an example connector and the
fixture for `src/source-grpc/tests/python.rs`.

    python examples/memory_orders.py --port 0
"""

import argparse
import asyncio
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field

from materialize_source_sdk import (
    BOOL,
    BYTES,
    DATE,
    FLOAT32,
    FLOAT64,
    INT16,
    INT32,
    INT64,
    INTERVAL,
    JSONB,
    TEXT,
    TIME,
    TIMESTAMP,
    TIMESTAMP_TZ,
    UUID,
    Change,
    ChangeKind,
    ChangeWriter,
    Column,
    Config,
    Connector,
    ConnectorError,
    ConnectorInfo,
    Differential,
    Discovery,
    OpenRequest,
    Reader,
    SnapshotTable,
    SnapshotWriter,
    StreamEnd,
    TableDesc,
    TableRef,
    Upsert,
    array,
    numeric,
    serve,
)
from materialize_source_sdk.testing import Mutation, Upstream

# The gap between the offsets of consecutive log entries.
STRIDE = 10
# Rows per `SnapshotWriter.rows` call, small so snapshots take several calls.
SNAPSHOT_BATCH = 2

TABLES = [
    TableDesc(
        reference=("shop", "orders"),
        columns=(
            Column("id", INT64, nullable=False),
            Column("customer", TEXT),
            Column("amount", numeric(12, 2)),
            Column("placed_at", TIMESTAMP_TZ),
            Column("paid", BOOL),
            Column("tags", array(TEXT)),
            Column("ref", UUID),
            Column("doc", JSONB),
        ),
        shape=Upsert(key=(0,)),
    ),
    TableDesc(
        reference=("shop", "order_events"),
        columns=(
            Column("order_id", INT64, nullable=False),
            Column("kind", INT16, nullable=False),
            Column("at", TIMESTAMP),
            Column("took", INTERVAL),
            Column("day", DATE),
            Column("clock", TIME),
            Column("weight", FLOAT64),
            Column("ratio", FLOAT32),
            Column("qty", INT32),
            Column("blob", BYTES),
        ),
        shape=Differential(),
    ),
]

StoredRow = tuple[object, ...]


@dataclass
class Write:
    """A change as stored: rows hold a value for every column their table had
    when they were written, in the order the columns were added, and delete
    keys are in key order."""

    table: TableRef
    kind: ChangeKind
    values: StoredRow


@dataclass
class Commit:
    """Transactions that share one offset, in commit order."""

    txns: list[list[Write]]


@dataclass
class AddColumn:
    table: TableRef
    column: Column


@dataclass
class DropColumn:
    table: TableRef
    column: str


@dataclass
class DropTable:
    table: TableRef


Entry = Commit | AddColumn | DropColumn | DropTable


@dataclass
class Schema:
    """A table's schema at some frontier: every column it has had, in the
    order they were added, and whether each still exists."""

    columns: list[tuple[Column, bool]]
    dropped: bool = False

    def live(self) -> list[Column]:
        return [c for c, live in self.columns if live]

    def position(self, name: str) -> int | None:
        for i, (column, live) in enumerate(self.columns):
            if live and column.name == name:
                return i
        return None

    def project(self, row: StoredRow, columns: Sequence[Column]) -> StoredRow | None:
        """A stored row as the values of `columns`, or `None` if one is
        missing."""
        values = []
        for column in columns:
            i = self.position(column.name)
            if i is None:
                return None
            values.append(row[i] if i < len(row) else None)
        return tuple(values)

    def fit(self, row: StoredRow) -> StoredRow:
        """A stored row padded to this schema, with null in dropped columns,
        so rows written before and after a schema change compare equal."""
        return tuple(
            row[i] if i < len(row) and live else None
            for i, (_, live) in enumerate(self.columns)
        )

    def desc(self, table: TableDesc) -> TableDesc:
        """`table` described in its live columns."""
        live = self.live()
        names = [c.name for c in live]
        shape = table.shape
        if isinstance(shape, Upsert):
            key = tuple(names.index(table.columns[i].name) for i in shape.key)
            shape = Upsert(key)
        return TableDesc(table.reference, tuple(live), shape, table.details)


@dataclass
class Contents:
    """A table's rows: by key for an `Upsert` table, as a multiset for a
    `Differential` one."""

    key: tuple[int, ...]
    by_key: dict[StoredRow, StoredRow] = field(default_factory=dict)
    rows: list[StoredRow] = field(default_factory=list)

    @staticmethod
    def of(table: TableDesc) -> "Contents":
        shape = table.shape
        return Contents(shape.key if isinstance(shape, Upsert) else ())

    def apply(self, kind: ChangeKind, values: StoredRow) -> None:
        match kind:
            case ChangeKind.UPSERT:
                self.by_key[tuple(values[i] for i in self.key)] = values
            case ChangeKind.DELETE:
                self.by_key.pop(values, None)
            case ChangeKind.INSERT:
                self.rows.append(values)
            case ChangeKind.RETRACT:
                try:
                    self.rows.remove(values)
                except ValueError:
                    raise ValueError(f"no row {values} to retract") from None

    def all(self) -> list[StoredRow]:
        return list(self.by_key.values()) + self.rows


class Store(Upstream):
    """The in-memory upstream, and the conformance suite's handle on it."""

    def __init__(self, tables: Sequence[TableDesc]) -> None:
        self.tables = list(tables)
        self.log: list[tuple[int, Entry]] = []
        self.failing_reads = 0
        self.changed = asyncio.Event()

    def table(self, reference: TableRef) -> TableDesc:
        for table in self.tables:
            if table.reference == reference:
                return table
        raise ValueError(f"no table {'.'.join(reference)}")

    def frontier(self) -> int:
        """Every log entry has an offset below this frontier."""
        return self.log[-1][0] + 1 if self.log else 1

    def schema_at(self, table: TableDesc, frontier: int) -> Schema:
        schema = Schema([(c, True) for c in table.columns])
        for _, entry in self.entries(below=frontier):
            match entry:
                case AddColumn(t, column) if t == table.reference:
                    schema.columns.append((column, True))
                case DropColumn(t, name) if t == table.reference:
                    schema.columns = [
                        (c, live and c.name != name) for c, live in schema.columns
                    ]
                case DropTable(t) if t == table.reference:
                    schema.dropped = True
        return schema

    def entries(self, below: int) -> Iterator[tuple[int, Entry]]:
        return ((o, e) for o, e in self.log if o < below)

    def replay(self, table: TableDesc, frontier: int) -> tuple[Schema, Contents]:
        """`table`'s schema and contents at `frontier`, fitted to that
        schema."""
        schema = self.schema_at(table, frontier)
        contents = Contents.of(table)
        for _, entry in self.entries(below=frontier):
            if isinstance(entry, Commit):
                for write in (w for txn in entry.txns for w in txn):
                    if write.table == table.reference:
                        values = write.values
                        if write.kind != ChangeKind.DELETE:
                            values = schema.fit(values)
                        contents.apply(write.kind, values)
        return schema, contents

    def rows_at(
        self, table: TableDesc, frontier: int
    ) -> tuple[list[Column], list[StoredRow]] | None:
        """`table`'s live columns and rows at `frontier`, or `None` if it was
        dropped."""
        schema, contents = self.replay(table, frontier)
        if schema.dropped:
            return None
        live = schema.live()
        rows = [schema.project(row, live) for row in contents.all()]
        return live, [row for row in rows if row is not None]

    def live_schema(self, reference: TableRef) -> tuple[TableDesc, Schema]:
        table = self.table(reference)
        schema = self.schema_at(table, self.frontier())
        if schema.dropped:
            raise ValueError(f"table {'.'.join(reference)} was dropped")
        return table, schema

    def push(self, entry: Entry) -> None:
        offset = self.log[-1][0] + STRIDE if self.log else STRIDE
        self.log.append((offset, entry))
        self.changed.set()
        self.changed = asyncio.Event()

    def read(self) -> None:
        """Spends one injected read failure, if any are left."""
        if self.failing_reads > 0:
            self.failing_reads -= 1
            raise ConnectorError.transient("injected read failure")

    async def apply(self, txn: Sequence[Mutation]) -> None:
        await self.apply_tied([txn])

    async def apply_tied(self, txns: Sequence[Sequence[Mutation]]) -> None:
        current = self.frontier()
        contents: dict[TableRef, Contents] = {}
        stored = []
        for txn in txns:
            writes = []
            for mutation in txn:
                reference = mutation.table.reference
                table, schema = self.live_schema(reference)
                kind, values = store(table, schema, mutation)
                if reference not in contents:
                    contents[reference] = self.replay(table, current)[1]
                contents[reference].apply(kind, values)
                writes.append(Write(reference, kind, values))
            stored.append(writes)
        self.push(Commit(stored))

    async def read_table(self, table: TableDesc) -> list[Sequence[object]]:
        desc, _ = self.live_schema(table.reference)
        schema, contents = self.replay(desc, self.frontier())
        rows = []
        for row in contents.all():
            projected = schema.project(row, table.columns)
            if projected is None:
                raise ValueError(f"{'.'.join(table.reference)} lacks a column")
            rows.append(projected)
        return rows

    async def add_column(self, table: TableRef, column: Column) -> None:
        _, schema = self.live_schema(table)
        if not column.nullable:
            raise ValueError(f"column {column.name} is not nullable")
        if any(c.name == column.name for c, _ in schema.columns):
            raise ValueError(f"the table already had a column {column.name}")
        self.push(AddColumn(table, column))

    async def drop_column(self, table: TableRef, column: str) -> None:
        desc, schema = self.live_schema(table)
        if schema.position(column) is None:
            raise ValueError(f"no column {column}")
        shape = desc.shape
        key = shape.key if isinstance(shape, Upsert) else shape.key or ()
        if any(desc.columns[i].name == column for i in key):
            raise ValueError(f"column {column} is part of the key")
        self.push(DropColumn(table, column))

    async def drop_table(self, table: TableRef) -> None:
        self.live_schema(table)
        self.push(DropTable(table))

    async def fail_reads(self, reads: int) -> None:
        self.failing_reads = reads


def store(
    table: TableDesc, schema: Schema, mutation: Mutation
) -> tuple[ChangeKind, StoredRow]:
    """Converts `mutation`, in the columns of `mutation.table`, to a stored
    change of `table`."""
    desc = mutation.table
    for column in desc.columns:
        if schema.position(column.name) is None:
            raise ValueError(f"no column {column.name}")
    given = {c.name: i for i, c in enumerate(desc.columns)}
    values = mutation.values
    if mutation.kind == ChangeKind.DELETE:
        if not isinstance(desc.shape, Upsert) or not isinstance(table.shape, Upsert):
            raise ValueError(f"malformed mutation {mutation}")
        positions = {desc.columns[j].name: p for p, j in enumerate(desc.shape.key)}
        names = [schema.columns[i][0].name for i in table.shape.key]
        if len(values) != len(positions) or set(names) != set(positions):
            raise ValueError(f"malformed mutation {mutation}")
        return ChangeKind.DELETE, tuple(values[positions[n]] for n in names)
    if len(values) != len(desc.columns):
        raise ValueError(f"malformed mutation {mutation}")
    row = []
    for column, live in schema.columns:
        i = given.get(column.name)
        if i is not None and live:
            row.append(values[i])
        elif not live or column.nullable:
            row.append(None)
        else:
            raise ValueError(f"no value for column {column.name}")
    upsert = isinstance(table.shape, Upsert)
    if upsert != (mutation.kind == ChangeKind.UPSERT):
        raise ValueError(f"malformed mutation {mutation}")
    return mutation.kind, tuple(row)


class MemoryReader(Reader):
    def __init__(self, store: Store, request: OpenRequest) -> None:
        self.store = store
        # The reader's tables, with the columns their rows start out in.
        self.tables = {t.reference: (t.id, list(t.columns)) for t in request.tables}

    def table(self, table: int) -> tuple[TableRef, list[Column]]:
        for reference, (i, columns) in self.tables.items():
            if i == table:
                return reference, columns
        raise ConnectorError.definite(f"unknown table {table}")

    @staticmethod
    def dropped(table: int) -> ConnectorError:
        return ConnectorError.definite("the upstream table was dropped").for_table(
            table
        )

    async def upstream_frontier(self) -> int:
        self.store.read()
        return self.store.frontier()

    async def revalidate(self) -> None:
        self.store.read()
        current = self.store.frontier()
        for reference, (i, _) in self.tables.items():
            if self.store.schema_at(self.store.table(reference), current).dropped:
                raise self.dropped(i)

    async def snapshot(
        self, tables: Sequence[SnapshotTable], out: SnapshotWriter
    ) -> None:
        self.store.read()
        pending = []
        for request in tables:
            reference, columns = self.table(request.table)
            desc = self.store.table(reference)
            snapshot = self.store.rows_at(desc, request.frontier)
            if snapshot is None:
                raise self.dropped(request.table)
            live, rows = snapshot
            await out.start(request.table, request.frontier)
            if live != columns:
                await out.schema(request.table, live)
            pending.append((request.table, rows))
        # Interleave tables, as the contract allows.
        longest = max((len(rows) for _, rows in pending), default=0)
        for start in range(0, longest, SNAPSHOT_BATCH):
            for table, rows in pending:
                batch = rows[start : start + SNAPSHOT_BATCH]
                if batch:
                    await out.rows(table, batch)
        for table, _ in pending:
            await out.finish(table)

    async def stream(self, from_frontier: int, out: ChangeWriter) -> StreamEnd:
        declared = {i: columns for i, columns in self.tables.values()}
        cursor = from_frontier
        while True:
            self.store.read()
            # Taken before reading, so no entry falls between the read and
            # the wait.
            changed = self.store.changed
            frontier = self.store.frontier()
            for offset, schemas, changes in self.read_from(cursor):
                for table, columns in schemas.items():
                    if declared[table] != columns:
                        await out.schema(table, columns)
                        declared[table] = columns
                await out.changes(offset, changes)
            await out.progress(frontier)
            cursor = frontier
            await changed.wait()

    def read_from(
        self, cursor: int
    ) -> Iterator[tuple[int, dict[int, list[Column]], list[Change]]]:
        """Per log entry at or after `cursor`, the changes to this reader's
        tables in each table's live columns there. Raises at a dropped
        table."""
        store = self.store
        for reference, (i, _) in self.tables.items():
            if store.schema_at(store.table(reference), cursor).dropped:
                raise self.dropped(i)
        for offset, entry in [(o, e) for o, e in store.log if o >= cursor]:
            if isinstance(entry, DropTable) and entry.table in self.tables:
                raise self.dropped(self.tables[entry.table][0])
            if not isinstance(entry, Commit):
                continue
            schemas: dict[int, Schema] = {}
            changes = []
            for write in (w for txn in entry.txns for w in txn):
                if write.table not in self.tables:
                    continue
                i = self.tables[write.table][0]
                if i not in schemas:
                    schemas[i] = store.schema_at(store.table(write.table), offset)
                values = write.values
                if write.kind != ChangeKind.DELETE:
                    projected = schemas[i].project(values, schemas[i].live())
                    assert projected is not None, "live columns are stored"
                    values = projected
                changes.append(Change(i, write.kind, values))
            if changes:
                live = {i: schema.live() for i, schema in schemas.items()}
                yield offset, live, changes


class MemoryConnector(Connector):
    def __init__(self, store: Store) -> None:
        self.store = store

    def info(self) -> ConnectorInfo:
        return ConnectorInfo(
            name="memory_orders",
            version="1",
            description="An in-memory upstream, for examples and tests.",
        )

    async def check_connection(self, connection: Config) -> None:
        pass

    async def discover(self, connection: Config, source: Config) -> Discovery:
        current = self.store.frontier()
        tables = []
        for table in self.store.tables:
            schema = self.store.schema_at(table, current)
            if not schema.dropped:
                tables.append(schema.desc(table))
        return Discovery(tuple(tables))

    async def upstream_frontier(self, connection: Config, source: Config) -> int:
        return self.store.frontier()

    async def open(self, request: OpenRequest) -> Reader:
        return MemoryReader(self.store, request)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--token", help="the bearer token calls must carry")
    args = parser.parse_args()
    upstream = Store(TABLES)
    serve(
        MemoryConnector(upstream),
        args.port,
        host=args.host,
        token=args.token,
        upstream=upstream,
    )


if __name__ == "__main__":
    main()
