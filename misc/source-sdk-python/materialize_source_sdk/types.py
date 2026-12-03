# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""The types a connector exchanges with Materialize.

They mirror the `mz-source-sdk` crate, whose documentation owns their
semantics. Offsets and frontiers are plain `int`s, and so are table ids.

Values are Python objects, interpreted by the type of the column they belong
to, so the same `int` can be an `INT16` or an `INT64` value. `None` is SQL
NULL. Each type accepts:

- `BOOL`: `bool`.
- `INT16`, `INT32`, `INT64`: `int` in range.
- `FLOAT32`, `FLOAT64`: `float` or `int`.
- `NUMERIC`: `str` decimal text, `decimal.Decimal` or `int`.
- `TEXT`, and `UNSUPPORTED` read as text: `str`.
- `BYTES`: `bytes`.
- `DATE`: `Date` or `datetime.date`.
- `TIME`: `Time` or `datetime.time`.
- `TIMESTAMP`: `Timestamp` or a naive `datetime.datetime`.
- `TIMESTAMP_TZ`: `Timestamp` or an aware `datetime.datetime`.
- `INTERVAL`: `Interval` or `datetime.timedelta`.
- `UUID`: `uuid.UUID` or 16 `bytes`.
- `JSONB`: `str` JSON text, or a `dict` or `list` to serialize.
- `ARRAY`: a `list` or `tuple` of element values.
"""

import datetime
import enum
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field

TableRef = tuple[str, ...]
"""The path of an upstream table, outermost part first."""

Row = Sequence[object]
"""The values of one row, in the order of the table's current columns."""


class Kind(enum.Enum):
    BOOL = enum.auto()
    INT16 = enum.auto()
    INT32 = enum.auto()
    INT64 = enum.auto()
    FLOAT32 = enum.auto()
    FLOAT64 = enum.auto()
    NUMERIC = enum.auto()
    TEXT = enum.auto()
    BYTES = enum.auto()
    DATE = enum.auto()
    TIME = enum.auto()
    TIMESTAMP = enum.auto()
    TIMESTAMP_TZ = enum.auto()
    INTERVAL = enum.auto()
    UUID = enum.auto()
    JSONB = enum.auto()
    ARRAY = enum.auto()
    UNSUPPORTED = enum.auto()


@dataclass(frozen=True)
class DataType:
    """The type of a column. Use the module's constants and constructors."""

    kind: Kind
    precision: int | None = None
    scale: int | None = None
    element: "DataType | None" = None
    upstream_type: str | None = None

    def __str__(self) -> str:
        match self.kind:
            case Kind.ARRAY:
                return f"{self.element}[]"
            case Kind.UNSUPPORTED:
                return f"unsupported {self.upstream_type}"
            case _:
                return self.kind.name.lower()


BOOL = DataType(Kind.BOOL)
INT16 = DataType(Kind.INT16)
INT32 = DataType(Kind.INT32)
INT64 = DataType(Kind.INT64)
FLOAT32 = DataType(Kind.FLOAT32)
FLOAT64 = DataType(Kind.FLOAT64)
TEXT = DataType(Kind.TEXT)
BYTES = DataType(Kind.BYTES)
DATE = DataType(Kind.DATE)
TIME = DataType(Kind.TIME)
TIMESTAMP = DataType(Kind.TIMESTAMP)
TIMESTAMP_TZ = DataType(Kind.TIMESTAMP_TZ)
INTERVAL = DataType(Kind.INTERVAL)
UUID = DataType(Kind.UUID)
JSONB = DataType(Kind.JSONB)


def numeric(precision: int | None = None, scale: int | None = None) -> DataType:
    """An exact decimal. `None` means unbounded."""
    return DataType(Kind.NUMERIC, precision=precision, scale=scale)


def array(element: DataType) -> DataType:
    """A one-dimensional array with nullable elements, which are not arrays."""
    return DataType(Kind.ARRAY, element=element)


def unsupported(upstream_type: str) -> DataType:
    """An upstream type Materialize cannot represent, sent as text."""
    return DataType(Kind.UNSUPPORTED, upstream_type=upstream_type)


@dataclass(frozen=True)
class Date:
    """Days since 1970-01-01."""

    days: int

    @staticmethod
    def of(date: datetime.date) -> "Date":
        return Date((date - datetime.date(1970, 1, 1)).days)


@dataclass(frozen=True)
class Time:
    """Nanoseconds since midnight."""

    nanos: int

    @staticmethod
    def of(time: datetime.time) -> "Time":
        seconds = time.hour * 3600 + time.minute * 60 + time.second
        return Time(seconds * 1_000_000_000 + time.microsecond * 1_000)


@dataclass(frozen=True)
class Timestamp:
    """Seconds and nanoseconds since 1970-01-01T00:00:00, in UTC for
    `TIMESTAMP_TZ` and in no particular time zone for `TIMESTAMP`."""

    seconds: int
    nanos: int = 0

    @staticmethod
    def of(value: datetime.datetime) -> "Timestamp":
        """Converts an aware datetime to UTC, and takes a naive one's wall
        clock as is."""
        if value.tzinfo is None:
            value = value.replace(tzinfo=datetime.UTC)
        delta = value - datetime.datetime(1970, 1, 1, tzinfo=datetime.UTC)
        seconds = delta.days * 86_400 + delta.seconds
        return Timestamp(seconds, delta.microseconds * 1_000)


@dataclass(frozen=True)
class Interval:
    """A PostgreSQL-style interval of independent months, days and
    microseconds."""

    months: int = 0
    days: int = 0
    micros: int = 0

    @staticmethod
    def of(delta: datetime.timedelta) -> "Interval":
        return Interval(0, delta.days, delta.seconds * 1_000_000 + delta.microseconds)


@dataclass(frozen=True)
class Column:
    name: str
    type: DataType
    nullable: bool = True


@dataclass(frozen=True)
class Upsert:
    """Full new rows on insert and update, and only the key on delete. `key`
    holds indices into the table's columns."""

    key: tuple[int, ...]


@dataclass(frozen=True)
class Differential:
    """Full-row inserts and retractions. `key`, if set, is a unique key that
    Materialize may use without checking it."""

    key: tuple[int, ...] | None = None


ChangeShape = Upsert | Differential


@dataclass(frozen=True)
class Details:
    """Connector-private data about a table, which Materialize stores and
    returns to readers unchanged."""

    version: int = 0
    data: bytes = b""


@dataclass(frozen=True)
class TableDesc:
    reference: TableRef
    columns: tuple[Column, ...]
    shape: ChangeShape
    details: Details = Details()


@dataclass(frozen=True)
class ExcludedColumn:
    """A column of a discovered table that discovery left out, and why."""

    table: TableRef
    column: str
    reason: str


@dataclass(frozen=True)
class UnavailableTable:
    """An upstream table a source cannot ingest, and why. Materialize shows
    `reason` and `hint` to a user who asks for the table."""

    reference: TableRef
    reason: str
    hint: str | None = None


@dataclass(frozen=True)
class Discovery:
    """What `Connector.discover` found."""

    tables: tuple[TableDesc, ...]
    excluded_columns: tuple[ExcludedColumn, ...] = ()
    unavailable: tuple[UnavailableTable, ...] = ()


class Secret:
    """The contents of a Materialize secret, which never prints."""

    def __init__(self, data: bytes) -> None:
        self._data = data

    def expose(self) -> bytes:
        return self._data

    def expose_str(self) -> str:
        return self._data.decode()

    def __repr__(self) -> str:
        return "Secret(<redacted>)"

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Secret) and other._data == self._data

    def __hash__(self) -> int:
        return hash(self._data)


@dataclass(frozen=True)
class GcpConnection:
    service_account_key: Secret


ConfigValue = str | int | bool | datetime.timedelta | Secret | GcpConnection

Config = Mapping[str, ConfigValue]
"""The options of one scope, keyed by option name."""


@dataclass(frozen=True)
class ReaderTable:
    id: int
    reference: TableRef
    columns: tuple[Column, ...]
    ingested: tuple[str, ...]
    """The names of the columns Materialize ingests, in `columns` order. A
    reader may leave out the others once it declares a schema without them."""
    shape: ChangeShape
    details: Details
    options: Config = field(default_factory=dict)


@dataclass(frozen=True)
class OpenRequest:
    connection: Config
    source: Config
    tables: tuple[ReaderTable, ...]


@dataclass(frozen=True)
class SnapshotTable:
    table: int
    frontier: int


class ChangeKind(enum.Enum):
    UPSERT = enum.auto()
    DELETE = enum.auto()
    INSERT = enum.auto()
    RETRACT = enum.auto()


@dataclass(frozen=True)
class Change:
    """A change to one row of a table. `values` is the full row, or the key
    values for `DELETE`."""

    table: int
    kind: ChangeKind
    values: Row

    @staticmethod
    def upsert(table: int, row: Row) -> "Change":
        return Change(table, ChangeKind.UPSERT, row)

    @staticmethod
    def delete(table: int, key: Row) -> "Change":
        return Change(table, ChangeKind.DELETE, key)

    @staticmethod
    def insert(table: int, row: Row) -> "Change":
        return Change(table, ChangeKind.INSERT, row)

    @staticmethod
    def retract(table: int, row: Row) -> "Change":
        return Change(table, ChangeKind.RETRACT, row)


class SnapshotMode(enum.Enum):
    EXACT_AT = enum.auto()
    AT_CURRENT = enum.auto()


class OptionType(enum.Enum):
    TEXT = enum.auto()
    INT = enum.auto()
    BOOL = enum.auto()
    DURATION = enum.auto()
    SECRET = enum.auto()
    GCP_CONNECTION = enum.auto()


@dataclass(frozen=True)
class OptionSpec:
    name: str
    type: OptionType
    description: str = ""
    required: bool = False
    default: ConfigValue | None = None
    alterable: bool = False
    unsafe_only: bool = False


@dataclass(frozen=True)
class ConnectorInfo:
    name: str
    version: str
    description: str = ""
    snapshot_mode: SnapshotMode = SnapshotMode.EXACT_AT
    read_only_safe: bool = True
    prefers_single_replica: bool = True
    connection_options: tuple[OptionSpec, ...] = ()
    source_options: tuple[OptionSpec, ...] = ()
    table_options: tuple[OptionSpec, ...] = ()
