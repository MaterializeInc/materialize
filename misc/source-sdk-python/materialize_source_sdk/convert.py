# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Conversions between the protocol's messages and the SDK's types.

Encoding a value checks it against its column's type and raises `ValueError`
if it does not fit, which the writers turn into a `ContractViolation`.
"""

import datetime
import decimal
import json
import uuid
from collections.abc import Iterable, Sequence

from materialize_source_sdk._proto import source_pb2 as pb
from materialize_source_sdk.errors import ConnectorError, ErrorKind
from materialize_source_sdk.types import (
    ChangeShape,
    Column,
    Config,
    ConfigValue,
    ConnectorInfo,
    DataType,
    Date,
    Details,
    Differential,
    Discovery,
    GcpConnection,
    Interval,
    Kind,
    OpenRequest,
    OptionSpec,
    OptionType,
    ReaderTable,
    Row,
    Secret,
    SnapshotMode,
    TableDesc,
    TableRef,
    Time,
    Timestamp,
    Upsert,
)

_SCALARS: dict[Kind, int] = {
    Kind.BOOL: pb.SCALAR_TYPE_BOOL,
    Kind.INT16: pb.SCALAR_TYPE_INT16,
    Kind.INT32: pb.SCALAR_TYPE_INT32,
    Kind.INT64: pb.SCALAR_TYPE_INT64,
    Kind.FLOAT32: pb.SCALAR_TYPE_FLOAT32,
    Kind.FLOAT64: pb.SCALAR_TYPE_FLOAT64,
    Kind.TEXT: pb.SCALAR_TYPE_TEXT,
    Kind.BYTES: pb.SCALAR_TYPE_BYTES,
    Kind.DATE: pb.SCALAR_TYPE_DATE,
    Kind.TIME: pb.SCALAR_TYPE_TIME,
    Kind.TIMESTAMP: pb.SCALAR_TYPE_TIMESTAMP,
    Kind.TIMESTAMP_TZ: pb.SCALAR_TYPE_TIMESTAMP_TZ,
    Kind.INTERVAL: pb.SCALAR_TYPE_INTERVAL,
    Kind.UUID: pb.SCALAR_TYPE_UUID,
    Kind.JSONB: pb.SCALAR_TYPE_JSONB,
}
_KINDS: dict[int, Kind] = {scalar: kind for kind, scalar in _SCALARS.items()}

_INT_RANGES: dict[Kind, tuple[int, int]] = {
    Kind.INT16: (-(2**15), 2**15 - 1),
    Kind.INT32: (-(2**31), 2**31 - 1),
    Kind.INT64: (-(2**63), 2**63 - 1),
}

_OPTION_TYPES: dict[OptionType, int] = {
    OptionType.TEXT: pb.OPTION_TYPE_TEXT,
    OptionType.INT: pb.OPTION_TYPE_INT,
    OptionType.BOOL: pb.OPTION_TYPE_BOOL,
    OptionType.DURATION: pb.OPTION_TYPE_DURATION,
    OptionType.SECRET: pb.OPTION_TYPE_SECRET,
    OptionType.GCP_CONNECTION: pb.OPTION_TYPE_GCP_CONNECTION,
}


def datatype_to_proto(ty: DataType) -> pb.DataType:
    match ty.kind:
        case Kind.NUMERIC:
            return pb.DataType(
                numeric=pb.NumericType(precision=ty.precision, scale=ty.scale)
            )
        case Kind.ARRAY:
            assert ty.element is not None, "arrays have an element type"
            return pb.DataType(array=datatype_to_proto(ty.element))
        case Kind.UNSUPPORTED:
            return pb.DataType(unsupported=ty.upstream_type or "")
        case kind:
            return pb.DataType(scalar=_SCALARS[kind])  # type: ignore[arg-type]


def datatype_from_proto(msg: pb.DataType) -> DataType:
    match msg.WhichOneof("kind"):
        case "scalar":
            return DataType(_KINDS[msg.scalar])
        case "numeric":
            numeric = msg.numeric
            return DataType(
                Kind.NUMERIC,
                precision=(
                    numeric.precision if numeric.HasField("precision") else None
                ),
                scale=numeric.scale if numeric.HasField("scale") else None,
            )
        case "array":
            return DataType(Kind.ARRAY, element=datatype_from_proto(msg.array))
        case "unsupported":
            return DataType(Kind.UNSUPPORTED, upstream_type=msg.unsupported)
        case other:
            raise ValueError(f"unknown data type {other}")


def column_to_proto(column: Column) -> pb.Column:
    return pb.Column(
        name=column.name, type=datatype_to_proto(column.type), nullable=column.nullable
    )


def column_from_proto(msg: pb.Column) -> Column:
    return Column(msg.name, datatype_from_proto(msg.type), msg.nullable)


def shape_to_proto(shape: ChangeShape) -> pb.ChangeShape:
    match shape:
        case Upsert(key):
            return pb.ChangeShape(upsert=pb.UpsertShape(key=key))
        case Differential(None):
            return pb.ChangeShape(differential=pb.DifferentialShape())
        case Differential(key):
            return pb.ChangeShape(
                differential=pb.DifferentialShape(key=pb.KeyColumns(columns=key))
            )


def shape_from_proto(msg: pb.ChangeShape) -> ChangeShape:
    match msg.WhichOneof("shape"):
        case "upsert":
            return Upsert(tuple(msg.upsert.key))
        case "differential":
            differential = msg.differential
            if differential.HasField("key"):
                return Differential(tuple(differential.key.columns))
            return Differential(None)
        case other:
            raise ValueError(f"unknown change shape {other}")


def table_desc_to_proto(table: TableDesc) -> pb.TableDesc:
    return pb.TableDesc(
        reference=pb.TableRef(parts=table.reference),
        columns=[column_to_proto(c) for c in table.columns],
        shape=shape_to_proto(table.shape),
        details=pb.Details(version=table.details.version, bytes=table.details.data),
    )


def table_desc_from_proto(msg: pb.TableDesc) -> TableDesc:
    return TableDesc(
        reference=table_ref_from_proto(msg.reference),
        columns=tuple(column_from_proto(c) for c in msg.columns),
        shape=shape_from_proto(msg.shape),
        details=Details(msg.details.version, msg.details.bytes),
    )


def table_ref_from_proto(msg: pb.TableRef) -> TableRef:
    return tuple(msg.parts)


def discovery_to_proto(discovery: Discovery) -> pb.DiscoverResponse:
    return pb.DiscoverResponse(
        tables=[table_desc_to_proto(t) for t in discovery.tables],
        excluded_columns=[
            pb.ExcludedColumn(
                table=pb.TableRef(parts=c.table), column=c.column, reason=c.reason
            )
            for c in discovery.excluded_columns
        ],
        unavailable=[
            pb.UnavailableTable(
                reference=pb.TableRef(parts=t.reference), reason=t.reason, hint=t.hint
            )
            for t in discovery.unavailable
        ],
    )


def config_value_to_proto(value: ConfigValue) -> pb.ConfigValue:
    match value:
        case bool():
            return pb.ConfigValue(bool=value)
        case int():
            return pb.ConfigValue(int=value)
        case str():
            return pb.ConfigValue(text=value)
        case datetime.timedelta():
            seconds, micros = divmod(value // datetime.timedelta(microseconds=1), 10**6)
            return pb.ConfigValue(
                duration=pb.Duration(seconds=seconds, nanos=micros * 1_000)
            )
        case Secret():
            return pb.ConfigValue(secret=value.expose())
        case GcpConnection():
            key = value.service_account_key.expose()
            return pb.ConfigValue(
                gcp_connection=pb.GcpConnection(service_account_key=key)
            )


def config_value_from_proto(msg: pb.ConfigValue) -> ConfigValue:
    match msg.WhichOneof("kind"):
        case "text":
            return msg.text
        case "int":
            return msg.int
        case "bool":
            return msg.bool
        case "duration":
            return datetime.timedelta(
                seconds=msg.duration.seconds, microseconds=msg.duration.nanos // 1_000
            )
        case "secret":
            return Secret(msg.secret)
        case "gcp_connection":
            return GcpConnection(Secret(msg.gcp_connection.service_account_key))
        case other:
            raise ValueError(f"unknown option value {other}")


def config_from_proto(msg: pb.Config) -> Config:
    return {name: config_value_from_proto(v) for name, v in msg.values.items()}


def _option_to_proto(spec: OptionSpec) -> pb.OptionSpec:
    return pb.OptionSpec(
        name=spec.name,
        type=_OPTION_TYPES[spec.type],  # type: ignore[arg-type]
        required=spec.required,
        default_value=(
            config_value_to_proto(spec.default) if spec.default is not None else None
        ),
        alterable=spec.alterable,
        unsafe_only=spec.unsafe_only,
        description=spec.description,
    )


def info_to_proto(info: ConnectorInfo) -> pb.ConnectorInfo:
    def options(specs: Iterable[OptionSpec]) -> list[pb.OptionSpec]:
        return [_option_to_proto(s) for s in specs]

    return pb.ConnectorInfo(
        name=info.name,
        version=info.version,
        description=info.description,
        snapshot_mode=(
            pb.SNAPSHOT_MODE_EXACT_AT
            if info.snapshot_mode == SnapshotMode.EXACT_AT
            else pb.SNAPSHOT_MODE_AT_CURRENT
        ),
        read_only_safe=info.read_only_safe,
        prefers_single_replica=info.prefers_single_replica,
        connection_options=options(info.connection_options),
        source_options=options(info.source_options),
        table_options=options(info.table_options),
    )


def reader_from_proto(msg: pb.Reader) -> OpenRequest:
    tables = tuple(
        ReaderTable(
            id=t.id,
            reference=table_ref_from_proto(t.reference),
            columns=tuple(column_from_proto(c) for c in t.columns),
            ingested=tuple(t.ingested),
            shape=shape_from_proto(t.shape),
            details=Details(t.details.version, t.details.bytes),
            options=config_from_proto(t.options),
        )
        for t in msg.tables
    )
    return OpenRequest(
        connection=config_from_proto(msg.connection),
        source=config_from_proto(msg.source),
        tables=tables,
    )


def error_to_proto(error: ConnectorError) -> pb.Error:
    kind = {
        ErrorKind.TRANSIENT: pb.ERROR_KIND_TRANSIENT,
        ErrorKind.DEFINITE: pb.ERROR_KIND_DEFINITE,
        ErrorKind.INTERNAL: pb.ERROR_KIND_INTERNAL,
    }[error.kind]
    return pb.Error(
        kind=kind,
        table=error.table,
        message=error.message,
        detail=error.detail,
        hint=error.hint,
    )


def _check_int(kind: Kind, value: object) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise ValueError(f"expected an int, got {type(value).__name__}")
    low, high = _INT_RANGES[kind]
    if not low <= value <= high:
        raise ValueError(f"{value} is out of range for {kind.name.lower()}")
    return value


def _timestamp(value: object, aware: bool) -> pb.Timestamp:
    if isinstance(value, datetime.datetime):
        if (value.tzinfo is not None) != aware:
            needed = "an aware" if aware else "a naive"
            raise ValueError(f"expected {needed} datetime, got {value!r}")
        value = Timestamp.of(value)
    if not isinstance(value, Timestamp):
        raise ValueError(f"expected a Timestamp, got {type(value).__name__}")
    if not 0 <= value.nanos < 1_000_000_000:
        raise ValueError(f"nanos {value.nanos} out of range")
    return pb.Timestamp(seconds=value.seconds, nanos=value.nanos)


def encode_value(ty: DataType, value: object) -> pb.Value:
    """Encodes `value` as a value of type `ty`, or raises `ValueError`."""
    if value is None:
        return pb.Value()
    kind = ty.kind
    match kind:
        case Kind.BOOL if isinstance(value, bool):
            return pb.Value(bool=value)
        case Kind.INT16:
            return pb.Value(int16=_check_int(kind, value))
        case Kind.INT32:
            return pb.Value(int32=_check_int(kind, value))
        case Kind.INT64:
            return pb.Value(int64=_check_int(kind, value))
        case Kind.FLOAT32 | Kind.FLOAT64 if isinstance(
            value, (int, float)
        ) and not isinstance(value, bool):
            if kind == Kind.FLOAT32:
                return pb.Value(float32=float(value))
            return pb.Value(float64=float(value))
        case Kind.NUMERIC if isinstance(value, (str, decimal.Decimal, int)):
            if isinstance(value, bool):
                raise ValueError("expected a decimal, got bool")
            try:
                decimal.Decimal(value)
            except decimal.InvalidOperation:
                raise ValueError(f"{value!r} is not a decimal") from None
            return pb.Value(numeric=str(value))
        case Kind.TEXT | Kind.UNSUPPORTED if isinstance(value, str):
            return pb.Value(text=value)
        case Kind.BYTES if isinstance(value, (bytes, bytearray)):
            return pb.Value(bytes=bytes(value))
        case Kind.DATE if isinstance(value, Date):
            return pb.Value(date=value.days)
        case Kind.DATE if isinstance(value, datetime.date) and not isinstance(
            value, datetime.datetime
        ):
            return pb.Value(date=Date.of(value).days)
        case Kind.TIME if isinstance(value, (Time, datetime.time)):
            time = value if isinstance(value, Time) else Time.of(value)
            if not 0 <= time.nanos < 86_400 * 10**9:
                raise ValueError(f"time {time.nanos} out of range")
            return pb.Value(time=time.nanos)
        case Kind.TIMESTAMP:
            return pb.Value(timestamp=_timestamp(value, aware=False))
        case Kind.TIMESTAMP_TZ:
            return pb.Value(timestamp_tz=_timestamp(value, aware=True))
        case Kind.INTERVAL if isinstance(value, (Interval, datetime.timedelta)):
            i = value if isinstance(value, Interval) else Interval.of(value)
            return pb.Value(
                interval=pb.Interval(months=i.months, days=i.days, micros=i.micros)
            )
        case Kind.UUID if isinstance(value, uuid.UUID):
            return pb.Value(uuid=value.bytes)
        case Kind.UUID if isinstance(value, bytes) and len(value) == 16:
            return pb.Value(uuid=value)
        case Kind.JSONB if isinstance(value, str):
            return pb.Value(jsonb=value)
        case Kind.JSONB if isinstance(value, (dict, list)):
            return pb.Value(jsonb=json.dumps(value))
        case Kind.ARRAY if isinstance(value, (list, tuple)):
            assert ty.element is not None, "arrays have an element type"
            element = ty.element
            return pb.Value(
                array=pb.ValueList(values=[encode_value(element, v) for v in value])
            )
    raise ValueError(f"expected a {ty} value, got {type(value).__name__} {value!r}")


def decode_value(msg: pb.Value) -> object:
    """Decodes a value without its type, as the SDK's own types where Python's
    would lose information."""
    kind = msg.WhichOneof("kind")
    match kind:
        case None:
            return None
        case "date":
            return Date(msg.date)
        case "time":
            return Time(msg.time)
        case "timestamp":
            return Timestamp(msg.timestamp.seconds, msg.timestamp.nanos)
        case "timestamp_tz":
            return Timestamp(msg.timestamp_tz.seconds, msg.timestamp_tz.nanos)
        case "interval":
            i = msg.interval
            return Interval(i.months, i.days, i.micros)
        case "uuid":
            return uuid.UUID(bytes=msg.uuid)
        case "array":
            return tuple(decode_value(v) for v in msg.array.values)
        case _:
            return getattr(msg, kind)


def encode_row(columns: Sequence[Column], row: Row) -> pb.Row:
    """Encodes `row` in `columns`, or raises `ValueError`."""
    if len(row) != len(columns):
        raise ValueError(f"{len(row)} values for {len(columns)} columns")
    values = []
    for column, value in zip(columns, row, strict=True):
        if value is None and not column.nullable:
            raise ValueError(f"column {column.name}: null in a non-nullable column")
        try:
            values.append(encode_value(column.type, value))
        except ValueError as e:
            raise ValueError(f"column {column.name}: {e}") from None
    return pb.Row(values=values)


def decode_row(msg: pb.Row) -> tuple[object, ...]:
    return tuple(decode_value(v) for v in msg.values)
