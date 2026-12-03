// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The protocol's messages and services, and conversions between them and the SDK's types.
//!
//! Encoding (`From<&sdk>`) is total. Decoding (`TryFrom<proto>`) checks only that a message is
//! representable in the SDK's types, for example that a UUID has 16 bytes. Whether the values obey
//! the contract is for Materialize's writers to check, as for any connector.

use std::fmt;
use std::sync::Arc;
use std::time;

use mz_source_sdk::catalog::{
    ChangeShape as SdkChangeShape, Column as SdkColumn, Details as SdkDetails, Discovery,
    ExcludedColumn as SdkExcludedColumn, TableDesc as SdkTableDesc, TableRef as SdkTableRef,
    UnavailableTable as SdkUnavailableTable,
};
use mz_source_sdk::config::{
    Config as SdkConfig, ConfigValue as SdkConfigValue, GcpConnection as SdkGcpConnection,
    ResolvedConnection, Secret,
};
use mz_source_sdk::spec::{ConnectionKind, OptionType as SdkOptionType};
use mz_source_sdk::types::{
    DataType as SdkDataType, Date, Interval as SdkInterval, Key, Row as SdkRow, Time,
    Timestamp as SdkTimestamp, Value as SdkValue,
};
use mz_source_sdk::{
    Capabilities, Change as SdkChange, ChangeKind, ConnectorContext, ConnectorError,
    ConnectorInfo as SdkInfo, ErrorKind as SdkErrorKind, ErrorScope, OpenRequest as SdkOpenRequest,
    OptionSpec as SdkOptionSpec, ReaderTable as SdkReaderTable, SnapshotMode as SdkSnapshotMode,
    SnapshotTable as SdkSnapshotTable, TableId,
};

#[allow(
    clippy::as_conversions,
    clippy::clone_on_ref_ptr,
    clippy::enum_variant_names
)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/materialize.source.v1.rs"));
}

pub use generated::*;

/// The protocol revisions of package `v1` this crate speaks, inclusive.
pub const MIN_VERSION: u32 = 1;
pub const MAX_VERSION: u32 = 2;

/// The request header that carries the negotiated revision.
pub const VERSION_HEADER: &str = "materialize-protocol-version";

/// A message that does not describe a value of the SDK's types.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodeError(pub String);

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for DecodeError {}

fn malformed(message: impl Into<String>) -> DecodeError {
    DecodeError(message.into())
}

fn required<T>(field: Option<T>, what: &str) -> Result<T, DecodeError> {
    field.ok_or_else(|| malformed(format!("{what} is missing")))
}

fn index(i: usize) -> u32 {
    u32::try_from(i).expect("column indices fit in u32")
}

fn decode_index(i: u32) -> usize {
    usize::try_from(i).expect("u32 fits in usize")
}

fn decode_all<P, S>(items: Vec<P>) -> Result<Vec<S>, DecodeError>
where
    S: TryFrom<P, Error = DecodeError>,
{
    items.into_iter().map(S::try_from).collect()
}

impl From<&SdkConfig> for Config {
    fn from(config: &SdkConfig) -> Self {
        Config {
            values: config
                .iter()
                .map(|(name, value)| (name.to_string(), value.into()))
                .collect(),
        }
    }
}

impl TryFrom<Config> for SdkConfig {
    type Error = DecodeError;
    fn try_from(config: Config) -> Result<Self, DecodeError> {
        let mut out = SdkConfig::new();
        for (name, value) in config.values {
            let value = SdkConfigValue::try_from(value)
                .map_err(|e| malformed(format!("option {name}: {e}")))?;
            out.insert(name, value);
        }
        Ok(out)
    }
}

impl From<&SdkConfigValue> for ConfigValue {
    fn from(value: &SdkConfigValue) -> Self {
        use config_value::Kind;
        let kind = match value {
            SdkConfigValue::Text(text) => Kind::Text(text.clone()),
            SdkConfigValue::Int(int) => Kind::Int(*int),
            SdkConfigValue::Bool(b) => Kind::Bool(*b),
            SdkConfigValue::Duration(duration) => Kind::Duration(Duration {
                seconds: duration.as_secs(),
                nanos: duration.subsec_nanos(),
            }),
            SdkConfigValue::Secret(secret) => Kind::Secret(secret.expose().to_vec()),
            SdkConfigValue::Connection(ResolvedConnection::Gcp(gcp)) => {
                Kind::GcpConnection(GcpConnection {
                    service_account_key: gcp.service_account_key.expose().to_vec(),
                })
            }
        };
        ConfigValue { kind: Some(kind) }
    }
}

impl TryFrom<ConfigValue> for SdkConfigValue {
    type Error = DecodeError;
    fn try_from(value: ConfigValue) -> Result<Self, DecodeError> {
        use config_value::Kind;
        Ok(match required(value.kind, "value")? {
            Kind::Text(text) => SdkConfigValue::Text(text),
            Kind::Int(int) => SdkConfigValue::Int(int),
            Kind::Bool(b) => SdkConfigValue::Bool(b),
            Kind::Duration(Duration { seconds, nanos }) => {
                if nanos >= 1_000_000_000 {
                    return Err(malformed(format!("duration nanos {nanos} out of range")));
                }
                SdkConfigValue::Duration(time::Duration::new(seconds, nanos))
            }
            Kind::Secret(bytes) => SdkConfigValue::Secret(Secret::new(bytes)),
            Kind::GcpConnection(gcp) => {
                SdkConfigValue::Connection(ResolvedConnection::Gcp(SdkGcpConnection {
                    service_account_key: Secret::new(gcp.service_account_key),
                }))
            }
        })
    }
}

impl From<&SdkInfo> for ConnectorInfo {
    fn from(info: &SdkInfo) -> Self {
        let options = |specs: &[SdkOptionSpec]| specs.iter().map(OptionSpec::from).collect();
        ConnectorInfo {
            name: info.name.clone(),
            version: info.version.clone(),
            description: info.description.clone(),
            snapshot_mode: match info.capabilities.snapshot {
                SdkSnapshotMode::ExactAt => SnapshotMode::ExactAt,
                SdkSnapshotMode::AtCurrent => SnapshotMode::AtCurrent,
            }
            .into(),
            read_only_safe: info.capabilities.read_only_safe,
            prefers_single_replica: info.capabilities.prefers_single_replica,
            connection_options: options(&info.connection_options),
            source_options: options(&info.source_options),
            table_options: options(&info.table_options),
        }
    }
}

impl TryFrom<ConnectorInfo> for SdkInfo {
    type Error = DecodeError;
    fn try_from(info: ConnectorInfo) -> Result<Self, DecodeError> {
        let snapshot = match SnapshotMode::try_from(info.snapshot_mode) {
            Ok(SnapshotMode::ExactAt) => SdkSnapshotMode::ExactAt,
            Ok(SnapshotMode::AtCurrent) => SdkSnapshotMode::AtCurrent,
            Ok(SnapshotMode::Unspecified) | Err(_) => {
                return Err(malformed(format!(
                    "unknown snapshot mode {}",
                    info.snapshot_mode
                )));
            }
        };
        Ok(SdkInfo {
            name: info.name,
            version: info.version,
            description: info.description,
            capabilities: Capabilities {
                snapshot,
                read_only_safe: info.read_only_safe,
                prefers_single_replica: info.prefers_single_replica,
            },
            connection_options: decode_all(info.connection_options)?,
            source_options: decode_all(info.source_options)?,
            table_options: decode_all(info.table_options)?,
        })
    }
}

impl From<&SdkOptionSpec> for OptionSpec {
    fn from(spec: &SdkOptionSpec) -> Self {
        let ty = match spec.ty {
            SdkOptionType::Text => OptionType::Text,
            SdkOptionType::Int => OptionType::Int,
            SdkOptionType::Bool => OptionType::Bool,
            SdkOptionType::Duration => OptionType::Duration,
            SdkOptionType::Secret => OptionType::Secret,
            SdkOptionType::Connection(ConnectionKind::Gcp) => OptionType::GcpConnection,
        };
        OptionSpec {
            name: spec.name.clone(),
            r#type: ty.into(),
            required: spec.required,
            default_value: spec.default.as_ref().map(ConfigValue::from),
            alterable: spec.alterable,
            unsafe_only: spec.unsafe_only,
            description: spec.description.clone(),
        }
    }
}

impl TryFrom<OptionSpec> for SdkOptionSpec {
    type Error = DecodeError;
    fn try_from(spec: OptionSpec) -> Result<Self, DecodeError> {
        let ty = match OptionType::try_from(spec.r#type) {
            Ok(OptionType::Text) => SdkOptionType::Text,
            Ok(OptionType::Int) => SdkOptionType::Int,
            Ok(OptionType::Bool) => SdkOptionType::Bool,
            Ok(OptionType::Duration) => SdkOptionType::Duration,
            Ok(OptionType::Secret) => SdkOptionType::Secret,
            Ok(OptionType::GcpConnection) => SdkOptionType::Connection(ConnectionKind::Gcp),
            Ok(OptionType::Unspecified) | Err(_) => {
                return Err(malformed(format!(
                    "option {}: unknown type {}",
                    spec.name, spec.r#type
                )));
            }
        };
        Ok(SdkOptionSpec {
            ty,
            required: spec.required,
            default: spec
                .default_value
                .map(SdkConfigValue::try_from)
                .transpose()?,
            alterable: spec.alterable,
            unsafe_only: spec.unsafe_only,
            description: spec.description,
            name: spec.name,
        })
    }
}

impl From<&SdkTableRef> for TableRef {
    fn from(reference: &SdkTableRef) -> Self {
        TableRef {
            parts: reference.0.clone(),
        }
    }
}

impl From<TableRef> for SdkTableRef {
    fn from(reference: TableRef) -> Self {
        SdkTableRef(reference.parts)
    }
}

impl From<&SdkColumn> for Column {
    fn from(column: &SdkColumn) -> Self {
        Column {
            name: column.name.clone(),
            r#type: Some((&column.ty).into()),
            nullable: column.nullable,
        }
    }
}

impl TryFrom<Column> for SdkColumn {
    type Error = DecodeError;
    fn try_from(column: Column) -> Result<Self, DecodeError> {
        let ty = required(column.r#type, "column type")
            .and_then(SdkDataType::try_from)
            .map_err(|e| malformed(format!("column {}: {e}", column.name)))?;
        Ok(SdkColumn {
            name: column.name,
            ty,
            nullable: column.nullable,
        })
    }
}

impl From<&SdkDataType> for DataType {
    fn from(ty: &SdkDataType) -> Self {
        use data_type::Kind;
        let scalar = |scalar: ScalarType| Kind::Scalar(scalar.into());
        let kind = match ty {
            SdkDataType::Bool => scalar(ScalarType::Bool),
            SdkDataType::Int16 => scalar(ScalarType::Int16),
            SdkDataType::Int32 => scalar(ScalarType::Int32),
            SdkDataType::Int64 => scalar(ScalarType::Int64),
            SdkDataType::Float32 => scalar(ScalarType::Float32),
            SdkDataType::Float64 => scalar(ScalarType::Float64),
            SdkDataType::Numeric { precision, scale } => Kind::Numeric(NumericType {
                precision: precision.map(u32::from),
                scale: scale.map(u32::from),
            }),
            SdkDataType::Text => scalar(ScalarType::Text),
            SdkDataType::Bytes => scalar(ScalarType::Bytes),
            SdkDataType::Date => scalar(ScalarType::Date),
            SdkDataType::Time => scalar(ScalarType::Time),
            SdkDataType::Timestamp => scalar(ScalarType::Timestamp),
            SdkDataType::TimestampTz => scalar(ScalarType::TimestampTz),
            SdkDataType::Interval => scalar(ScalarType::Interval),
            SdkDataType::Uuid => scalar(ScalarType::Uuid),
            SdkDataType::Jsonb => scalar(ScalarType::Jsonb),
            SdkDataType::Array(element) => Kind::Array(Box::new(element.as_ref().into())),
            SdkDataType::Unsupported { upstream_type } => Kind::Unsupported(upstream_type.clone()),
        };
        DataType { kind: Some(kind) }
    }
}

impl TryFrom<DataType> for SdkDataType {
    type Error = DecodeError;
    fn try_from(ty: DataType) -> Result<Self, DecodeError> {
        use data_type::Kind;
        let digits = |d: Option<u32>| {
            d.map(|d| u8::try_from(d).map_err(|_| malformed(format!("numeric digits {d}"))))
                .transpose()
        };
        Ok(match required(ty.kind, "type")? {
            Kind::Scalar(scalar) => match ScalarType::try_from(scalar) {
                Ok(ScalarType::Bool) => SdkDataType::Bool,
                Ok(ScalarType::Int16) => SdkDataType::Int16,
                Ok(ScalarType::Int32) => SdkDataType::Int32,
                Ok(ScalarType::Int64) => SdkDataType::Int64,
                Ok(ScalarType::Float32) => SdkDataType::Float32,
                Ok(ScalarType::Float64) => SdkDataType::Float64,
                Ok(ScalarType::Text) => SdkDataType::Text,
                Ok(ScalarType::Bytes) => SdkDataType::Bytes,
                Ok(ScalarType::Date) => SdkDataType::Date,
                Ok(ScalarType::Time) => SdkDataType::Time,
                Ok(ScalarType::Timestamp) => SdkDataType::Timestamp,
                Ok(ScalarType::TimestampTz) => SdkDataType::TimestampTz,
                Ok(ScalarType::Interval) => SdkDataType::Interval,
                Ok(ScalarType::Uuid) => SdkDataType::Uuid,
                Ok(ScalarType::Jsonb) => SdkDataType::Jsonb,
                Ok(ScalarType::Unspecified) | Err(_) => {
                    return Err(malformed(format!("unknown scalar type {scalar}")));
                }
            },
            Kind::Numeric(numeric) => SdkDataType::Numeric {
                precision: digits(numeric.precision)?,
                scale: digits(numeric.scale)?,
            },
            Kind::Array(element) => SdkDataType::Array(Box::new((*element).try_into()?)),
            Kind::Unsupported(upstream_type) => SdkDataType::Unsupported { upstream_type },
        })
    }
}

impl From<&SdkChangeShape> for ChangeShape {
    fn from(shape: &SdkChangeShape) -> Self {
        use change_shape::Shape;
        let columns = |key: &[usize]| key.iter().copied().map(index).collect();
        let shape = match shape {
            SdkChangeShape::Upsert { key } => Shape::Upsert(UpsertShape { key: columns(key) }),
            SdkChangeShape::Differential { key } => Shape::Differential(DifferentialShape {
                key: key.as_deref().map(|key| KeyColumns {
                    columns: columns(key),
                }),
            }),
        };
        ChangeShape { shape: Some(shape) }
    }
}

impl TryFrom<ChangeShape> for SdkChangeShape {
    type Error = DecodeError;
    fn try_from(shape: ChangeShape) -> Result<Self, DecodeError> {
        use change_shape::Shape;
        let columns = |key: Vec<u32>| key.into_iter().map(decode_index).collect();
        Ok(match required(shape.shape, "change shape")? {
            Shape::Upsert(upsert) => SdkChangeShape::Upsert {
                key: columns(upsert.key),
            },
            Shape::Differential(differential) => SdkChangeShape::Differential {
                key: differential.key.map(|key| columns(key.columns)),
            },
        })
    }
}

impl From<&SdkDetails> for Details {
    fn from(details: &SdkDetails) -> Self {
        Details {
            version: details.version,
            bytes: details.bytes.clone(),
        }
    }
}

impl From<Details> for SdkDetails {
    fn from(details: Details) -> Self {
        SdkDetails {
            version: details.version,
            bytes: details.bytes,
        }
    }
}

impl From<&SdkTableDesc> for TableDesc {
    fn from(table: &SdkTableDesc) -> Self {
        TableDesc {
            reference: Some((&table.reference).into()),
            columns: table.columns.iter().map(Column::from).collect(),
            shape: Some((&table.shape).into()),
            details: Some((&table.details).into()),
        }
    }
}

impl TryFrom<TableDesc> for SdkTableDesc {
    type Error = DecodeError;
    fn try_from(table: TableDesc) -> Result<Self, DecodeError> {
        let reference = SdkTableRef::from(required(table.reference, "table reference")?);
        let context = |e: DecodeError| malformed(format!("table {reference}: {e}"));
        Ok(SdkTableDesc {
            columns: decode_all(table.columns).map_err(context)?,
            shape: required(table.shape, "change shape")
                .and_then(SdkChangeShape::try_from)
                .map_err(context)?,
            details: table.details.map(SdkDetails::from).unwrap_or_default(),
            reference,
        })
    }
}

impl From<&Discovery> for DiscoverResponse {
    fn from(discovery: &Discovery) -> Self {
        DiscoverResponse {
            error: None,
            tables: discovery.tables.iter().map(TableDesc::from).collect(),
            excluded_columns: discovery
                .excluded_columns
                .iter()
                .map(|excluded| ExcludedColumn {
                    table: Some((&excluded.table).into()),
                    column: excluded.column.clone(),
                    reason: excluded.reason.clone(),
                })
                .collect(),
            unavailable: discovery
                .unavailable
                .iter()
                .map(|unavailable| UnavailableTable {
                    reference: Some((&unavailable.reference).into()),
                    reason: unavailable.reason.clone(),
                    hint: unavailable.hint.clone(),
                })
                .collect(),
        }
    }
}

/// Decodes a successful [`DiscoverResponse`].
pub fn discovery(response: DiscoverResponse) -> Result<Discovery, DecodeError> {
    let reference =
        |reference: Option<TableRef>| required(reference, "table reference").map(SdkTableRef::from);
    Ok(Discovery {
        tables: decode_all(response.tables)?,
        excluded_columns: response
            .excluded_columns
            .into_iter()
            .map(|excluded| {
                Ok(SdkExcludedColumn {
                    table: reference(excluded.table)?,
                    column: excluded.column,
                    reason: excluded.reason,
                })
            })
            .collect::<Result<_, DecodeError>>()?,
        unavailable: response
            .unavailable
            .into_iter()
            .map(|unavailable| {
                Ok(SdkUnavailableTable {
                    reference: reference(unavailable.reference)?,
                    reason: unavailable.reason,
                    hint: unavailable.hint,
                })
            })
            .collect::<Result<_, DecodeError>>()?,
    })
}

impl From<&SdkReaderTable> for ReaderTable {
    fn from(table: &SdkReaderTable) -> Self {
        ReaderTable {
            id: table.id.0,
            reference: Some((&table.reference).into()),
            columns: table.columns.iter().map(Column::from).collect(),
            shape: Some((&table.shape).into()),
            details: Some((&table.details).into()),
            options: Some((&table.options).into()),
            ingested: table.ingested.clone(),
        }
    }
}

impl TryFrom<ReaderTable> for SdkReaderTable {
    type Error = DecodeError;
    fn try_from(table: ReaderTable) -> Result<Self, DecodeError> {
        let desc = SdkTableDesc::try_from(TableDesc {
            reference: table.reference,
            columns: table.columns,
            shape: table.shape,
            details: table.details,
        })?;
        Ok(SdkReaderTable {
            id: TableId(table.id),
            reference: desc.reference,
            ingested: table.ingested,
            columns: desc.columns,
            shape: desc.shape,
            details: desc.details,
            options: table.options.unwrap_or_default().try_into()?,
        })
    }
}

impl From<&SdkOpenRequest> for Reader {
    fn from(request: &SdkOpenRequest) -> Self {
        Reader {
            connection: Some((&request.connection).into()),
            source: Some((&request.source).into()),
            tables: request.tables.iter().map(ReaderTable::from).collect(),
        }
    }
}

/// Decodes a [`Reader`] into the request that opens it, with the server's `context`.
pub fn open_request(
    reader: Reader,
    context: Arc<dyn ConnectorContext>,
) -> Result<SdkOpenRequest, DecodeError> {
    Ok(SdkOpenRequest {
        context,
        connection: reader.connection.unwrap_or_default().try_into()?,
        source: reader.source.unwrap_or_default().try_into()?,
        tables: decode_all(reader.tables)?,
    })
}

impl From<&SdkSnapshotTable> for SnapshotTable {
    fn from(table: &SdkSnapshotTable) -> Self {
        SnapshotTable {
            table: table.table.0,
            frontier: table.frontier.0,
        }
    }
}

impl From<SnapshotTable> for SdkSnapshotTable {
    fn from(table: SnapshotTable) -> Self {
        SdkSnapshotTable {
            table: TableId(table.table),
            frontier: table.frontier.into(),
        }
    }
}

impl From<&SdkValue> for Value {
    fn from(value: &SdkValue) -> Self {
        use value::Kind;
        let timestamp = |ts: &SdkTimestamp| Timestamp {
            seconds: ts.seconds,
            nanos: ts.nanos,
        };
        let kind = match value {
            SdkValue::Null => None,
            SdkValue::Bool(b) => Some(Kind::Bool(*b)),
            SdkValue::Int16(i) => Some(Kind::Int16(i32::from(*i))),
            SdkValue::Int32(i) => Some(Kind::Int32(*i)),
            SdkValue::Int64(i) => Some(Kind::Int64(*i)),
            SdkValue::Float32(f) => Some(Kind::Float32(*f)),
            SdkValue::Float64(f) => Some(Kind::Float64(*f)),
            SdkValue::Numeric(text) => Some(Kind::Numeric(text.clone())),
            SdkValue::Text(text) => Some(Kind::Text(text.clone())),
            SdkValue::Bytes(bytes) => Some(Kind::Bytes(bytes.clone())),
            SdkValue::Date(date) => Some(Kind::Date(date.days)),
            SdkValue::Time(t) => Some(Kind::Time(t.nanos)),
            SdkValue::Timestamp(ts) => Some(Kind::Timestamp(timestamp(ts))),
            SdkValue::TimestampTz(ts) => Some(Kind::TimestampTz(timestamp(ts))),
            SdkValue::Interval(i) => Some(Kind::Interval(Interval {
                months: i.months,
                days: i.days,
                micros: i.micros,
            })),
            SdkValue::Uuid(uuid) => Some(Kind::Uuid(uuid.to_vec())),
            SdkValue::Jsonb(text) => Some(Kind::Jsonb(text.clone())),
            SdkValue::Array(values) => Some(Kind::Array(ValueList {
                values: values.iter().map(Value::from).collect(),
            })),
        };
        Value { kind }
    }
}

impl TryFrom<Value> for SdkValue {
    type Error = DecodeError;
    fn try_from(value: Value) -> Result<Self, DecodeError> {
        use value::Kind;
        let timestamp = |ts: Timestamp| SdkTimestamp {
            seconds: ts.seconds,
            nanos: ts.nanos,
        };
        let Some(kind) = value.kind else {
            return Ok(SdkValue::Null);
        };
        Ok(match kind {
            Kind::Bool(b) => SdkValue::Bool(b),
            Kind::Int16(i) => SdkValue::Int16(
                i16::try_from(i).map_err(|_| malformed(format!("int16 value {i} out of range")))?,
            ),
            Kind::Int32(i) => SdkValue::Int32(i),
            Kind::Int64(i) => SdkValue::Int64(i),
            Kind::Float32(f) => SdkValue::Float32(f),
            Kind::Float64(f) => SdkValue::Float64(f),
            Kind::Numeric(text) => SdkValue::Numeric(text),
            Kind::Text(text) => SdkValue::Text(text),
            Kind::Bytes(bytes) => SdkValue::Bytes(bytes),
            Kind::Date(days) => SdkValue::Date(Date { days }),
            Kind::Time(nanos) => SdkValue::Time(Time { nanos }),
            Kind::Timestamp(ts) => SdkValue::Timestamp(timestamp(ts)),
            Kind::TimestampTz(ts) => SdkValue::TimestampTz(timestamp(ts)),
            Kind::Interval(i) => SdkValue::Interval(SdkInterval {
                months: i.months,
                days: i.days,
                micros: i.micros,
            }),
            Kind::Uuid(bytes) => {
                let len = bytes.len();
                SdkValue::Uuid(
                    bytes
                        .try_into()
                        .map_err(|_| malformed(format!("uuid of {len} bytes")))?,
                )
            }
            Kind::Jsonb(text) => SdkValue::Jsonb(text),
            Kind::Array(list) => SdkValue::Array(decode_all(list.values)?),
        })
    }
}

impl From<&SdkRow> for Row {
    fn from(row: &SdkRow) -> Self {
        Row {
            values: row.0.iter().map(Value::from).collect(),
        }
    }
}

impl TryFrom<Row> for SdkRow {
    type Error = DecodeError;
    fn try_from(row: Row) -> Result<Self, DecodeError> {
        Ok(SdkRow(decode_all(row.values)?))
    }
}

impl From<&Key> for Row {
    fn from(key: &Key) -> Self {
        Row {
            values: key.0.iter().map(Value::from).collect(),
        }
    }
}

impl TryFrom<Row> for Key {
    type Error = DecodeError;
    fn try_from(row: Row) -> Result<Self, DecodeError> {
        Ok(Key(decode_all(row.values)?))
    }
}

impl From<&SdkChange> for Change {
    fn from(change: &SdkChange) -> Self {
        use change::Kind;
        let kind = match &change.kind {
            ChangeKind::Upsert(row) => Kind::Upsert(row.into()),
            ChangeKind::Delete(key) => Kind::Delete(key.into()),
            ChangeKind::Insert(row) => Kind::Insert(row.into()),
            ChangeKind::Retract(row) => Kind::Retract(row.into()),
        };
        Change {
            table: change.table.0,
            kind: Some(kind),
        }
    }
}

impl TryFrom<Change> for SdkChange {
    type Error = DecodeError;
    fn try_from(change: Change) -> Result<Self, DecodeError> {
        use change::Kind;
        let kind = match required(change.kind, "change kind")? {
            Kind::Upsert(row) => ChangeKind::Upsert(row.try_into()?),
            Kind::Delete(key) => ChangeKind::Delete(key.try_into()?),
            Kind::Insert(row) => ChangeKind::Insert(row.try_into()?),
            Kind::Retract(row) => ChangeKind::Retract(row.try_into()?),
        };
        Ok(SdkChange {
            table: TableId(change.table),
            kind,
        })
    }
}

/// Decodes the columns of a [`Schema`] event.
pub fn columns(columns: Vec<Column>) -> Result<Vec<SdkColumn>, DecodeError> {
    decode_all(columns)
}

/// Decodes rows.
pub fn rows(rows: Vec<Row>) -> Result<Vec<SdkRow>, DecodeError> {
    decode_all(rows)
}

/// Decodes changes.
pub fn changes(changes: Vec<Change>) -> Result<Vec<SdkChange>, DecodeError> {
    decode_all(changes)
}

impl From<&ConnectorError> for Error {
    /// A remote cannot declare a contract violation, so one becomes transient.
    fn from(error: &ConnectorError) -> Self {
        let kind = match error.kind() {
            SdkErrorKind::Definite => ErrorKind::Definite,
            SdkErrorKind::Internal => ErrorKind::Internal,
            SdkErrorKind::Transient | SdkErrorKind::ContractViolation => ErrorKind::Transient,
        };
        Error {
            kind: kind.into(),
            table: match error.scope() {
                ErrorScope::Source => None,
                ErrorScope::Table(table) => Some(table.0),
            },
            message: error.message().to_string(),
            detail: error.detail().map(str::to_string),
            hint: error.hint().map(str::to_string),
        }
    }
}

impl From<Error> for ConnectorError {
    /// Unspecified and unknown kinds become transient errors, so a remote can never make a
    /// definite error, which is permanent, by accident.
    fn from(error: Error) -> Self {
        let mut out = match ErrorKind::try_from(error.kind) {
            Ok(ErrorKind::Definite) => ConnectorError::definite(error.message),
            Ok(ErrorKind::Internal) => ConnectorError::internal(error.message),
            Ok(ErrorKind::Transient | ErrorKind::Unspecified) | Err(_) => {
                ConnectorError::transient(error.message)
            }
        };
        if let Some(table) = error.table {
            out = out.for_table(TableId(table));
        }
        if let Some(detail) = error.detail {
            out = out.with_detail(detail);
        }
        if let Some(hint) = error.hint {
            out = out.with_hint(hint);
        }
        out
    }
}
