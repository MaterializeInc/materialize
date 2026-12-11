// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The mapping from `mz-source-sdk` types and values onto Materialize's.
//!
//! Planning uses [`TableProjection`] to describe a table created from an upstream table, and the
//! source runtime uses the same projection to convert rows, so the two cannot disagree on column
//! order or types.

use std::collections::BTreeSet;

use chrono::{DateTime, NaiveTime};
use mz_repr::adt::array::ArrayDimension;
use mz_repr::adt::date::Date;
use mz_repr::adt::interval::Interval;
use mz_repr::adt::numeric::{self, NumericMaxScale};
use mz_repr::adt::timestamp::CheckedTimestamp;
use mz_repr::strconv::{self, Nestable};
use mz_repr::{Datum, RelationDesc, RowPacker, SqlColumnType, SqlScalarType};
use mz_source_sdk::catalog::{ChangeShape, TableDesc};
use mz_source_sdk::types::{self as sdk, DataType, Value};

/// The Materialize type of an upstream type, or `None` if the type is or contains
/// [`DataType::Unsupported`], which can only be ingested as text.
pub fn scalar_type(ty: &DataType) -> Option<SqlScalarType> {
    Some(match ty {
        DataType::Bool => SqlScalarType::Bool,
        DataType::Int16 => SqlScalarType::Int16,
        DataType::Int32 => SqlScalarType::Int32,
        DataType::Int64 => SqlScalarType::Int64,
        DataType::Float32 => SqlScalarType::Float32,
        DataType::Float64 => SqlScalarType::Float64,
        DataType::Numeric { scale, .. } => SqlScalarType::Numeric {
            max_scale: scale.and_then(|scale| NumericMaxScale::try_from(usize::from(scale)).ok()),
        },
        DataType::Text => SqlScalarType::String,
        DataType::Bytes => SqlScalarType::Bytes,
        DataType::Date => SqlScalarType::Date,
        DataType::Time => SqlScalarType::Time,
        DataType::Timestamp => SqlScalarType::Timestamp { precision: None },
        DataType::TimestampTz => SqlScalarType::TimestampTz { precision: None },
        DataType::Interval => SqlScalarType::Interval,
        DataType::Uuid => SqlScalarType::Uuid,
        DataType::Jsonb => SqlScalarType::Jsonb,
        DataType::Array(element) => SqlScalarType::Array(Box::new(scalar_type(element)?)),
        DataType::Unsupported { .. } => return None,
    })
}

/// Why an upstream table cannot be ingested with the requested options.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ProjectionError {
    #[error("column {0} does not exist in the upstream table")]
    UnknownColumn(String),
    #[error("column {0} is both a text column and excluded")]
    TextAndExcluded(String),
    #[error("key column {0} cannot be excluded")]
    ExcludedKeyColumn(String),
    #[error(
        "column {column} has upstream type {upstream_type}, which can only be ingested as text"
    )]
    UnsupportedType {
        column: String,
        upstream_type: String,
    },
    #[error("the upstream table has more than one column named {0}")]
    DuplicateColumn(String),
    #[error("the upstream table's key refers to column {0}, which does not exist")]
    InvalidKey(usize),
}

impl ProjectionError {
    pub fn hint(&self) -> Option<String> {
        match self {
            ProjectionError::UnsupportedType { column, .. } => {
                Some(format!("Add {column} to TEXT COLUMNS or EXCLUDE COLUMNS."))
            }
            _ => None,
        }
    }
}

/// How one column of a Materialize table is produced from an upstream column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputColumn {
    /// The column's name, which is the same upstream and in Materialize.
    pub name: String,
    /// The column's position in [`TableDesc::columns`].
    pub upstream_index: usize,
    pub upstream_type: DataType,
    /// Whether the column is in `TEXT COLUMNS`.
    pub as_text: bool,
    pub column_type: SqlColumnType,
}

/// The Materialize table made from an upstream table: its discovered columns minus
/// `EXCLUDE COLUMNS`, in upstream order, with `TEXT COLUMNS` as `text`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableProjection {
    pub columns: Vec<OutputColumn>,
    /// The positions in [`Self::columns`] of the change shape's key columns, in key order.
    ///
    /// Always `Some` for `Upsert` tables, where it identifies rows. For `Differential` tables it
    /// is the declared key, if any, and `None` when a key column is excluded.
    pub key: Option<Vec<usize>>,
}

impl TableProjection {
    pub fn new(
        table: &TableDesc,
        text_columns: &[String],
        exclude_columns: &[String],
    ) -> Result<Self, ProjectionError> {
        let mut names = BTreeSet::new();
        for column in &table.columns {
            if !names.insert(column.name.as_str()) {
                return Err(ProjectionError::DuplicateColumn(column.name.clone()));
            }
        }
        for name in text_columns.iter().chain(exclude_columns) {
            if !names.contains(name.as_str()) {
                return Err(ProjectionError::UnknownColumn(name.clone()));
            }
        }
        if let Some(name) = text_columns.iter().find(|c| exclude_columns.contains(c)) {
            return Err(ProjectionError::TextAndExcluded(name.clone()));
        }

        let mut columns = Vec::new();
        let mut output_index = vec![None; table.columns.len()];
        for (upstream_index, column) in table.columns.iter().enumerate() {
            if exclude_columns.contains(&column.name) {
                continue;
            }
            let as_text = text_columns.contains(&column.name);
            let scalar_type = if as_text {
                SqlScalarType::String
            } else {
                scalar_type(&column.ty).ok_or_else(|| ProjectionError::UnsupportedType {
                    column: column.name.clone(),
                    upstream_type: upstream_type_name(&column.ty),
                })?
            };
            output_index[upstream_index] = Some(columns.len());
            columns.push(OutputColumn {
                name: column.name.clone(),
                upstream_index,
                upstream_type: column.ty.clone(),
                as_text,
                column_type: scalar_type.nullable(column.nullable),
            });
        }

        let map_key = |key: &[usize]| -> Result<Result<Vec<usize>, String>, ProjectionError> {
            let mut mapped = Vec::with_capacity(key.len());
            for &index in key {
                let column = table
                    .columns
                    .get(index)
                    .ok_or(ProjectionError::InvalidKey(index))?;
                match output_index[index] {
                    Some(output) => mapped.push(output),
                    None => return Ok(Err(column.name.clone())),
                }
            }
            Ok(Ok(mapped))
        };
        let key = match &table.shape {
            ChangeShape::Upsert { key } => {
                Some(map_key(key)?.map_err(ProjectionError::ExcludedKeyColumn)?)
            }
            ChangeShape::Differential { key: Some(key) } => map_key(key)?.ok(),
            ChangeShape::Differential { key: None } => None,
        };

        Ok(TableProjection { columns, key })
    }

    /// The table's relation description, with its key if it has one.
    pub fn relation_desc(&self) -> RelationDesc {
        let mut builder = RelationDesc::builder();
        for column in &self.columns {
            builder = builder.with_column(column.name.as_str(), column.column_type.clone());
        }
        if let Some(key) = &self.key {
            builder = builder.with_key(key.clone());
        }
        builder.finish()
    }
}

fn upstream_type_name(ty: &DataType) -> String {
    match ty {
        DataType::Unsupported { upstream_type } => upstream_type.clone(),
        DataType::Array(element) => format!("{}[]", upstream_type_name(element)),
        other => format!("{other:?}"),
    }
}

/// Why a value cannot be converted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConvertError {
    /// The value is not a value of the column's upstream type, or breaks a range the SDK
    /// documents for it. The connector broke the contract.
    TypeMismatch,
    /// Materialize cannot represent the value. This is a fact about the value, so it is a
    /// deterministic error for the row that holds it.
    Invalid(String),
}

impl OutputColumn {
    /// Pushes `value`, a value of [`Self::upstream_type`], as a datum of [`Self::column_type`].
    /// `text` is scratch space for `TEXT COLUMNS`, which callers reuse across values.
    ///
    /// On error the packer may hold a partial datum, so the caller must discard the row.
    #[inline]
    pub fn push_value(
        &self,
        packer: &mut RowPacker,
        value: &Value,
        text: &mut String,
    ) -> Result<(), ConvertError> {
        if let Value::Null = value {
            if !self.column_type.nullable {
                return Err(ConvertError::Invalid(
                    "null value in a non-nullable column".into(),
                ));
            }
            packer.push(Datum::Null);
            return Ok(());
        }
        if self.as_text {
            text.clear();
            format_value(text, &self.upstream_type, value)?;
            packer.push(Datum::String(text));
            Ok(())
        } else {
            push_native(packer, &self.upstream_type, value)
        }
    }

    /// As [`Self::push_value`], for a column of an `Upsert` key. A value that Materialize stores
    /// truncated is invalid there, because truncation would merge distinct upstream keys.
    #[inline]
    pub fn push_key_value(
        &self,
        packer: &mut RowPacker,
        value: &Value,
        text: &mut String,
    ) -> Result<(), ConvertError> {
        if is_truncated(value) {
            return Err(ConvertError::Invalid(
                "a key value finer than a microsecond, which Materialize cannot store exactly"
                    .into(),
            ));
        }
        self.push_value(packer, value, text)
    }
}

/// Whether [`convert_time`] or [`convert_timestamp`] drops part of `value`.
fn is_truncated(value: &Value) -> bool {
    match value {
        Value::Time(time) => time.nanos % 1000 != 0,
        Value::Timestamp(ts) | Value::TimestampTz(ts) => ts.nanos % 1000 != 0,
        Value::Array(values) => values.iter().any(is_truncated),
        _ => false,
    }
}

fn push_native(packer: &mut RowPacker, ty: &DataType, value: &Value) -> Result<(), ConvertError> {
    match (ty, value) {
        (_, Value::Null) => packer.push(Datum::Null),
        (DataType::Bool, Value::Bool(b)) => {
            packer.push(if *b { Datum::True } else { Datum::False })
        }
        (DataType::Int16, Value::Int16(i)) => packer.push(Datum::Int16(*i)),
        (DataType::Int32, Value::Int32(i)) => packer.push(Datum::Int32(*i)),
        (DataType::Int64, Value::Int64(i)) => packer.push(Datum::Int64(*i)),
        (DataType::Float32, Value::Float32(f)) => packer.push(Datum::Float32((*f).into())),
        (DataType::Float64, Value::Float64(f)) => packer.push(Datum::Float64((*f).into())),
        (DataType::Numeric { scale, .. }, Value::Numeric(text)) => {
            let mut n =
                strconv::parse_numeric(text).map_err(|e| ConvertError::Invalid(e.to_string()))?;
            if let Some(scale) = scale.filter(|s| *s <= numeric::NUMERIC_DATUM_MAX_PRECISION) {
                numeric::rescale(&mut n.0, scale).map_err(|_| {
                    ConvertError::Invalid(format!(
                        "numeric value {text} does not fit in numeric with scale {scale}"
                    ))
                })?;
            }
            packer.push(Datum::Numeric(n));
        }
        (DataType::Text, Value::Text(text)) => packer.push(Datum::String(text)),
        (DataType::Bytes, Value::Bytes(bytes)) => packer.push(Datum::Bytes(bytes)),
        (DataType::Date, Value::Date(date)) => packer.push(Datum::Date(convert_date(*date)?)),
        (DataType::Time, Value::Time(time)) => packer.push(Datum::Time(convert_time(*time)?)),
        (DataType::Timestamp, Value::Timestamp(ts)) => {
            let ts = convert_timestamp(*ts)?.naive_utc();
            let ts = CheckedTimestamp::from_timestamplike(ts)
                .map_err(|e| ConvertError::Invalid(e.to_string()))?;
            packer.push(Datum::Timestamp(ts));
        }
        (DataType::TimestampTz, Value::TimestampTz(ts)) => {
            let ts = CheckedTimestamp::from_timestamplike(convert_timestamp(*ts)?)
                .map_err(|e| ConvertError::Invalid(e.to_string()))?;
            packer.push(Datum::TimestampTz(ts));
        }
        (DataType::Interval, Value::Interval(iv)) => packer.push(Datum::Interval(Interval::new(
            iv.months, iv.days, iv.micros,
        ))),
        (DataType::Uuid, Value::Uuid(bytes)) => {
            packer.push(Datum::Uuid(uuid::Uuid::from_bytes(*bytes)))
        }
        (DataType::Jsonb, Value::Jsonb(text)) => {
            let jsonb =
                strconv::parse_jsonb(text).map_err(|e| ConvertError::Invalid(e.to_string()))?;
            packer.push(jsonb.as_ref().into_datum());
        }
        (DataType::Array(element), Value::Array(values)) => {
            if matches!(**element, DataType::Array(_)) {
                return Err(ConvertError::TypeMismatch);
            }
            let dims: &[ArrayDimension] = &[ArrayDimension {
                lower_bound: 1,
                length: values.len(),
            }];
            // Materialize represents an empty array with no dimensions.
            let dims = if values.is_empty() { &[] } else { dims };
            let mut result = Ok(());
            packer
                .push_array_with_row_major(dims.iter().copied(), |packer| {
                    for value in values {
                        // Keep the element count right after an error, since the row is
                        // discarded anyway.
                        if result.is_ok() {
                            result = push_native(packer, element, value);
                        }
                        if result.is_err() {
                            packer.push(Datum::Null);
                        }
                    }
                    values.len()
                })
                .map_err(|e| ConvertError::Invalid(e.to_string()))?;
            result?;
        }
        _ => return Err(ConvertError::TypeMismatch),
    }
    Ok(())
}

/// Writes `value` as Materialize's text output for its type, for `TEXT COLUMNS`.
///
/// `Numeric` and `Unsupported` values are written as the connector sent them, so a numeric that
/// Materialize cannot represent can still be ingested as text.
fn format_value(buf: &mut String, ty: &DataType, value: &Value) -> Result<Nestable, ConvertError> {
    Ok(match (ty, value) {
        (DataType::Bool, Value::Bool(b)) => strconv::format_bool(buf, *b),
        (DataType::Int16, Value::Int16(i)) => strconv::format_int16(buf, *i),
        (DataType::Int32, Value::Int32(i)) => strconv::format_int32(buf, *i),
        (DataType::Int64, Value::Int64(i)) => strconv::format_int64(buf, *i),
        (DataType::Float32, Value::Float32(f)) => strconv::format_float32(buf, *f),
        (DataType::Float64, Value::Float64(f)) => strconv::format_float64(buf, *f),
        (DataType::Numeric { .. }, Value::Numeric(text)) => {
            buf.push_str(text);
            Nestable::Yes
        }
        (DataType::Text, Value::Text(text)) | (DataType::Unsupported { .. }, Value::Text(text)) => {
            strconv::format_string(buf, text)
        }
        (DataType::Bytes, Value::Bytes(bytes)) => strconv::format_bytes(buf, bytes),
        (DataType::Date, Value::Date(date)) => strconv::format_date(buf, convert_date(*date)?),
        (DataType::Time, Value::Time(time)) => strconv::format_time(buf, convert_time(*time)?),
        (DataType::Timestamp, Value::Timestamp(ts)) => {
            strconv::format_timestamp(buf, &convert_timestamp(*ts)?.naive_utc())
        }
        (DataType::TimestampTz, Value::TimestampTz(ts)) => {
            strconv::format_timestamptz(buf, &convert_timestamp(*ts)?)
        }
        (DataType::Interval, Value::Interval(iv)) => {
            strconv::format_interval(buf, Interval::new(iv.months, iv.days, iv.micros))
        }
        (DataType::Uuid, Value::Uuid(bytes)) => {
            strconv::format_uuid(buf, uuid::Uuid::from_bytes(*bytes))
        }
        (DataType::Jsonb, Value::Jsonb(text)) => {
            let jsonb =
                strconv::parse_jsonb(text).map_err(|e| ConvertError::Invalid(e.to_string()))?;
            strconv::format_jsonb(buf, jsonb.as_ref())
        }
        (DataType::Array(element), Value::Array(values)) => {
            if matches!(**element, DataType::Array(_)) {
                return Err(ConvertError::TypeMismatch);
            }
            let dims: &[ArrayDimension] = &[ArrayDimension {
                lower_bound: 1,
                length: values.len(),
            }];
            let dims = if values.is_empty() { &[] } else { dims };
            strconv::format_array(buf, dims, values, |writer, value| match value {
                Value::Null => Ok(writer.write_null()),
                value => format_value(writer.nonnull_buffer(), element, value),
            })?
        }
        _ => return Err(ConvertError::TypeMismatch),
    })
}

fn convert_date(date: sdk::Date) -> Result<Date, ConvertError> {
    Date::from_unix_epoch(date.days).map_err(|e| ConvertError::Invalid(e.to_string()))
}

const NANOS_PER_DAY: u64 = 86_400 * 1_000_000_000;

/// Truncates to the microsecond, as Materialize stores times, for the reason
/// [`convert_timestamp`] gives.
fn convert_time(time: sdk::Time) -> Result<NaiveTime, ConvertError> {
    if time.nanos >= NANOS_PER_DAY {
        return Err(ConvertError::TypeMismatch);
    }
    let micros = time.nanos / 1000;
    let secs = u32::try_from(micros / 1_000_000).expect("below 86400");
    let nanos = u32::try_from(micros % 1_000_000 * 1000).expect("below one second");
    Ok(NaiveTime::from_num_seconds_from_midnight_opt(secs, nanos).expect("valid time of day"))
}

/// Truncates toward negative infinity to the microsecond, as Materialize stores timestamps.
/// Rounding would carry the last nanoseconds of a second into the next one, and could move a
/// value across a day or year boundary, for example past 9999-12-31 into year 10000.
fn convert_timestamp(ts: sdk::Timestamp) -> Result<DateTime<chrono::Utc>, ConvertError> {
    if ts.nanos >= 1_000_000_000 {
        return Err(ConvertError::TypeMismatch);
    }
    // `nanos` is not negative, so dividing it floors the whole value.
    let micros = i64::from(ts.nanos / 1000);
    ts.seconds
        .checked_mul(1_000_000)
        .and_then(|m| m.checked_add(micros))
        .and_then(DateTime::from_timestamp_micros)
        .ok_or_else(|| {
            ConvertError::Invalid(format!(
                "timestamp {}s {}ns since the Unix epoch is out of range",
                ts.seconds, ts.nanos
            ))
        })
}

#[cfg(test)]
mod tests {
    use mz_repr::Row;
    use mz_source_sdk::catalog::{Column, Details, TableRef};
    use mz_source_sdk::types::{Interval as SdkInterval, Timestamp as SdkTimestamp};

    use super::*;

    fn column(name: &str, ty: DataType, nullable: bool) -> Column {
        Column {
            name: name.into(),
            ty,
            nullable,
        }
    }

    fn table(columns: Vec<Column>, shape: ChangeShape) -> TableDesc {
        TableDesc {
            reference: TableRef(vec!["t".into()]),
            columns,
            shape,
            details: Details::default(),
        }
    }

    fn output(ty: DataType, nullable: bool, as_text: bool) -> OutputColumn {
        let scalar = if as_text {
            SqlScalarType::String
        } else {
            scalar_type(&ty).expect("supported")
        };
        OutputColumn {
            name: "c".into(),
            upstream_index: 0,
            upstream_type: ty,
            as_text,
            column_type: scalar.nullable(nullable),
        }
    }

    fn convert(column: &OutputColumn, value: Value) -> Result<Row, ConvertError> {
        let mut row = Row::default();
        // Scratch left over from another value must not leak into this one.
        let mut text = "stale".to_string();
        column.push_value(&mut row.packer(), &value, &mut text)?;
        Ok(row)
    }

    fn text(ty: DataType, value: Value) -> String {
        let row = convert(&output(ty, true, true), value).expect("converts");
        row.unpack_first().unwrap_str().to_string()
    }

    #[mz_ore::test]
    fn scalar_types() {
        assert_eq!(scalar_type(&DataType::Int64), Some(SqlScalarType::Int64));
        assert_eq!(
            scalar_type(&DataType::Numeric {
                precision: Some(38),
                scale: Some(9)
            }),
            Some(SqlScalarType::Numeric {
                max_scale: Some(NumericMaxScale::try_from(9usize).unwrap())
            })
        );
        assert_eq!(
            scalar_type(&DataType::Numeric {
                precision: None,
                scale: None
            }),
            Some(SqlScalarType::Numeric { max_scale: None })
        );
        assert_eq!(
            scalar_type(&DataType::Array(Box::new(DataType::Text))),
            Some(SqlScalarType::Array(Box::new(SqlScalarType::String)))
        );
        let unsupported = DataType::Unsupported {
            upstream_type: "PROTO".into(),
        };
        assert_eq!(scalar_type(&unsupported), None);
        assert_eq!(scalar_type(&DataType::Array(Box::new(unsupported))), None);
    }

    #[mz_ore::test]
    fn projection_maps_columns_and_key() {
        let desc = table(
            vec![
                column("a", DataType::Int64, true),
                column("id", DataType::Int64, false),
                column(
                    "p",
                    DataType::Unsupported {
                        upstream_type: "PROTO".into(),
                    },
                    true,
                ),
                column("skip", DataType::Text, true),
            ],
            ChangeShape::Upsert { key: vec![1] },
        );
        let projection =
            TableProjection::new(&desc, &["p".into()], &["skip".into()]).expect("valid");
        let names: Vec<_> = projection.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["a", "id", "p"]);
        assert_eq!(projection.key, Some(vec![1]));
        assert!(projection.columns[2].as_text);
        assert_eq!(
            projection.columns[2].column_type,
            SqlScalarType::String.nullable(true)
        );
        assert_eq!(projection.relation_desc().typ().keys, vec![vec![1]]);

        // The key keeps its own order, not column order.
        let desc = table(
            vec![
                column("a", DataType::Int64, false),
                column("b", DataType::Text, false),
            ],
            ChangeShape::Upsert { key: vec![1, 0] },
        );
        let projection = TableProjection::new(&desc, &[], &[]).expect("valid");
        assert_eq!(projection.key, Some(vec![1, 0]));
    }

    #[mz_ore::test]
    fn projection_errors() {
        let desc = table(
            vec![
                column("id", DataType::Int64, false),
                column(
                    "p",
                    DataType::Unsupported {
                        upstream_type: "PROTO".into(),
                    },
                    true,
                ),
            ],
            ChangeShape::Upsert { key: vec![0] },
        );
        assert_eq!(
            TableProjection::new(&desc, &[], &[]),
            Err(ProjectionError::UnsupportedType {
                column: "p".into(),
                upstream_type: "PROTO".into()
            })
        );
        assert_eq!(
            TableProjection::new(&desc, &[], &["id".into(), "p".into()]),
            Err(ProjectionError::ExcludedKeyColumn("id".into()))
        );
        assert_eq!(
            TableProjection::new(&desc, &["nope".into()], &["p".into()]),
            Err(ProjectionError::UnknownColumn("nope".into()))
        );
        assert_eq!(
            TableProjection::new(&desc, &["p".into()], &["p".into()]),
            Err(ProjectionError::TextAndExcluded("p".into()))
        );

        // An excluded key column only drops a differential table's declared key.
        let desc = table(
            vec![
                column("id", DataType::Int64, false),
                column("v", DataType::Text, true),
            ],
            ChangeShape::Differential { key: Some(vec![0]) },
        );
        let projection = TableProjection::new(&desc, &[], &["id".into()]).expect("valid");
        assert_eq!(projection.key, None);

        let dup = table(
            vec![
                column("a", DataType::Int64, true),
                column("a", DataType::Text, true),
            ],
            ChangeShape::Differential { key: None },
        );
        assert_eq!(
            TableProjection::new(&dup, &[], &[]),
            Err(ProjectionError::DuplicateColumn("a".into()))
        );
    }

    #[mz_ore::test]
    fn native_values() {
        let row = convert(&output(DataType::Int64, false, false), Value::Int64(7)).unwrap();
        assert_eq!(row.unpack_first(), Datum::Int64(7));

        let numeric = DataType::Numeric {
            precision: Some(38),
            scale: Some(2),
        };
        // Values round to the column's scale.
        let row = convert(
            &output(numeric.clone(), true, false),
            Value::Numeric("1.555".into()),
        )
        .unwrap();
        assert_eq!(row.unpack_first().unwrap_numeric().0.to_string(), "1.56");
        let too_wide = format!("1{}", "0".repeat(40));
        assert!(matches!(
            convert(&output(numeric, true, false), Value::Numeric(too_wide)),
            Err(ConvertError::Invalid(_))
        ));

        // Nanoseconds truncate toward negative infinity, so no value crosses into the next
        // second, or past the last timestamp of year 9999.
        let micros = |seconds, nanos| {
            let ts = SdkTimestamp { seconds, nanos };
            let row = convert(
                &output(DataType::TimestampTz, true, false),
                Value::TimestampTz(ts),
            )
            .unwrap();
            row.unpack_first().unwrap_timestamptz().timestamp_micros()
        };
        assert_eq!(micros(1, 999_999_999), 1_999_999);
        assert_eq!(micros(-1, 999_999_999), -1);
        assert_eq!(
            micros(253_402_300_799, 999_999_999),
            253_402_300_799_999_999
        );
        let time = convert(
            &output(DataType::Time, true, false),
            Value::Time(mz_source_sdk::types::Time {
                nanos: NANOS_PER_DAY - 1,
            }),
        )
        .unwrap();
        assert_eq!(
            time.unpack_first().unwrap_time().to_string(),
            "23:59:59.999999"
        );
        let bad = SdkTimestamp {
            seconds: 1,
            nanos: 1_000_000_000,
        };
        assert_eq!(
            convert(
                &output(DataType::Timestamp, true, false),
                Value::Timestamp(bad)
            ),
            Err(ConvertError::TypeMismatch)
        );
        let far = SdkTimestamp {
            seconds: i64::MAX / 1_000_000,
            nanos: 0,
        };
        assert!(matches!(
            convert(
                &output(DataType::Timestamp, true, false),
                Value::Timestamp(far)
            ),
            Err(ConvertError::Invalid(_))
        ));

        let row = convert(
            &output(DataType::Time, true, false),
            Value::Time(sdk::Time {
                nanos: NANOS_PER_DAY - 1,
            }),
        )
        .unwrap();
        assert_eq!(
            row.unpack_first().unwrap_time(),
            NaiveTime::from_hms_micro_opt(23, 59, 59, 999_999).unwrap()
        );

        let row = convert(
            &output(DataType::Interval, true, false),
            Value::Interval(SdkInterval {
                months: 1,
                days: 2,
                micros: 3,
            }),
        )
        .unwrap();
        assert_eq!(row.unpack_first(), Datum::Interval(Interval::new(1, 2, 3)));

        assert!(matches!(
            convert(
                &output(DataType::Jsonb, true, false),
                Value::Jsonb("{".into())
            ),
            Err(ConvertError::Invalid(_))
        ));
        let row = convert(
            &output(DataType::Jsonb, true, false),
            Value::Jsonb(r#"{"b": 1, "a": [true]}"#.into()),
        )
        .unwrap();
        assert!(matches!(row.unpack_first(), Datum::Map(_)));
    }

    #[mz_ore::test]
    fn nulls_and_mismatches() {
        assert_eq!(
            convert(&output(DataType::Int64, true, false), Value::Null)
                .unwrap()
                .unpack_first(),
            Datum::Null
        );
        assert!(matches!(
            convert(&output(DataType::Int64, false, false), Value::Null),
            Err(ConvertError::Invalid(_))
        ));
        assert_eq!(
            convert(&output(DataType::Int64, true, false), Value::Int32(1)),
            Err(ConvertError::TypeMismatch)
        );
        assert_eq!(
            convert(
                &output(DataType::Int64, true, true),
                Value::Text("1".into())
            ),
            Err(ConvertError::TypeMismatch)
        );
    }

    #[mz_ore::test]
    fn arrays() {
        let ty = DataType::Array(Box::new(DataType::Int32));
        let row = convert(
            &output(ty.clone(), true, false),
            Value::Array(vec![Value::Int32(1), Value::Null]),
        )
        .unwrap();
        let array = row.unpack_first().unwrap_array();
        assert_eq!(
            array.elements().iter().collect::<Vec<_>>(),
            [Datum::Int32(1), Datum::Null]
        );
        assert_eq!(array.dims().len(), 1);

        let row = convert(&output(ty.clone(), true, false), Value::Array(vec![])).unwrap();
        assert_eq!(row.unpack_first().unwrap_array().dims().len(), 0);

        // A bad element fails the whole value.
        let numerics = DataType::Array(Box::new(DataType::Numeric {
            precision: None,
            scale: None,
        }));
        assert!(matches!(
            convert(
                &output(numerics, true, false),
                Value::Array(vec![Value::Numeric("1".into()), Value::Numeric("x".into())])
            ),
            Err(ConvertError::Invalid(_))
        ));

        let nested = DataType::Array(Box::new(DataType::Array(Box::new(DataType::Int32))));
        let column = OutputColumn {
            name: "c".into(),
            upstream_index: 0,
            upstream_type: nested,
            as_text: false,
            column_type: SqlScalarType::Array(Box::new(SqlScalarType::Int32)).nullable(true),
        };
        assert_eq!(
            convert(&column, Value::Array(vec![Value::Array(vec![])])),
            Err(ConvertError::TypeMismatch)
        );
    }

    #[mz_ore::test]
    fn text_columns() {
        assert_eq!(text(DataType::Int64, Value::Int64(42)), "42");
        assert_eq!(text(DataType::Bool, Value::Bool(true)), "t");
        assert_eq!(
            text(
                DataType::Numeric {
                    precision: None,
                    scale: None
                },
                Value::Numeric("1e100".into())
            ),
            "1e100"
        );
        assert_eq!(
            text(
                DataType::Unsupported {
                    upstream_type: "ENUM".into()
                },
                Value::Text("RED".into())
            ),
            "RED"
        );
        assert_eq!(
            text(
                DataType::Array(Box::new(DataType::Text)),
                Value::Array(vec![Value::Text("a b".into()), Value::Null])
            ),
            r#"{"a b",NULL}"#
        );
        assert_eq!(
            text(DataType::Jsonb, Value::Jsonb(r#"{"b":1,  "a":2}"#.into())),
            r#"{"a":2,"b":1}"#
        );
        assert_eq!(
            text(DataType::Date, Value::Date(sdk::Date { days: 0 })),
            "1970-01-01"
        );
    }
}
