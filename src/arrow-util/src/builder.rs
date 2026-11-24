// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

// We need to allow the std::collections::HashMap type since it is directly used as a type
// parameter to the arrow Field::with_metadata method.
#![allow(clippy::disallowed_types)]

use std::any::Any;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use arrow::array::{ArrayRef, builder::*};
use arrow::datatypes::{
    ArrowPrimitiveType, ByteArrayType, DECIMAL_DEFAULT_SCALE, DECIMAL128_MAX_PRECISION,
    DECIMAL128_MAX_SCALE, DataType, Field, Schema,
};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use chrono::Timelike;
use itertools::Itertools;
use mz_ore::cast::CastFrom;
use mz_repr::adt::jsonb::JsonbRef;
use mz_repr::{Datum, RelationDesc, Row, SqlScalarType};

pub const ARROW_EXTENSION_NAME_KEY: &str = "ARROW:extension:name";
const EXTENSION_PREFIX: &str = "materialize.v1.";

/// How a jsonb string scalar is written to a `Utf8` column.
///
/// `LargeUtf8` columns always hold JSON text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JsonbStringEncoding {
    /// JSON text, quoted and escaped.
    Json,
    /// The bare string contents. Readers cannot tell the string `"1"` from the
    /// number `1`, so this exists only for tables that already hold such values.
    Raw,
}

pub struct ArrowBuilder {
    columns: Vec<ArrowColumn>,
    /// A crude estimate of the size of the data in the builder
    /// based on the size of the rows added to it.
    row_size_bytes: usize,
    /// The original schema, if provided. Used to preserve metadata in to_record_batch().
    original_schema: Option<Arc<Schema>>,
}

/// Converts a RelationDesc to an Arrow Schema.
pub fn desc_to_schema(desc: &RelationDesc) -> Result<Schema, anyhow::Error> {
    desc_to_schema_with_overrides(desc, |_| None)
}

/// Converts a RelationDesc to an Arrow Schema, with optional type overrides.
///
/// The `overrides` function receives a SqlScalarType and can return:
/// - `Some((DataType, String))` to override the default mapping
/// - `None` to use the default mapping from `scalar_to_arrow_datatype`
///
/// This allows destinations like Iceberg to customize type mappings for
/// unsupported types (e.g., UInt64 -> Decimal128) while keeping the standard
/// mapping for everything else.
pub fn desc_to_schema_with_overrides<F>(
    desc: &RelationDesc,
    overrides: F,
) -> Result<Schema, anyhow::Error>
where
    F: Fn(&SqlScalarType) -> Option<(DataType, String)>,
{
    let mut fields = vec![];
    let mut errs = vec![];
    let mut seen_names = BTreeSet::new();
    let mut all_names = BTreeSet::new();
    for col_name in desc.iter_names() {
        all_names.insert(col_name.to_string());
    }
    for (col_name, col_type) in desc.iter() {
        let mut col_name = col_name.to_string();
        // If we allow columns with the same name we encounter two issues:
        // 1. The arrow crate will accidentally reuse the same buffers for the columns
        // 2. Many parquet readers will error when trying to read the file metadata
        // Instead we append a number to the end of the column name for any duplicates.
        // TODO(roshan): We should document this when writing the copy-to-s3 MZ docs.

        if seen_names.contains(&col_name) {
            let mut new_col_name = col_name.clone();
            let mut e = 2;
            while all_names.contains(&new_col_name) {
                new_col_name = format!("{}{}", col_name, e);
                e += 1;
            }
            col_name = new_col_name;
        }

        seen_names.insert(col_name.clone());
        all_names.insert(col_name.clone());

        // Use the override-aware version which applies overrides recursively
        let result = scalar_to_arrow_datatype_with_overrides(&col_type.scalar_type, &overrides);

        match result {
            Ok((data_type, extension_type_name)) => {
                fields.push(field_with_typename(
                    &col_name,
                    data_type,
                    col_type.nullable,
                    &extension_type_name,
                ));
            }
            Err(err) => errs.push(err.to_string()),
        }
    }
    if !errs.is_empty() {
        anyhow::bail!("Relation contains unimplemented arrow types: {:?}", errs);
    }
    Ok(Schema::new(fields))
}

impl ArrowBuilder {
    /// Helper to validate that a RelationDesc can be encoded into Arrow.
    pub fn validate_desc(desc: &RelationDesc) -> Result<(), anyhow::Error> {
        let mut errs = vec![];
        for (col_name, col_type) in desc.iter() {
            match scalar_to_arrow_datatype(&col_type.scalar_type) {
                Ok(_) => {}
                Err(_) => errs.push(format!("{}: {:?}", col_name, col_type.scalar_type)),
            }
        }
        if !errs.is_empty() {
            anyhow::bail!("Cannot encode the following columns/types: {:?}", errs);
        }
        Ok(())
    }

    /// Helper to validate that a RelationDesc, after applying `overrides`, can
    /// be encoded into Arrow AND converted from Arrow into parquet by
    /// arrow-rs's `ArrowWriter`.
    ///
    /// Arrow encodability is a superset of parquet encodability — some Arrow
    /// types are not (yet) implemented by arrow-rs's parquet writer. Callers
    /// that write parquet must reject these up-front: copy-to-s3 writes an
    /// `INCOMPLETE` sentinel during preflight and does not clean it up on a
    /// failed upload, so a runtime failure inside the parquet writer leaves
    /// the path in a state that blocks subsequent copies.
    ///
    /// Pass the same `overrides` you pass to [`desc_to_schema_with_overrides`]
    /// — otherwise this check will reject types your sink is going to remap.
    /// To add a new banned arrow datatype, extend `parquet_incompatible_type`.
    pub fn validate_desc_for_parquet<F>(
        desc: &RelationDesc,
        overrides: F,
    ) -> Result<(), anyhow::Error>
    where
        F: Fn(&SqlScalarType) -> Option<(DataType, String)>,
    {
        let mut errs = vec![];
        for (col_name, col_type) in desc.iter() {
            let dt =
                match scalar_to_arrow_datatype_with_overrides(&col_type.scalar_type, &overrides) {
                    Ok((dt, _)) => dt,
                    Err(_) => {
                        errs.push(format!("{}: {:?}", col_name, col_type.scalar_type));
                        continue;
                    }
                };
            if let Some(reason) = parquet_incompatible_type(&dt) {
                errs.push(format!(
                    "{}: {:?} ({})",
                    col_name, col_type.scalar_type, reason
                ));
            }
        }
        if !errs.is_empty() {
            anyhow::bail!("Cannot encode the following columns/types: {:?}", errs);
        }
        Ok(())
    }

    /// Initializes a new ArrowBuilder with the schema of the provided RelationDesc.
    /// `item_capacity` is used to initialize the capacity of each column's builder which defines
    /// the number of values that can be appended to each column before reallocating.
    /// `data_capacity` is used to initialize the buffer size of the string and binary builders.
    /// Errors if the relation contains an unimplemented type.
    pub fn new(
        desc: &RelationDesc,
        item_capacity: usize,
        data_capacity: usize,
    ) -> Result<Self, anyhow::Error> {
        let schema = desc_to_schema(desc)?;
        let mut columns = vec![];
        for field in schema.fields() {
            columns.push(ArrowColumn::new(
                field.name().clone(),
                field.is_nullable(),
                field.data_type().clone(),
                typename_from_field(field)?,
                item_capacity,
                data_capacity,
                JsonbStringEncoding::Json,
            )?);
        }
        Ok(Self {
            columns,
            row_size_bytes: 0,
            original_schema: None,
        })
    }

    /// Initializes a new ArrowBuilder with a pre-built Arrow Schema.
    /// This is useful when you need to preserve schema metadata (e.g., field IDs for Iceberg).
    /// `item_capacity` is used to initialize the capacity of each column's builder which defines
    /// the number of values that can be appended to each column before reallocating.
    /// `data_capacity` is used to initialize the buffer size of the string and binary builders.
    /// `jsonb_string_encoding` applies to jsonb columns the schema types as `Utf8`.
    /// Errors if the schema contains an unimplemented type.
    pub fn new_with_schema(
        schema: Arc<Schema>,
        item_capacity: usize,
        data_capacity: usize,
        jsonb_string_encoding: JsonbStringEncoding,
    ) -> Result<Self, anyhow::Error> {
        let mut columns = vec![];
        for field in schema.fields() {
            columns.push(ArrowColumn::new(
                field.name().clone(),
                field.is_nullable(),
                field.data_type().clone(),
                typename_from_field(field)?,
                item_capacity,
                data_capacity,
                jsonb_string_encoding,
            )?);
        }
        Ok(Self {
            columns,
            row_size_bytes: 0,
            original_schema: Some(schema),
        })
    }

    /// Returns a copy of the schema of the ArrowBuilder.
    pub fn schema(&self) -> Schema {
        Schema::new(
            self.columns
                .iter()
                .map(Into::<Field>::into)
                .collect::<Vec<_>>(),
        )
    }

    /// Converts the ArrowBuilder into an arrow RecordBatch.
    pub fn to_record_batch(self) -> Result<RecordBatch, ArrowError> {
        let mut arrays = vec![];
        let mut fields: Vec<Field> = vec![];
        for mut col in self.columns.into_iter() {
            arrays.push(col.finish());
            fields.push((&col).into());
        }

        // If we have an original schema, use it to preserve metadata (e.g., field IDs)
        let schema = if let Some(original_schema) = self.original_schema {
            original_schema
        } else {
            Arc::new(Schema::new(fields))
        };

        RecordBatch::try_new(schema, arrays)
    }

    /// Appends a row to the builder.
    /// Errors if the row contains an unimplemented or out-of-range value.
    pub fn add_row(&mut self, row: &Row) -> Result<(), anyhow::Error> {
        for (col, datum) in self.columns.iter_mut().zip_eq(row.iter()) {
            col.append_datum(datum)?;
        }
        self.row_size_bytes += row.byte_len();
        Ok(())
    }

    pub fn row_size_bytes(&self) -> usize {
        self.row_size_bytes
    }

    /// The size in bytes of the value and offset buffers filled so far, across all columns
    /// and their nested children. Validity bitmaps are not counted.
    ///
    /// This can exceed [`Self::row_size_bytes`] by orders of magnitude. A null takes one byte
    /// in a `Row`, but a value slot in every child of a null struct.
    ///
    /// Meant to be called after every row. The values of lists and maps that have not grown
    /// since the last call are not visited again.
    pub fn buffered_bytes(&mut self) -> usize {
        self.columns
            .iter_mut()
            .map(|col| col.inner.buffered_bytes())
            .sum()
    }
}

/// Return the appropriate Arrow DataType for the given SqlScalarType, plus a string
/// that should be used as part of the Arrow 'Extension Type' name for fields using
/// this type: <https://arrow.apache.org/docs/format/Columnar.html#extension-types>
fn scalar_to_arrow_datatype(
    scalar_type: &SqlScalarType,
) -> Result<(DataType, String), anyhow::Error> {
    scalar_to_arrow_datatype_impl(scalar_type, &|_| None)
}

/// Returns a description of why this Arrow [`DataType`] cannot be written to
/// parquet by arrow-rs's `ArrowWriter`, or `None` if the type is supported.
/// Recurses into composite types so a banned type is rejected even if it is
/// nested inside a list/struct/map.
///
/// This is an allowlist mirroring what arrow-rs's parquet writer accepts in
/// its `get_arrow_column_writer` and `write_leaf` paths. To support a new
/// leaf type, add an arm to the allowlist match below — but only after
/// verifying that arrow-rs's parquet writer can actually emit it.
fn parquet_incompatible_type(dt: &DataType) -> Option<&'static str> {
    use arrow::datatypes::IntervalUnit;
    match dt {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            parquet_incompatible_type(f.data_type())
        }
        DataType::Map(f, _) => parquet_incompatible_type(f.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .find_map(|f| parquet_incompatible_type(f.data_type())),

        // Allowlist of supported leaf types.
        DataType::Null
        | DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
        | DataType::Duration(_)
        | DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::DayTime)
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_)
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => None,

        // Fail closed: anything not on the allowlist is rejected.
        _ => Some("unsupported arrow datatype"),
    }
}

/// Return the appropriate Arrow DataType for the given SqlScalarType, with optional
/// type overrides. The override function is called for each SqlScalarType (including
/// nested types) and can return Some((DataType, extension_name)) to override the
/// default mapping.
fn scalar_to_arrow_datatype_with_overrides<F>(
    scalar_type: &SqlScalarType,
    overrides: &F,
) -> Result<(DataType, String), anyhow::Error>
where
    F: Fn(&SqlScalarType) -> Option<(DataType, String)>,
{
    scalar_to_arrow_datatype_impl(scalar_type, overrides)
}

/// Core implementation of scalar-to-arrow type conversion with override support.
fn scalar_to_arrow_datatype_impl<F>(
    scalar_type: &SqlScalarType,
    overrides: &F,
) -> Result<(DataType, String), anyhow::Error>
where
    F: Fn(&SqlScalarType) -> Option<(DataType, String)>,
{
    // Check for override first
    if let Some(result) = overrides(scalar_type) {
        return Ok(result);
    }
    let (data_type, extension_name) = match scalar_type {
        SqlScalarType::Bool => (DataType::Boolean, "boolean"),
        SqlScalarType::Int16 => (DataType::Int16, "smallint"),
        SqlScalarType::Int32 => (DataType::Int32, "integer"),
        SqlScalarType::Int64 => (DataType::Int64, "bigint"),
        SqlScalarType::UInt16 => (DataType::UInt16, "uint2"),
        SqlScalarType::UInt32 => (DataType::UInt32, "uint4"),
        SqlScalarType::UInt64 => (DataType::UInt64, "uint8"),
        SqlScalarType::Oid => (DataType::UInt32, "oid"),
        SqlScalarType::Float32 => (DataType::Float32, "real"),
        SqlScalarType::Float64 => (DataType::Float64, "double"),
        SqlScalarType::Date => (DataType::Date32, "date"),
        // The resolution of our time and timestamp types is microseconds, which is lucky
        // since the original parquet 'ConvertedType's support microsecond resolution but not
        // nanosecond resolution. The newer parquet 'LogicalType's support nanosecond resolution,
        // but many readers don't support them yet.
        SqlScalarType::Time => (
            DataType::Time64(arrow::datatypes::TimeUnit::Microsecond),
            "time",
        ),
        SqlScalarType::Timestamp { .. } => (
            DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None),
            "timestamp",
        ),
        SqlScalarType::TimestampTz { .. } => (
            DataType::Timestamp(
                arrow::datatypes::TimeUnit::Microsecond,
                // When appending values we always use UTC timestamps, and setting this to a non-empty
                // value allows readers to know that tz-aware timestamps can be compared directly.
                Some("+00:00".into()),
            ),
            "timestamptz",
        ),
        SqlScalarType::Bytes => (DataType::LargeBinary, "bytea"),
        SqlScalarType::Char { length } => {
            if length.map_or(false, |l| l.into_u32() < i32::MAX.unsigned_abs()) {
                (DataType::Utf8, "text")
            } else {
                (DataType::LargeUtf8, "text")
            }
        }
        SqlScalarType::VarChar { max_length } => {
            if max_length.map_or(false, |l| l.into_u32() < i32::MAX.unsigned_abs()) {
                (DataType::Utf8, "text")
            } else {
                (DataType::LargeUtf8, "text")
            }
        }
        SqlScalarType::String => (DataType::LargeUtf8, "text"),
        // Parquet does have a UUID 'Logical Type' in parquet format 2.4+, but there is no arrow
        // UUID type, so we match the format (a 16-byte fixed-length binary array) ourselves.
        SqlScalarType::Uuid => (DataType::FixedSizeBinary(16), "uuid"),
        // Parquet does have a JSON 'Logical Type' in parquet format 2.4+, but there is no arrow
        // JSON type, so for now we represent JSON as 'large' utf8-encoded strings.
        SqlScalarType::Jsonb => (DataType::LargeUtf8, "jsonb"),
        SqlScalarType::MzTimestamp => (DataType::UInt64, "mz_timestamp"),
        SqlScalarType::Numeric { max_scale } => {
            // Materialize allows 39 digits of precision for numeric values, but allows
            // arbitrary scales among those values. e.g. 1e38 and 1e-39 are both valid in
            // the same column. However, Arrow/Parquet only allows static declaration of both
            // the precision and the scale. To represent the full range of values of a numeric
            // column, we would need 78-digits to store all possible values. Arrow's Decimal256
            // type can only support 76 digits, so we are be unable to represent the entire range.

            // Instead of representing the full possible range, we instead try to represent most
            // values in the most-compatible way. We use a Decimal128 type which can handle 38
            // digits of precision and has more compatibility with other parquet readers than
            // Decimal256. We use Arrow's default scale of 10 if max-scale is not set. We will
            // error if we encounter a value that is too large to represent, and if that happens
            // a user can choose to cast the column to a string to represent the value.
            match max_scale {
                Some(scale) => {
                    let scale = i8::try_from(scale.into_u8()).expect("known <= 39");
                    if scale <= DECIMAL128_MAX_SCALE {
                        (
                            DataType::Decimal128(DECIMAL128_MAX_PRECISION, scale),
                            "numeric",
                        )
                    } else {
                        anyhow::bail!("Numeric max scale {} out of range", scale)
                    }
                }
                None => (
                    DataType::Decimal128(DECIMAL128_MAX_PRECISION, DECIMAL_DEFAULT_SCALE),
                    "numeric",
                ),
            }
        }
        SqlScalarType::Interval => (
            DataType::Interval(arrow::datatypes::IntervalUnit::MonthDayNano),
            "interval",
        ),
        SqlScalarType::Array(inner) => {
            // Postgres / MZ Arrays are weird, since they can be multi-dimensional but this is not
            // enforced in the type system, so can change per-value.
            // We use a struct type with two fields - one containing the array elements as a list
            // and the other containing the number of dimensions the array represents. Since arrays
            // are not allowed to be ragged, the number of elements in each dimension is the same.
            let (inner_type, inner_name) = scalar_to_arrow_datatype_impl(inner, overrides)?;
            // TODO: Document these field names in our copy-to-s3 docs
            let inner_field = field_with_typename("item", inner_type, true, &inner_name);
            let list_field = Arc::new(field_with_typename(
                "items",
                DataType::List(inner_field.into()),
                false,
                "array_items",
            ));
            let dims_field = Arc::new(field_with_typename(
                "dimensions",
                DataType::UInt8,
                false,
                "array_dimensions",
            ));
            (DataType::Struct([list_field, dims_field].into()), "array")
        }
        SqlScalarType::List {
            element_type,
            custom_id: _,
        } => {
            let (inner_type, inner_name) = scalar_to_arrow_datatype_impl(element_type, overrides)?;
            // TODO: Document these field names in our copy-to-s3 docs
            let field = field_with_typename("item", inner_type, true, &inner_name);
            (DataType::List(field.into()), "list")
        }
        SqlScalarType::Map {
            value_type,
            custom_id: _,
        } => {
            let (value_type, value_name) = scalar_to_arrow_datatype_impl(value_type, overrides)?;
            // Arrow maps are represented as an 'entries' struct with 'keys' and 'values' fields.
            let field_names = MapFieldNames::default();
            let struct_type = DataType::Struct(
                vec![
                    Field::new(&field_names.key, DataType::Utf8, false),
                    field_with_typename(&field_names.value, value_type, true, &value_name),
                ]
                .into(),
            );
            (
                DataType::Map(
                    Field::new(&field_names.entry, struct_type, false).into(),
                    false,
                ),
                "map",
            )
        }
        SqlScalarType::Record {
            fields,
            custom_id: _,
        } => {
            // Records are represented as Arrow Structs with one field per record field.
            // At runtime, records are stored as Datum::List with field values in order.
            let mut arrow_fields = Vec::with_capacity(fields.len());
            for (field_name, field_type) in fields.iter() {
                let (inner_type, inner_extension_name) =
                    scalar_to_arrow_datatype_impl(&field_type.scalar_type, overrides)?;
                let field = field_with_typename(
                    field_name.as_str(),
                    inner_type,
                    field_type.nullable,
                    &inner_extension_name,
                );
                arrow_fields.push(Arc::new(field));
            }
            (DataType::Struct(arrow_fields.into()), "record")
        }
        SqlScalarType::Range { element_type } => {
            // Ranges are represented as Arrow Structs with 5 fields:
            //   - lower: nullable element value (the bound datum, null = infinite)
            //   - upper: nullable element value (the bound datum, null = infinite)
            //   - lower_inclusive: bool
            //   - upper_inclusive: bool
            //   - empty: bool
            let (inner_type, inner_name) = scalar_to_arrow_datatype_impl(element_type, overrides)?;
            let lower_field = Arc::new(field_with_typename(
                "lower",
                inner_type.clone(),
                true,
                &inner_name,
            ));
            let upper_field = Arc::new(field_with_typename("upper", inner_type, true, &inner_name));
            let lower_inclusive_field = Arc::new(field_with_typename(
                "lower_inclusive",
                DataType::Boolean,
                false,
                "boolean",
            ));
            let upper_inclusive_field = Arc::new(field_with_typename(
                "upper_inclusive",
                DataType::Boolean,
                false,
                "boolean",
            ));
            let empty_field = Arc::new(field_with_typename(
                "empty",
                DataType::Boolean,
                false,
                "boolean",
            ));
            (
                DataType::Struct(
                    [
                        lower_field,
                        upper_field,
                        lower_inclusive_field,
                        upper_inclusive_field,
                        empty_field,
                    ]
                    .into(),
                ),
                "range",
            )
        }
        _ => anyhow::bail!("{:?} unimplemented", scalar_type),
    };
    Ok((data_type, extension_name.to_lowercase()))
}

fn builder_for_datatype(
    data_type: &DataType,
    item_capacity: usize,
    data_capacity: usize,
    jsonb_string_encoding: JsonbStringEncoding,
) -> Result<ColBuilder, anyhow::Error> {
    let builder = match &data_type {
        DataType::Boolean => {
            ColBuilder::BooleanBuilder(BooleanBuilder::with_capacity(item_capacity))
        }
        DataType::Int16 => ColBuilder::Int16Builder(Int16Builder::with_capacity(item_capacity)),
        DataType::Int32 => ColBuilder::Int32Builder(Int32Builder::with_capacity(item_capacity)),
        DataType::Int64 => ColBuilder::Int64Builder(Int64Builder::with_capacity(item_capacity)),
        DataType::UInt8 => ColBuilder::UInt8Builder(UInt8Builder::with_capacity(item_capacity)),
        DataType::UInt16 => ColBuilder::UInt16Builder(UInt16Builder::with_capacity(item_capacity)),
        DataType::UInt32 => ColBuilder::UInt32Builder(UInt32Builder::with_capacity(item_capacity)),
        DataType::UInt64 => ColBuilder::UInt64Builder(UInt64Builder::with_capacity(item_capacity)),
        DataType::Float32 => {
            ColBuilder::Float32Builder(Float32Builder::with_capacity(item_capacity))
        }
        DataType::Float64 => {
            ColBuilder::Float64Builder(Float64Builder::with_capacity(item_capacity))
        }
        DataType::Date32 => ColBuilder::Date32Builder(Date32Builder::with_capacity(item_capacity)),
        DataType::Time64(arrow::datatypes::TimeUnit::Microsecond) => {
            ColBuilder::Time64MicrosecondBuilder(Time64MicrosecondBuilder::with_capacity(
                item_capacity,
            ))
        }
        DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, timezone) => {
            ColBuilder::TimestampMicrosecondBuilder(
                TimestampMicrosecondBuilder::with_capacity(item_capacity)
                    .with_timezone_opt(timezone.clone()),
            )
        }
        DataType::LargeBinary => ColBuilder::LargeBinaryBuilder(LargeBinaryBuilder::with_capacity(
            item_capacity,
            data_capacity,
        )),
        DataType::FixedSizeBinary(byte_width) => ColBuilder::FixedSizeBinaryBuilder(
            FixedSizeBinaryBuilder::with_capacity(item_capacity, *byte_width),
        ),
        DataType::Utf8 => {
            ColBuilder::StringBuilder(StringBuilder::with_capacity(item_capacity, data_capacity))
        }
        DataType::LargeUtf8 => ColBuilder::LargeStringBuilder(LargeStringBuilder::with_capacity(
            item_capacity,
            data_capacity,
        )),
        DataType::Decimal128(precision, scale) => ColBuilder::Decimal128Builder(
            Decimal128Builder::with_capacity(item_capacity)
                .with_precision_and_scale(*precision, *scale)?,
        ),
        DataType::List(field) => {
            let inner_col_builder = ArrowColumn::new(
                field.name().clone(),
                field.is_nullable(),
                field.data_type().clone(),
                typename_from_field(field)?,
                item_capacity,
                data_capacity,
                jsonb_string_encoding,
            )?;
            ColBuilder::ListBuilder(Box::new(
                ListBuilder::new(inner_col_builder).with_field(Arc::clone(field)),
            ))
        }
        DataType::Struct(fields) => {
            let mut field_builders: Vec<Box<dyn ArrayBuilder>> = vec![];
            for field in fields {
                let inner_col_builder = ArrowColumn::new(
                    field.name().clone(),
                    field.is_nullable(),
                    field.data_type().clone(),
                    typename_from_field(field)?,
                    item_capacity,
                    data_capacity,
                    jsonb_string_encoding,
                )?;
                field_builders.push(Box::new(inner_col_builder));
            }
            ColBuilder::StructBuilder(StructBuilder::new(fields.clone(), field_builders))
        }
        DataType::Map(entries_field, _sorted) => {
            let entries_field = entries_field.as_ref();
            if let DataType::Struct(fields) = entries_field.data_type() {
                if fields.len() != 2 {
                    anyhow::bail!(
                        "Expected map entries to have 2 fields, found {}",
                        fields.len()
                    )
                }
                let key_field = &fields[0];
                let value_field = &fields[1];
                let key_builder = StringBuilder::with_capacity(item_capacity, data_capacity);
                let value_builder = ArrowColumn::new(
                    value_field.name().clone(),
                    value_field.is_nullable(),
                    value_field.data_type().clone(),
                    typename_from_field(value_field)?,
                    item_capacity,
                    data_capacity,
                    jsonb_string_encoding,
                )?;
                // Use the names from the schema's entries struct rather than
                // arrow-rs's defaults (`entries`/`keys`/`values`) — when the
                // schema came from Iceberg (`key_value`/`key`/`value`) the
                // RecordBatch validation rejects the mismatched DataType.
                let field_names = MapFieldNames {
                    entry: entries_field.name().clone(),
                    key: key_field.name().clone(),
                    value: value_field.name().clone(),
                };
                // Forward both inner fields so any metadata the schema set
                // (e.g. Iceberg's PARQUET:field_id) survives onto the
                // MapArray's nested fields; otherwise RecordBatch::try_new
                // rejects the batch as schema-mismatched.
                ColBuilder::MapBuilder(Box::new(
                    MapBuilder::with_capacity(
                        Some(field_names),
                        key_builder,
                        value_builder,
                        item_capacity,
                    )
                    .with_keys_field(Arc::clone(key_field))
                    .with_values_field(Arc::clone(value_field)),
                ))
            } else {
                anyhow::bail!("Expected map entries to be a struct")
            }
        }
        DataType::Interval(arrow::datatypes::IntervalUnit::MonthDayNano) => {
            ColBuilder::IntervalMonthDayNanoBuilder(IntervalMonthDayNanoBuilder::with_capacity(
                item_capacity,
            ))
        }
        _ => anyhow::bail!("{:?} unimplemented", data_type),
    };
    Ok(builder)
}

#[derive(Debug)]
struct ArrowColumn {
    field_name: String,
    nullable: bool,
    data_type: DataType,
    extension_type_name: String,
    jsonb_string_encoding: JsonbStringEncoding,
    inner: ColBuilder,
    /// The length of `inner` at the last call to [`Self::values_buffered_bytes`], and its
    /// result.
    last_buffered_bytes: Option<(usize, usize)>,
}

impl From<&ArrowColumn> for Field {
    fn from(col: &ArrowColumn) -> Self {
        field_with_typename(
            &col.field_name,
            col.data_type.clone(),
            col.nullable,
            &col.extension_type_name,
        )
    }
}

/// Create a Field and include the materialize 'type name' as an extension in the metadata.
fn field_with_typename(
    name: &str,
    data_type: DataType,
    nullable: bool,
    extension_type_name: &str,
) -> Field {
    Field::new(name, data_type, nullable).with_metadata(HashMap::from([(
        ARROW_EXTENSION_NAME_KEY.to_string(),
        format!("{}{}", EXTENSION_PREFIX, extension_type_name),
    )]))
}

/// Extract the materialize 'type name' from the metadata of a Field.
/// Returns an error if the field doesn't have extension metadata.
fn typename_from_field(field: &Field) -> Result<String, anyhow::Error> {
    let metadata = field.metadata();
    let extension_name = metadata
        .get(ARROW_EXTENSION_NAME_KEY)
        .ok_or_else(|| anyhow::anyhow!("Field '{}' missing extension metadata", field.name()))?;
    extension_name
        .strip_prefix(EXTENSION_PREFIX)
        .map(|s| s.to_string())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "Field '{}' extension name '{}' missing expected prefix '{}'",
                field.name(),
                extension_name,
                EXTENSION_PREFIX
            )
        })
}

impl ArrowColumn {
    fn new(
        field_name: String,
        nullable: bool,
        data_type: DataType,
        extension_type_name: String,
        item_capacity: usize,
        data_capacity: usize,
        jsonb_string_encoding: JsonbStringEncoding,
    ) -> Result<Self, anyhow::Error> {
        Ok(Self {
            jsonb_string_encoding,
            inner: builder_for_datatype(
                &data_type,
                item_capacity,
                data_capacity,
                jsonb_string_encoding,
            )?,
            field_name,
            nullable,
            data_type,
            extension_type_name,
            last_buffered_bytes: None,
        })
    }

    /// Like [`ColBuilder::buffered_bytes`], for a column that holds the values of a list or
    /// map. Unlike other columns, such a column does not grow with every row.
    fn values_buffered_bytes(&mut self) -> usize {
        let len = self.len();
        match self.last_buffered_bytes {
            // A builder's buffers only grow when its length does, so a column of unchanged
            // length needs no visit of its children.
            Some((last_len, bytes)) if last_len == len => bytes,
            _ => {
                let bytes = self.inner.buffered_bytes();
                self.last_buffered_bytes = Some((len, bytes));
                bytes
            }
        }
    }
}

/// The size in bytes of the value and offset buffers a non-nested builder has filled.
trait BufferedBytes {
    fn buffered_bytes(&self) -> usize;
}

impl<T: ArrowPrimitiveType> BufferedBytes for PrimitiveBuilder<T> {
    fn buffered_bytes(&self) -> usize {
        size_of_val(self.values_slice())
    }
}

impl BufferedBytes for BooleanBuilder {
    fn buffered_bytes(&self) -> usize {
        size_of_val(self.values_slice())
    }
}

impl BufferedBytes for FixedSizeBinaryBuilder {
    fn buffered_bytes(&self) -> usize {
        size_of_val(self.values_slice())
    }
}

impl<T: ByteArrayType> BufferedBytes for GenericByteBuilder<T> {
    fn buffered_bytes(&self) -> usize {
        size_of_val(self.values_slice()) + size_of_val(self.offsets_slice())
    }
}

macro_rules! make_col_builder {
    ($($x:ident), *) => {
        /// An enum wrapper for all arrow builder types that we support. Used to store
        /// a builder for each column and avoid dynamic dispatch and downcasting
        /// when appending data.
        #[derive(Debug)]
        enum ColBuilder {
            $(
                $x($x),
            )*
            /// ListBuilder & MapBuilder are handled separately than other builder types since they
            /// uses generic parameters for the inner types, and are boxed to avoid recursive
            /// type definitions.
            ListBuilder(Box<ListBuilder<ArrowColumn>>),
            MapBuilder(Box<MapBuilder<StringBuilder, ArrowColumn>>),
            /// StructBuilder is handled separately since its `append_null()` method must be
            /// overriden to both append nulls to all field builders and to append a null to
            /// the struct. It's unclear why `arrow-rs` implemented this differently than
            /// ListBuilder and MapBuilder.
            StructBuilder(StructBuilder),
        }

        impl ColBuilder {
            fn append_null(&mut self) {
                match self {
                    $(
                        ColBuilder::$x(builder) => builder.append_null(),
                    )*
                    ColBuilder::ListBuilder(builder) => builder.append_null(),
                    ColBuilder::MapBuilder(builder) => builder.append(false).unwrap(),
                    ColBuilder::StructBuilder(builder) => {
                        for i in 0..builder.num_fields() {
                            let field_builder: &mut ArrowColumn = builder.field_builder(i).unwrap();
                            field_builder.inner.append_null();
                        }
                        builder.append_null();
                    }
                }
            }

            fn buffered_bytes(&mut self) -> usize {
                match self {
                    $(
                        ColBuilder::$x(builder) => builder.buffered_bytes(),
                    )*
                    ColBuilder::ListBuilder(builder) => {
                        size_of_val(builder.offsets_slice())
                            + builder.values().values_buffered_bytes()
                    }
                    ColBuilder::MapBuilder(builder) => {
                        // `MapBuilder` does not expose its offsets, of which it has one per map.
                        let offsets = builder.len() * size_of::<i32>();
                        let (keys, values) = builder.entries();
                        offsets + keys.buffered_bytes() + values.values_buffered_bytes()
                    }
                    ColBuilder::StructBuilder(builder) => (0..builder.num_fields())
                        .map(|i| {
                            let field_builder: &mut ArrowColumn = builder.field_builder(i).unwrap();
                            field_builder.inner.buffered_bytes()
                        })
                        .sum(),
                }
            }
        }

        /// Implement the ArrayBuilder trait for ArrowColumn so that we can use an ArrowColumn as
        /// an inner-builder type in an [`arrow::array::builder::GenericListBuilder`]
        /// and an [`arrow::array::builder::StructBuilder`] and re-use our methods for appending
        /// data to the column.
        impl ArrayBuilder for ArrowColumn {
            fn len(&self) -> usize {
                match &self.inner {
                    $(
                        ColBuilder::$x(builder) => builder.len(),
                    )*
                    ColBuilder::ListBuilder(builder) => builder.len(),
                    ColBuilder::MapBuilder(builder) => builder.len(),
                    ColBuilder::StructBuilder(builder) => builder.len(),
                }
            }
            fn finish(&mut self) -> ArrayRef {
                // Finishing resets the builder, which can then reach the same length again.
                self.last_buffered_bytes = None;
                match &mut self.inner {
                    $(
                        ColBuilder::$x(builder) => Arc::new(builder.finish()),
                    )*
                    ColBuilder::ListBuilder(builder) => Arc::new(builder.finish()),
                    ColBuilder::MapBuilder(builder) => Arc::new(builder.finish()),
                    ColBuilder::StructBuilder(builder) => Arc::new(builder.finish()),
                }
            }
            fn finish_cloned(&self) -> ArrayRef {
                match &self.inner {
                    $(
                        ColBuilder::$x(builder) => Arc::new(builder.finish_cloned()),
                    )*
                    ColBuilder::ListBuilder(builder) => Arc::new(builder.finish_cloned()),
                    ColBuilder::MapBuilder(builder) => Arc::new(builder.finish_cloned()),
                    ColBuilder::StructBuilder(builder) => Arc::new(builder.finish_cloned()),
                }
            }
            fn as_any(&self) -> &(dyn Any + 'static) {
                self
            }
            fn as_any_mut(&mut self) -> &mut (dyn Any + 'static) {
                self
            }
            fn into_box_any(self: Box<Self>) -> Box<dyn Any> {
                self
            }
        }
    };
}

make_col_builder!(
    BooleanBuilder,
    Int16Builder,
    Int32Builder,
    Int64Builder,
    UInt8Builder,
    UInt16Builder,
    UInt32Builder,
    UInt64Builder,
    Float32Builder,
    Float64Builder,
    Date32Builder,
    Time64MicrosecondBuilder,
    TimestampMicrosecondBuilder,
    LargeBinaryBuilder,
    FixedSizeBinaryBuilder,
    StringBuilder,
    LargeStringBuilder,
    Decimal128Builder,
    IntervalMonthDayNanoBuilder
);

impl ArrowColumn {
    fn append_datum(&mut self, datum: Datum) -> Result<(), anyhow::Error> {
        match (&mut self.inner, datum) {
            (s, Datum::Null) => s.append_null(),
            (ColBuilder::BooleanBuilder(builder), Datum::False) => builder.append_value(false),
            (ColBuilder::BooleanBuilder(builder), Datum::True) => builder.append_value(true),
            (ColBuilder::Int16Builder(builder), Datum::Int16(i)) => builder.append_value(i),
            (ColBuilder::Int32Builder(builder), Datum::Int32(i)) => builder.append_value(i),
            (ColBuilder::Int64Builder(builder), Datum::Int64(i)) => builder.append_value(i),
            (ColBuilder::UInt8Builder(builder), Datum::UInt8(i)) => builder.append_value(i),
            (ColBuilder::UInt16Builder(builder), Datum::UInt16(i)) => builder.append_value(i),
            (ColBuilder::UInt32Builder(builder), Datum::UInt32(i)) => builder.append_value(i),
            (ColBuilder::UInt64Builder(builder), Datum::UInt64(i)) => builder.append_value(i),
            (ColBuilder::Float32Builder(builder), Datum::Float32(f)) => builder.append_value(*f),
            (ColBuilder::Float64Builder(builder), Datum::Float64(f)) => builder.append_value(*f),
            (ColBuilder::Date32Builder(builder), Datum::Date(d)) => {
                builder.append_value(d.unix_epoch_days())
            }
            (ColBuilder::Time64MicrosecondBuilder(builder), Datum::Time(t)) => {
                let micros_since_midnight = i64::cast_from(t.num_seconds_from_midnight())
                    * 1_000_000
                    + i64::cast_from(t.nanosecond().checked_div(1000).unwrap());
                builder.append_value(micros_since_midnight)
            }
            (ColBuilder::TimestampMicrosecondBuilder(builder), Datum::Timestamp(ts)) => {
                builder.append_value(ts.and_utc().timestamp_micros())
            }
            (ColBuilder::TimestampMicrosecondBuilder(builder), Datum::TimestampTz(ts)) => {
                builder.append_value(ts.timestamp_micros())
            }
            (ColBuilder::LargeBinaryBuilder(builder), Datum::Bytes(b)) => builder.append_value(b),
            (ColBuilder::FixedSizeBinaryBuilder(builder), Datum::Uuid(val)) => {
                builder.append_value(val.as_bytes())?
            }
            (ColBuilder::StringBuilder(builder), Datum::String(s))
                if self.extension_type_name != "jsonb"
                    || self.jsonb_string_encoding == JsonbStringEncoding::Raw =>
            {
                builder.append_value(s)
            }
            (ColBuilder::StringBuilder(builder), _) if self.extension_type_name == "jsonb" => {
                builder.append_value(JsonbRef::from_datum(datum).to_serde_json().to_string())
            }
            (ColBuilder::LargeStringBuilder(builder), _) if self.extension_type_name == "jsonb" => {
                builder.append_value(JsonbRef::from_datum(datum).to_serde_json().to_string())
            }
            (ColBuilder::LargeStringBuilder(builder), Datum::String(s)) => builder.append_value(s),
            (ColBuilder::UInt64Builder(builder), Datum::MzTimestamp(ts)) => {
                builder.append_value(ts.into())
            }
            // Lossless unsigned-to-signed promotions for destinations that don't
            // support unsigned types (e.g., Iceberg).
            (ColBuilder::Int32Builder(builder), Datum::UInt16(i)) => {
                builder.append_value(i32::from(i))
            }
            // Lossless signed-to-signed widening for destinations that don't
            // support narrow integers (e.g., Iceberg has no smallint).
            (ColBuilder::Int32Builder(builder), Datum::Int16(i)) => {
                builder.append_value(i32::from(i))
            }
            (ColBuilder::Int64Builder(builder), Datum::UInt32(i)) => {
                builder.append_value(i64::from(i))
            }
            (ColBuilder::Decimal128Builder(builder), Datum::UInt64(i)) => {
                builder.append_value(i128::from(i))
            }
            (ColBuilder::Decimal128Builder(builder), Datum::MzTimestamp(ts)) => {
                builder.append_value(i128::from(u64::from(ts)))
            }
            // Interval-to-string conversion for destinations that don't support
            // interval types natively (e.g., Iceberg).
            (ColBuilder::StringBuilder(builder), Datum::Interval(iv)) => {
                builder.append_value(iv.to_string())
            }
            (ColBuilder::LargeStringBuilder(builder), Datum::Interval(iv)) => {
                builder.append_value(iv.to_string())
            }
            // Uuid-to-string conversion for destinations that don't support a uuid type
            // natively. Iceberg's spec does have a `uuid` primitive, but our bridge to it
            // converts on the Arrow `DataType` alone and so cannot reach it; see
            // `iceberg_type_overrides`. `Display` renders the lowercase hyphenated form,
            // matching what Materialize itself produces for `uuid::text`.
            (ColBuilder::StringBuilder(builder), Datum::Uuid(val)) => {
                builder.append_value(val.to_string())
            }
            (ColBuilder::LargeStringBuilder(builder), Datum::Uuid(val)) => {
                builder.append_value(val.to_string())
            }
            (ColBuilder::Decimal128Builder(builder), Datum::Numeric(mut dec)) => {
                if dec.0.is_special() {
                    anyhow::bail!("Cannot represent special numeric value {} in parquet", dec)
                }
                if let DataType::Decimal128(precision, scale) = self.data_type {
                    if dec.0.digits() > precision.into() {
                        anyhow::bail!(
                            "Decimal value {} out of range for column with precision {}",
                            dec,
                            precision
                        )
                    }

                    // Get the signed-coefficient represented as an i128, and the exponent such that
                    // the number should equal coefficient*10^exponent.
                    let coefficient: i128 = dec.0.coefficient()?;
                    let exponent = dec.0.exponent();

                    // Convert the value to use the scale of the column (add 0's to align the decimal
                    // point correctly). This is done by multiplying the coefficient by
                    // 10^(scale + exponent).
                    let scale_diff = i32::from(scale) + exponent;
                    // If the scale_diff is negative, we know there aren't enough digits in our
                    // column's scale to represent this value.
                    let scale_diff = u32::try_from(scale_diff).map_err(|_| {
                        anyhow::anyhow!(
                            "cannot represent decimal value {} in column with scale {}",
                            dec,
                            scale
                        )
                    })?;

                    let value = 10_i128
                        .checked_pow(scale_diff)
                        .and_then(|factor| coefficient.checked_mul(factor))
                        .ok_or_else(|| {
                            anyhow::anyhow!("Decimal value {} out of range for parquet", dec)
                        })?;

                    builder.append_value(value)
                } else {
                    anyhow::bail!("Expected Decimal128 data type")
                }
            }
            (ColBuilder::StructBuilder(struct_builder), Datum::Array(arr)) => {
                // We've received an array datum which we know is represented as an Arrow struct
                // with two fields: the list of elements and the number of dimensions
                let list_builder: &mut ArrowColumn = struct_builder.field_builder(0).unwrap();
                if let ColBuilder::ListBuilder(list_builder) = &mut list_builder.inner {
                    let inner_builder = list_builder.values();
                    for datum in arr.elements().into_iter() {
                        inner_builder.append_datum(datum)?;
                    }
                    list_builder.append(true);
                } else {
                    anyhow::bail!(
                        "Expected ListBuilder for StructBuilder with Array datum: {:?}",
                        struct_builder
                    )
                }
                let dims_builder: &mut ArrowColumn = struct_builder.field_builder(1).unwrap();
                match &mut dims_builder.inner {
                    ColBuilder::UInt8Builder(dims_builder) => {
                        dims_builder.append_value(arr.dims().ndims());
                    }
                    // Iceberg has no narrow integer types, so the synthetic
                    // `dimensions` field comes back from the Iceberg schema
                    // widened to Int32. Promote `ndims` (a u8) the same way
                    // smallint columns widen into an Int32Builder.
                    ColBuilder::Int32Builder(dims_builder) => {
                        dims_builder.append_value(i32::from(arr.dims().ndims()));
                    }
                    _ => anyhow::bail!(
                        "Expected UInt8Builder or Int32Builder for StructBuilder with Array datum: {:?}",
                        struct_builder
                    ),
                }
                struct_builder.append(true)
            }
            (ColBuilder::ListBuilder(list_builder), Datum::List(list)) => {
                let inner_builder = list_builder.values();
                for datum in list.into_iter() {
                    inner_builder.append_datum(datum)?;
                }
                list_builder.append(true)
            }
            (ColBuilder::MapBuilder(builder), Datum::Map(map)) => {
                for (key, value) in map.iter() {
                    builder.keys().append_value(key);
                    builder.values().append_datum(value)?;
                }
                builder.append(true).unwrap()
            }
            // Records are stored as Datum::List at runtime but written to a StructBuilder.
            // Arrays use Datum::Array (handled above), so Datum::List with StructBuilder is a record.
            (ColBuilder::StructBuilder(struct_builder), Datum::List(list)) => {
                let field_count = struct_builder.num_fields();
                for (i, datum) in list.into_iter().enumerate() {
                    if i >= field_count {
                        anyhow::bail!(
                            "Record has more elements ({}) than struct fields ({})",
                            i + 1,
                            field_count
                        );
                    }
                    let field_builder: &mut ArrowColumn = struct_builder
                        .field_builder(i)
                        .ok_or_else(|| anyhow::anyhow!("Missing field builder at index {}", i))?;
                    field_builder.append_datum(datum)?;
                }
                struct_builder.append(true);
            }
            (ColBuilder::StructBuilder(struct_builder), Datum::Range(range)) => {
                // Ranges are represented as a struct with 5 fields:
                //   0: lower (nullable element value)
                //   1: upper (nullable element value)
                //   2: lower_inclusive (bool)
                //   3: upper_inclusive (bool)
                //   4: empty (bool)
                match range.inner {
                    None => {
                        // Empty range: null bounds, inclusive=false, empty=true
                        struct_builder
                            .field_builder::<ArrowColumn>(0)
                            .unwrap()
                            .append_datum(Datum::Null)?;
                        struct_builder
                            .field_builder::<ArrowColumn>(1)
                            .unwrap()
                            .append_datum(Datum::Null)?;
                        struct_builder
                            .field_builder::<ArrowColumn>(2)
                            .unwrap()
                            .append_datum(Datum::False)?;
                        struct_builder
                            .field_builder::<ArrowColumn>(3)
                            .unwrap()
                            .append_datum(Datum::False)?;
                        struct_builder
                            .field_builder::<ArrowColumn>(4)
                            .unwrap()
                            .append_datum(Datum::True)?;
                    }
                    Some(inner) => {
                        struct_builder
                            .field_builder::<ArrowColumn>(0)
                            .unwrap()
                            .append_datum(
                                inner.lower.bound.map(|n| n.datum()).unwrap_or(Datum::Null),
                            )?;
                        struct_builder
                            .field_builder::<ArrowColumn>(1)
                            .unwrap()
                            .append_datum(
                                inner.upper.bound.map(|n| n.datum()).unwrap_or(Datum::Null),
                            )?;
                        struct_builder
                            .field_builder::<ArrowColumn>(2)
                            .unwrap()
                            .append_datum(if inner.lower.inclusive {
                                Datum::True
                            } else {
                                Datum::False
                            })?;
                        struct_builder
                            .field_builder::<ArrowColumn>(3)
                            .unwrap()
                            .append_datum(if inner.upper.inclusive {
                                Datum::True
                            } else {
                                Datum::False
                            })?;
                        struct_builder
                            .field_builder::<ArrowColumn>(4)
                            .unwrap()
                            .append_datum(Datum::False)?;
                    }
                }
                // Mark the struct row as non-null. StructBuilder tracks per-row
                // validity independently from the child builders, so this call
                // is required once per outer row regardless of the field values.
                struct_builder.append(true);
            }
            (ColBuilder::IntervalMonthDayNanoBuilder(builder), Datum::Interval(iv)) => {
                let nanos = iv.micros.checked_mul(1_000).ok_or_else(|| {
                    anyhow::anyhow!(
                        "interval microseconds {} overflow i64 nanoseconds",
                        iv.micros
                    )
                })?;
                builder.append_value(arrow::datatypes::IntervalMonthDayNano::new(
                    iv.months, iv.days, nanos,
                ));
            }
            (builder, datum) => {
                anyhow::bail!("Datum {:?} does not match builder {:?}", datum, builder)
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, StringArray};
    use mz_repr::adt::jsonb::Jsonb;

    use super::*;

    /// Encodes `values` into a single jsonb column typed as `Utf8`.
    fn encode_utf8_jsonb(values: &[&str], encoding: JsonbStringEncoding) -> Vec<String> {
        let desc = RelationDesc::builder()
            .with_column("j", SqlScalarType::Jsonb.nullable(false))
            .finish();
        let schema = desc_to_schema_with_overrides(&desc, |scalar_type| {
            matches!(scalar_type, SqlScalarType::Jsonb)
                .then(|| (DataType::Utf8, "jsonb".to_string()))
        })
        .expect("jsonb is supported");
        let mut builder =
            ArrowBuilder::new_with_schema(Arc::new(schema), values.len(), 1024, encoding)
                .expect("schema is supported");
        for value in values {
            let row = value.parse::<Jsonb>().expect("valid json").into_row();
            builder.add_row(&row).expect("row matches schema");
        }
        let batch = builder.to_record_batch().expect("valid batch");
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("jsonb column is Utf8");
        column.iter().flatten().map(str::to_owned).collect()
    }

    const JSONB_VALUES: &[&str] = &[r#""hello""#, r#""say \"hi\"""#, r#""123""#, r#"{"k":"v"}"#];

    #[mz_ore::test]
    fn utf8_jsonb_strings_as_json() {
        assert_eq!(
            encode_utf8_jsonb(JSONB_VALUES, JsonbStringEncoding::Json),
            JSONB_VALUES,
        );
    }

    #[mz_ore::test]
    fn utf8_jsonb_strings_raw() {
        assert_eq!(
            encode_utf8_jsonb(JSONB_VALUES, JsonbStringEncoding::Raw),
            ["hello", r#"say "hi""#, "123", r#"{"k":"v"}"#],
        );
    }
}
