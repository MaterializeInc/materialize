// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The decoder from Spanner values to [`mz_repr::Row`]s.
//!
//! A snapshot reads rows as protobuf values and a change stream reports them
//! as JSON text. Both spell a value of a given type the same way, so
//! [`SpannerRowDecoder`] decodes both through [`WireValue`]. Retractions from
//! the stream only cancel snapshot rows if the two paths produce identical
//! bytes, which is why there is one decoder and not two.
//!
//! On both paths `INT64`, `NUMERIC`, `DATE`, `TIMESTAMP`, `UUID`, `JSON` and
//! `BYTES` (as base64) are strings. Floats are numbers, or one of the strings
//! `NaN`, `Infinity` and `-Infinity`. Arrays are lists.
//!
//! Floats need care:
//!
//! * `serde_json`'s own float parsing is not correctly rounded unless its
//!   `float_roundtrip` feature is on. `str::parse` is, and a snapshot delivers
//!   the same float as exact binary, so anything less would produce rows that
//!   differ in the last bit.
//! * Spanner treats `-0.0` and `0.0` as one key. It reports the key as
//!   written in the record of the insert and as `0.0` in later records of the
//!   same row, so the sign must not reach the row.
//! * A `FLOAT32` travels widened to a double, which converts back exactly.
//! * The stream spells floats as JSON text and a snapshot sends them in
//!   binary, so for a float column ingested as text the decoder prints both.

use std::sync::Arc;

use base64::Engine;
use chrono::{DateTime, NaiveDate, Timelike, Utc};
use google_cloud_spanner::value::Value;
use mz_repr::adt::array::ArrayDimension;
use mz_repr::adt::date::Date;
use mz_repr::adt::jsonb::JsonbPacker;
use mz_repr::adt::numeric;
use mz_repr::adt::timestamp::CheckedTimestamp;
use mz_repr::{Datum, RelationDesc, Row, RowArena, strconv};
use ordered_float::OrderedFloat;

use crate::desc::SpannerTableDesc;
use crate::types::{NUMERIC_SCALE, SpannerType};
use crate::{SpannerDecodeError, SpannerError};

/// A JSON object from a change record: `keys`, `new_values` or `old_values`.
pub type JsonObject = serde_json::Map<String, serde_json::Value>;

pub trait WireValue {
    fn is_null(&self) -> bool;
    fn as_bool(&self) -> Option<bool>;
    fn as_str(&self) -> Option<&str>;
    fn as_number(&self) -> Option<f64>;
    fn elements(&self) -> Option<Box<dyn Iterator<Item = &Self> + '_>>;
}

impl WireValue for Value {
    fn is_null(&self) -> bool {
        Value::is_null(self)
    }
    fn as_bool(&self) -> Option<bool> {
        Value::as_bool(self)
    }
    fn as_str(&self) -> Option<&str> {
        Value::as_str(self)
    }
    fn as_number(&self) -> Option<f64> {
        Value::as_f64(self)
    }
    fn elements(&self) -> Option<Box<dyn Iterator<Item = &Self> + '_>> {
        self.as_list()
            .map(|list| -> Box<dyn Iterator<Item = &Self>> { Box::new(list.iter()) })
    }
}

impl WireValue for serde_json::Value {
    fn is_null(&self) -> bool {
        serde_json::Value::is_null(self)
    }
    fn as_bool(&self) -> Option<bool> {
        serde_json::Value::as_bool(self)
    }
    fn as_str(&self) -> Option<&str> {
        serde_json::Value::as_str(self)
    }
    fn as_number(&self) -> Option<f64> {
        // NOTE: Not `serde_json`'s own float parsing, see the module docs.
        match self {
            serde_json::Value::Number(n) => n.as_str().parse().ok(),
            _ => None,
        }
    }
    fn elements(&self) -> Option<Box<dyn Iterator<Item = &Self> + '_>> {
        self.as_array()
            .map(|list| -> Box<dyn Iterator<Item = &Self>> { Box::new(list.iter()) })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ColumnDecode {
    Bool,
    Int64,
    Float32,
    Float64,
    Numeric,
    String,
    Bytes,
    Date,
    Timestamp,
    Jsonb,
    Uuid,
    Text { float32: bool },
    Array(Box<ColumnDecode>),
}

impl ColumnDecode {
    fn for_type(ty: &SpannerType) -> Option<ColumnDecode> {
        Some(match ty {
            SpannerType::Bool => ColumnDecode::Bool,
            SpannerType::Int64 | SpannerType::Enum => ColumnDecode::Int64,
            SpannerType::Float32 => ColumnDecode::Float32,
            SpannerType::Float64 => ColumnDecode::Float64,
            SpannerType::Numeric => ColumnDecode::Numeric,
            SpannerType::String => ColumnDecode::String,
            SpannerType::Bytes | SpannerType::Proto => ColumnDecode::Bytes,
            SpannerType::Date => ColumnDecode::Date,
            SpannerType::Timestamp => ColumnDecode::Timestamp,
            SpannerType::Json => ColumnDecode::Jsonb,
            SpannerType::Uuid => ColumnDecode::Uuid,
            SpannerType::Array(element) => {
                ColumnDecode::Array(Box::new(ColumnDecode::for_type(element)?))
            }
            SpannerType::Interval | SpannerType::TokenList | SpannerType::Unknown(_) => {
                return None;
            }
        })
    }
}

#[derive(Debug, Clone)]
struct DecodeColumn {
    name: Arc<str>,
    decode: ColumnDecode,
    nullable: bool,
    is_key: bool,
}

impl DecodeColumn {
    fn invalid<W: WireValue>(&self, expected: &'static str, value: &W) -> SpannerDecodeError {
        let found = if let Some(s) = value.as_str() {
            // Enough to recognize the value without copying a large one.
            let mut end = s.len().min(64);
            while !s.is_char_boundary(end) {
                end -= 1;
            }
            format!("{:?}", &s[..end])
        } else if let Some(b) = value.as_bool() {
            b.to_string()
        } else if let Some(n) = value.as_number() {
            n.to_string()
        } else if value.elements().is_some() {
            "a list".to_string()
        } else {
            "an unknown value".to_string()
        };
        SpannerDecodeError::InvalidValue {
            column: self.name.to_string(),
            expected,
            found,
        }
    }

    fn decode<'a, W: WireValue>(
        &self,
        decode: &ColumnDecode,
        value: &'a W,
        arena: &'a RowArena,
    ) -> Result<Datum<'a>, SpannerDecodeError> {
        let string = |expected| value.as_str().ok_or_else(|| self.invalid(expected, value));
        let float = || {
            let n = match (value.as_number(), value.as_str()) {
                (Some(n), _) => n,
                (None, Some("NaN")) => f64::NAN,
                (None, Some("Infinity")) => f64::INFINITY,
                (None, Some("-Infinity")) => f64::NEG_INFINITY,
                (None, _) => return Err(self.invalid("a float", value)),
            };
            // NOTE: A zero key loses its sign, see the module docs.
            Ok(if self.is_key && n == 0.0 { 0.0 } else { n })
        };
        Ok(match decode {
            ColumnDecode::Bool => Datum::from(
                value
                    .as_bool()
                    .ok_or_else(|| self.invalid("a bool", value))?,
            ),
            ColumnDecode::Int64 => {
                let n: i64 = string("an int64")?
                    .parse()
                    .map_err(|_| self.invalid("an int64", value))?;
                Datum::Int64(n)
            }
            #[allow(clippy::as_conversions)]
            ColumnDecode::Float32 => Datum::Float32(OrderedFloat(float()? as f32)),
            ColumnDecode::Float64 => Datum::Float64(OrderedFloat(float()?)),
            ColumnDecode::Numeric => {
                let mut n = strconv::parse_numeric(string("a numeric")?)
                    .map_err(|_| self.invalid("a numeric", value))?;
                numeric::rescale(&mut n.0, NUMERIC_SCALE)
                    .map_err(|_| self.invalid("a numeric", value))?;
                Datum::Numeric(n)
            }
            ColumnDecode::String => Datum::String(string("a string")?),
            ColumnDecode::Bytes => {
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(string("base64 bytes")?)
                    .map_err(|_| self.invalid("base64 bytes", value))?;
                Datum::Bytes(arena.push_bytes(bytes))
            }
            ColumnDecode::Date => {
                let date = NaiveDate::parse_from_str(string("a date")?, "%Y-%m-%d")
                    .ok()
                    .and_then(|d| Date::try_from(d).ok())
                    .ok_or_else(|| self.invalid("a date", value))?;
                Datum::Date(date)
            }
            ColumnDecode::Timestamp => {
                let ts = DateTime::parse_from_rfc3339(string("a timestamp")?)
                    .ok()
                    .map(|ts| ts.with_timezone(&Utc))
                    // Spanner keeps nanoseconds and Materialize microseconds.
                    .and_then(|ts| ts.with_nanosecond(ts.nanosecond() / 1_000 * 1_000))
                    .and_then(|ts| CheckedTimestamp::from_timestamplike(ts).ok())
                    .ok_or_else(|| self.invalid("a timestamp", value))?;
                Datum::TimestampTz(ts)
            }
            ColumnDecode::Jsonb => {
                let text = string("json text")?;
                let mut result = Ok(());
                let datum = arena.make_datum(|packer| {
                    result = JsonbPacker::new(packer).pack_str(text);
                    if result.is_err() {
                        // `make_datum` reads one datum back, whatever happened.
                        packer.push(Datum::Null);
                    }
                });
                result.map_err(|_| self.invalid("json text", value))?;
                datum
            }
            ColumnDecode::Uuid => {
                let uuid = strconv::parse_uuid(string("a uuid")?)
                    .map_err(|_| self.invalid("a uuid", value))?;
                Datum::Uuid(uuid)
            }
            ColumnDecode::Text { float32 } => {
                if let Some(s) = value.as_str() {
                    Datum::String(s)
                } else if let Some(b) = value.as_bool() {
                    Datum::String(if b { "true" } else { "false" })
                } else if let Some(n) = value.as_number() {
                    #[allow(clippy::as_conversions)]
                    let text = if *float32 {
                        (n as f32).to_string()
                    } else {
                        n.to_string()
                    };
                    Datum::String(arena.push_string(text))
                } else {
                    return Err(self.invalid("a scalar", value));
                }
            }
            ColumnDecode::Array(element) => {
                let elements = value
                    .elements()
                    .ok_or_else(|| self.invalid("an array", value))?;
                let mut datums = Vec::new();
                for element_value in elements {
                    datums.push(if element_value.is_null() {
                        Datum::Null
                    } else {
                        self.decode(element, element_value, arena)?
                    });
                }
                // An empty array has no dimensions, as in PostgreSQL.
                let dims = [ArrayDimension {
                    lower_bound: 1,
                    length: datums.len(),
                }];
                let dims = if datums.is_empty() {
                    &dims[..0]
                } else {
                    &dims[..]
                };
                let mut result = Ok(());
                let datum = arena.make_datum(|packer| {
                    result = packer.try_push_array(dims, &datums);
                    if result.is_err() {
                        packer.push(Datum::Null);
                    }
                });
                result.map_err(|_| self.invalid("an array", value))?;
                datum
            }
        })
    }
}

#[derive(Debug, Clone)]
pub struct SpannerRowDecoder {
    columns: Vec<DecodeColumn>,
}

impl SpannerRowDecoder {
    pub(crate) fn try_new(
        table: &SpannerTableDesc,
        desc: &RelationDesc,
    ) -> Result<Self, SpannerError> {
        let columns = desc
            .iter()
            .map(|(col_name, col_type)| {
                let column = table
                    .columns
                    .iter()
                    .find(|c| c.name.as_ref() == col_name.as_str())
                    .ok_or_else(|| {
                        SpannerError::ProgrammingError(format!(
                            "no Spanner column named {col_name}"
                        ))
                    })?;
                let Some(table_col_type) = &column.column_type else {
                    return Err(SpannerError::ProgrammingError(format!(
                        "column {col_name} should have been excluded"
                    )));
                };
                if table_col_type != col_type {
                    return Err(SpannerError::ProgrammingError(format!(
                        "column {col_name} has mismatched type {table_col_type:?} vs {col_type:?}"
                    )));
                }
                let spanner_type = column.spanner_type();
                let decode = if column.text {
                    ColumnDecode::Text {
                        float32: spanner_type == SpannerType::Float32,
                    }
                } else {
                    ColumnDecode::for_type(&spanner_type).ok_or_else(|| {
                        SpannerError::ProgrammingError(format!(
                            "column {col_name} has unsupported type {}",
                            column.raw_type
                        ))
                    })?
                };
                Ok(DecodeColumn {
                    name: Arc::clone(&column.name),
                    decode,
                    nullable: col_type.nullable,
                    is_key: column.primary_key_ordinal.is_some(),
                })
            })
            .collect::<Result<_, SpannerError>>()?;
        Ok(SpannerRowDecoder { columns })
    }

    /// The columns of a decoded row, in order.
    pub fn column_names(&self) -> impl Iterator<Item = &str> {
        self.columns.iter().map(|c| c.name.as_ref())
    }

    /// Decodes a row of a query that selected [`Self::column_names`] in order.
    pub fn decode_values(&self, values: &[Value], row: &mut Row) -> Result<(), SpannerDecodeError> {
        if values.len() != self.columns.len() {
            return Err(SpannerDecodeError::ColumnCount {
                expected: self.columns.len(),
                found: values.len(),
            });
        }
        self.decode_with(|i, _| Ok(&values[i]), row)
    }

    /// Reads a key column from `keys` and any other column from the first of
    /// `values` that has it.
    pub fn decode_objects(
        &self,
        keys: &JsonObject,
        values: &[&JsonObject],
        row: &mut Row,
    ) -> Result<(), SpannerDecodeError> {
        self.decode_with(
            |_, column| {
                let found = if column.is_key {
                    keys.get(column.name.as_ref())
                } else {
                    values.iter().find_map(|v| v.get(column.name.as_ref()))
                };
                found.ok_or_else(|| SpannerDecodeError::MissingColumn(column.name.to_string()))
            },
            row,
        )
    }

    fn decode_with<'a, W: WireValue + 'a>(
        &self,
        mut value: impl FnMut(usize, &DecodeColumn) -> Result<&'a W, SpannerDecodeError>,
        row: &mut Row,
    ) -> Result<(), SpannerDecodeError> {
        let arena = RowArena::new();
        let mut datums = Vec::with_capacity(self.columns.len());
        for (i, column) in self.columns.iter().enumerate() {
            let value = value(i, column)?;
            let datum = if !value.is_null() {
                column.decode(&column.decode, value, &arena)?
            } else if column.nullable {
                Datum::Null
            } else {
                return Err(SpannerDecodeError::UnexpectedNull(column.name.to_string()));
            };
            datums.push(datum);
        }
        row.packer().extend(datums);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use mz_ore::assert_ok;
    use mz_proto::protobuf_roundtrip;
    use proptest::prelude::*;

    use super::*;
    use crate::desc::{ProtoSpannerTableDesc, SpannerColumnRaw, SpannerTableRaw};

    fn column(name: &str, ty: &str, nullable: bool, key: Option<u32>) -> SpannerColumnRaw {
        SpannerColumnRaw {
            name: name.into(),
            spanner_type: ty.into(),
            is_nullable: nullable,
            is_generated: false,
            primary_key_ordinal: key,
        }
    }

    fn table(columns: Vec<SpannerColumnRaw>) -> SpannerTableDesc {
        SpannerTableDesc::new(&SpannerTableRaw {
            schema_name: "".into(),
            name: "t".into(),
            columns,
        })
    }

    fn relation_desc(table: &SpannerTableDesc) -> RelationDesc {
        let mut builder = RelationDesc::builder();
        for column in table.columns.iter() {
            if let Some(ty) = &column.column_type {
                builder = builder.with_column(column.name.as_ref(), ty.clone());
            }
        }
        builder.finish()
    }

    fn object(json: &str) -> JsonObject {
        serde_json::from_str(json).expect("valid json object")
    }

    #[mz_ore::test]
    fn parse_types() {
        let cases = [
            ("INT64", SpannerType::Int64),
            ("STRING(MAX)", SpannerType::String),
            ("STRING(100)", SpannerType::String),
            ("BYTES(MAX)", SpannerType::Bytes),
            ("FLOAT32", SpannerType::Float32),
            (
                "ARRAY<STRING(MAX)>",
                SpannerType::Array(Box::new(SpannerType::String)),
            ),
            (
                "ARRAY<FLOAT32>(vector_length=>8)",
                SpannerType::Array(Box::new(SpannerType::Float32)),
            ),
            ("PROTO<a.b.C>", SpannerType::Proto),
            ("ENUM<a.b.E>", SpannerType::Enum),
            ("TOKENLIST", SpannerType::TokenList),
            (
                "character varying",
                SpannerType::Unknown("character varying".into()),
            ),
        ];
        for (text, expected) in cases {
            assert_eq!(SpannerType::parse(text), expected, "{text}");
        }

        let record_cases = [
            (r#"{"code":"INT64"}"#, SpannerType::Int64),
            (
                r#"{"array_element_type":{"code":"JSON"},"code":"ARRAY"}"#,
                SpannerType::Array(Box::new(SpannerType::Json)),
            ),
            (
                r#"{"code":"NUMERIC","type_annotation":"PG_NUMERIC"}"#,
                SpannerType::Unknown("NUMERIC/PG_NUMERIC".into()),
            ),
        ];
        for (json, expected) in record_cases {
            assert_eq!(
                SpannerType::parse_record_type(json).expect("valid"),
                expected,
                "{json}"
            );
        }
    }

    #[mz_ore::test]
    fn timestamp_key_is_not_unique() {
        let mut t = table(vec![
            column("k", "INT64", false, Some(0)),
            column("ts", "TIMESTAMP", false, Some(1)),
        ]);
        assert!(
            t.primary_key().is_none(),
            "two keys a nanosecond apart decode to the same row"
        );
        t.apply_text_columns(&BTreeSet::from(["ts"]));
        assert_eq!(
            t.primary_key().expect("key").len(),
            2,
            "as text the timestamp keeps all nine digits"
        );
    }

    #[mz_ore::test]
    fn column_handling() {
        let mut t = table(vec![
            column("k", "INT64", false, Some(0)),
            column("iv", "INTERVAL", true, None),
            column("arr", "ARRAY<INT64>", true, None),
            SpannerColumnRaw {
                is_generated: true,
                ..column("gen", "INT64", true, None)
            },
            SpannerColumnRaw {
                is_generated: true,
                ..column("gen_key", "INT64", false, Some(1))
            },
        ]);
        let excluded: Vec<_> = t.columns.iter().map(|c| c.is_excluded()).collect();
        assert_eq!(excluded, [false, true, false, true, false]);
        assert!(t.columns[1].unsupported_reason().is_some());
        assert_eq!(t.primary_key().expect("key").len(), 2);

        t.apply_text_columns(&BTreeSet::from(["iv", "arr", "gen"]));
        let text: Vec<_> = t.columns.iter().map(|c| c.text).collect();
        assert_eq!(
            text,
            [false, true, false, false, false],
            "only a scalar that is in the stream becomes text"
        );

        t.apply_excl_columns(&BTreeSet::from(["gen_key"]));
        assert!(
            t.primary_key().is_none(),
            "excluding a key column drops the key"
        );
    }

    #[mz_ore::test]
    fn decode_stream_and_snapshot_agree() {
        let t = table(vec![
            column("k", "FLOAT64", false, Some(0)),
            column("b", "BOOL", true, None),
            column("i", "INT64", true, None),
            column("f32", "FLOAT32", true, None),
            column("f64", "FLOAT64", true, None),
            column("n", "NUMERIC", true, None),
            column("s", "STRING(MAX)", true, None),
            column("by", "BYTES(MAX)", true, None),
            column("d", "DATE", true, None),
            column("ts", "TIMESTAMP", true, None),
            column("j", "JSON", true, None),
            column("u", "UUID", true, None),
            column("af", "ARRAY<FLOAT64>", true, None),
            column("aj", "ARRAY<JSON>", true, None),
            column("ae", "ARRAY<STRING(MAX)>", true, None),
        ]);
        let decoder = t.decoder(&relation_desc(&t)).expect("decoder");

        // The same row, as a change record and as a query result would
        // deliver it.
        let keys = object(r#"{"k":-0.0}"#);
        let new_values = object(
            r#"{"b":true,"i":"-9223372036854775808","f32":0.10000000149011612,
                "f64":1.7976931348623157e+308,"n":"-1.5","s":"héllo","by":"AP8Q",
                "d":"0001-01-01","ts":"2026-01-01T00:00:00.123456789Z",
                "j":"{\"a\":1.0,\"big\":12345678901234567890}",
                "u":"6ba7b810-9dad-11d1-80b4-00c04fd430c8",
                "af":[0.1,null,"NaN","-Infinity",5e-324],"aj":["1",null,"null"],"ae":[]}"#,
        );
        let mut from_stream = Row::default();
        decoder
            .decode_objects(&keys, &[&new_values], &mut from_stream)
            .expect("stream row decodes");

        let values: Vec<Value> = vec![
            0.0f64.into(),
            true.into(),
            "-9223372036854775808".to_string().into(),
            0.10000000149011612f64.into(),
            1.7976931348623157e308f64.into(),
            "-1.5".to_string().into(),
            "héllo".to_string().into(),
            "AP8Q".to_string().into(),
            "0001-01-01".to_string().into(),
            "2026-01-01T00:00:00.123456789Z".to_string().into(),
            r#"{"a":1.0,"big":12345678901234567890}"#.to_string().into(),
            "6ba7b810-9dad-11d1-80b4-00c04fd430c8".to_string().into(),
            vec![
                Value::from(0.1f64),
                Value::null(),
                Value::from("NaN".to_string()),
                Value::from("-Infinity".to_string()),
                Value::from(5e-324f64),
            ]
            .into(),
            vec![
                Value::from("1".to_string()),
                Value::null(),
                Value::from("null".to_string()),
            ]
            .into(),
            Vec::<Value>::new().into(),
        ];
        let mut from_snapshot = Row::default();
        decoder
            .decode_values(&values, &mut from_snapshot)
            .expect("snapshot row decodes");

        assert_eq!(
            from_stream, from_snapshot,
            "both paths must produce identical rows"
        );

        let datums = from_stream.unpack();
        assert_eq!(
            datums[0],
            Datum::Float64(OrderedFloat(0.0)),
            "a negative zero key is normalized"
        );
        assert!(
            datums[0].unwrap_float64().is_sign_positive(),
            "a negative zero key is normalized"
        );
        assert_eq!(datums[3], Datum::Float32(OrderedFloat(0.1f32)));
        assert_eq!(
            datums[5].unwrap_numeric().0.to_standard_notation_string(),
            "-1.5"
        );
        assert_eq!(
            datums[9].unwrap_timestamptz().to_string(),
            "2026-01-01 00:00:00.123456 UTC",
            "nanoseconds are truncated, not rounded"
        );
        assert_eq!(datums[14].unwrap_array().dims().into_iter().count(), 0);
    }

    #[mz_ore::test]
    fn decode_update_overlays_old_values() {
        let t = table(vec![
            column("k", "INT64", false, Some(0)),
            column("a", "STRING(MAX)", true, None),
            column("b", "INT64", true, None),
        ]);
        let decoder = t.decoder(&relation_desc(&t)).expect("decoder");
        let keys = object(r#"{"k":"1"}"#);
        let new_values = object(r#"{"a":"new","b":"5"}"#);
        let old_values = object(r#"{"a":null}"#);

        let mut old_row = Row::default();
        decoder
            .decode_objects(&keys, &[&old_values, &new_values], &mut old_row)
            .expect("old row decodes");
        assert_eq!(
            old_row.unpack(),
            [Datum::Int64(1), Datum::Null, Datum::Int64(5)],
            "an old NULL wins over the new value"
        );
    }

    #[mz_ore::test]
    fn decode_errors() {
        let t = table(vec![
            column("k", "INT64", false, Some(0)),
            column("a", "INT64", false, None),
        ]);
        let decoder = t.decoder(&relation_desc(&t)).expect("decoder");
        let mut row = Row::default();
        let keys = object(r#"{"k":"1"}"#);

        let err = decoder
            .decode_objects(&keys, &[&object("{}")], &mut row)
            .expect_err("a missing column is an error");
        assert!(matches!(err, SpannerDecodeError::MissingColumn(c) if c == "a"));

        let err = decoder
            .decode_objects(&keys, &[&object(r#"{"a":null}"#)], &mut row)
            .expect_err("a NULL in a NOT NULL column is an error");
        assert!(matches!(err, SpannerDecodeError::UnexpectedNull(c) if c == "a"));

        let err = decoder
            .decode_objects(&keys, &[&object(r#"{"a":"x"}"#)], &mut row)
            .expect_err("a value of the wrong type is an error");
        assert!(matches!(err, SpannerDecodeError::InvalidValue { .. }));

        assert_ok!(decoder.decode_objects(&keys, &[&object(r#"{"a":"2"}"#)], &mut row));
    }

    #[mz_ore::test]
    fn decode_json_number_out_of_range() {
        let mut t = table(vec![
            column("k", "INT64", false, Some(0)),
            column("j", "JSON", true, None),
        ]);
        let keys = object(r#"{"k":"1"}"#);
        let values = object(r#"{"j":"{\"e\":1e+100}"}"#);
        let mut row = Row::default();

        let decoder = t.decoder(&relation_desc(&t)).expect("decoder");
        let err = decoder
            .decode_objects(&keys, &[&values], &mut row)
            .expect_err("jsonb numbers are numerics, which cannot hold 1e100");
        assert!(matches!(err, SpannerDecodeError::InvalidValue { column, .. } if column == "j"));

        t.apply_text_columns(&BTreeSet::from(["j"]));
        let decoder = t.decoder(&relation_desc(&t)).expect("decoder");
        assert_ok!(
            decoder.decode_objects(&keys, &[&values], &mut row),
            "as text the value is kept as Spanner sent it"
        );
    }

    #[mz_ore::test]
    fn decode_text_columns() {
        let mut t = table(vec![
            column("k", "INT64", false, Some(0)),
            column("f32", "FLOAT32", true, None),
            column("f64", "FLOAT64", true, None),
            column("ts", "TIMESTAMP", true, None),
            column("b", "BOOL", true, None),
        ]);
        t.apply_text_columns(&BTreeSet::from(["f32", "f64", "ts", "b"]));
        let decoder = t.decoder(&relation_desc(&t)).expect("decoder");

        let mut from_stream = Row::default();
        decoder
            .decode_objects(
                &object(r#"{"k":"1"}"#),
                &[&object(
                    r#"{"f32":0.10000000149011612,"f64":1e+21,"ts":"2026-01-01T00:00:00.123456789Z","b":true}"#,
                )],
                &mut from_stream,
            )
            .expect("stream row decodes");
        let mut from_snapshot = Row::default();
        decoder
            .decode_values(
                &[
                    "1".to_string().into(),
                    0.10000000149011612f64.into(),
                    1e21f64.into(),
                    "2026-01-01T00:00:00.123456789Z".to_string().into(),
                    true.into(),
                ],
                &mut from_snapshot,
            )
            .expect("snapshot row decodes");
        assert_eq!(from_stream, from_snapshot);
        assert_eq!(
            from_stream.unpack(),
            [
                Datum::Int64(1),
                Datum::String("0.1"),
                Datum::String("1000000000000000000000"),
                Datum::String("2026-01-01T00:00:00.123456789Z"),
                Datum::String("true"),
            ]
        );
    }

    proptest! {
        #[mz_ore::test]
        #[cfg_attr(miri, ignore)] // too slow
        fn table_desc_protobuf_roundtrip(expect in any::<SpannerTableDesc>()) {
            let actual = protobuf_roundtrip::<_, ProtoSpannerTableDesc>(&expect);
            assert_ok!(actual);
            assert_eq!(actual.unwrap(), expect);
        }

        /// A float printed in shortest form, as the stream does, decodes to
        /// the bits a snapshot delivers.
        #[mz_ore::test]
        #[cfg_attr(miri, ignore)] // too slow
        fn float_text_round_trips(bits in any::<u64>()) {
            let f = f64::from_bits(bits);
            prop_assume!(f.is_finite());
            let json: serde_json::Value =
                serde_json::from_str(&format!("{f:e}")).expect("valid json number");
            let parsed = WireValue::as_number(&json).expect("a number");
            prop_assert_eq!(parsed.to_bits(), f.to_bits());
        }
    }
}
