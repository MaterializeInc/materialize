// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Source-neutral data types and the Spanner value decoder.
//!
//! Snapshot rows arrive as protobuf `Value`s and change records carry JSON, but
//! both use Spanner's JSON value encoding: INT64 and NUMERIC as strings, BYTES
//! as base64, DATE and TIMESTAMP as text, FLOAT NaN and infinities as the
//! strings `"NaN"`, `"Infinity"` and `"-Infinity"`. [`decode`] is generic over
//! both wire forms through [`Wire`], so a row read by a snapshot compares equal
//! to the same row read from a change stream.

use std::cmp::Ordering;
use std::fmt;

use base64::Engine;
use chrono::{DateTime, NaiveDate};
use serde::{Deserialize, Serialize};

use crate::error::Error;

/// A position in the upstream commit order: a commit timestamp in
/// microseconds since the Unix epoch.
#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize
)]
pub struct Offset(pub u64);

impl Offset {
    /// The offset one microsecond later.
    pub fn step_forward(self) -> Offset {
        Offset(self.0.saturating_add(1))
    }

    /// The offset one microsecond earlier.
    pub fn step_back(self) -> Offset {
        Offset(self.0.saturating_sub(1))
    }

    pub(crate) fn parse(s: &str) -> Result<Offset, String> {
        let micros = parse_timestamp_micros(s)?;
        u64::try_from(micros)
            .map(Offset)
            .map_err(|_| format!("timestamp {s} is before the Unix epoch"))
    }

    /// Fails for offsets past year 9999, which Spanner cannot represent.
    pub(crate) fn to_timestamp(self) -> Result<google_cloud_spanner::value::Timestamp, Error> {
        let secs = i64::try_from(self.0 / 1_000_000).expect("u64 / 10^6 fits in i64");
        let nanos = i32::try_from((self.0 % 1_000_000) * 1_000).expect("nanos fit in i32");
        google_cloud_spanner::value::Timestamp::new(secs, nanos)
            .map_err(|e| Error::Config(format!("offset {} is not a valid timestamp: {e}", self.0)))
    }

    pub(crate) fn from_timestamp(ts: &google_cloud_spanner::value::Timestamp) -> Offset {
        let micros = ts.seconds() * 1_000_000 + i64::from(ts.nanos() / 1_000);
        Offset(u64::try_from(micros).expect("server timestamps are after the Unix epoch"))
    }
}

impl fmt::Display for Offset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match i64::try_from(self.0)
            .ok()
            .and_then(DateTime::from_timestamp_micros)
        {
            Some(ts) => write!(f, "{}", ts.format("%Y-%m-%dT%H:%M:%S%.6fZ")),
            None => write!(f, "{}us", self.0),
        }
    }
}

/// The type of a column, as ingested.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ColumnType {
    Bool,
    Int64,
    Float32,
    Float64,
    /// Decimal text. GoogleSQL NUMERIC has precision 38 and scale 9. PostgreSQL
    /// dialect numeric is unbounded and can include `NaN`.
    Numeric,
    /// Also used for UUID columns, which Spanner encodes as text.
    String,
    Bytes,
    Date,
    Timestamp,
    /// JSON text, passed through as Spanner serialized it.
    Json,
    List(Box<ColumnType>),
}

/// A column of a [`TableSchema`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Column {
    pub name: String,
    pub ty: ColumnType,
    pub nullable: bool,
}

/// A table to ingest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSchema {
    /// `[schema, table]`. The default schema is `""` in GoogleSQL databases
    /// and `"public"` in PostgreSQL dialect databases.
    pub reference: Vec<String>,
    pub columns: Vec<Column>,
    /// Indices into `columns` of the primary key, in key order.
    pub key: Vec<usize>,
}

impl TableSchema {
    pub fn schema_name(&self) -> &str {
        self.reference.first().map(String::as_str).unwrap_or("")
    }

    pub fn table_name(&self) -> &str {
        self.reference.get(1).map(String::as_str).unwrap_or("")
    }

    /// The name change records use for this table: `table` for the default
    /// schema and `schema.table` otherwise.
    pub(crate) fn qualified_name(&self) -> String {
        match self.schema_name() {
            "" | "public" => self.table_name().to_string(),
            schema => format!("{schema}.{}", self.table_name()),
        }
    }
}

/// A column value.
///
/// Equality on floats is IEEE equality, so `NaN != NaN`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Value {
    Null,
    Bool(bool),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    Numeric(String),
    String(String),
    Bytes(Vec<u8>),
    /// Days since 1970-01-01.
    Date(i32),
    /// Microseconds since the Unix epoch, UTC. Spanner keeps nanoseconds,
    /// which are truncated toward negative infinity.
    Timestamp(i64),
    Json(String),
    List(Vec<Value>),
}

impl Value {
    fn rank(&self) -> u8 {
        match self {
            Value::Null => 0,
            Value::Bool(_) => 1,
            Value::Int64(_) => 2,
            Value::Float32(_) => 3,
            Value::Float64(_) => 4,
            Value::Numeric(_) => 5,
            Value::String(_) => 6,
            Value::Bytes(_) => 7,
            Value::Date(_) => 8,
            Value::Timestamp(_) => 9,
            Value::Json(_) => 10,
            Value::List(_) => 11,
        }
    }

    /// A total order, for using values as map keys.
    pub(crate) fn total_cmp(&self, other: &Value) -> Ordering {
        match (self, other) {
            (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
            (Value::Int64(a), Value::Int64(b)) => a.cmp(b),
            (Value::Float32(a), Value::Float32(b)) => a.total_cmp(b),
            (Value::Float64(a), Value::Float64(b)) => a.total_cmp(b),
            (Value::Numeric(a), Value::Numeric(b))
            | (Value::String(a), Value::String(b))
            | (Value::Json(a), Value::Json(b)) => a.cmp(b),
            (Value::Bytes(a), Value::Bytes(b)) => a.cmp(b),
            (Value::Date(a), Value::Date(b)) => a.cmp(b),
            (Value::Timestamp(a), Value::Timestamp(b)) => a.cmp(b),
            (Value::List(a), Value::List(b)) => cmp_values(a, b),
            _ => self.rank().cmp(&other.rank()),
        }
    }
}

pub(crate) fn cmp_values(a: &[Value], b: &[Value]) -> Ordering {
    for i in 0..a.len().min(b.len()) {
        match a[i].total_cmp(&b[i]) {
            Ordering::Equal => {}
            ord => return ord,
        }
    }
    a.len().cmp(&b.len())
}

/// A change to one row.
#[derive(Clone, Debug, PartialEq)]
pub enum Change {
    /// The full new row, in [`TableSchema::columns`] order.
    Upsert(Vec<Value>),
    /// The key of the deleted row, in [`TableSchema::key`] order.
    Delete(Vec<Value>),
}

/// A value in one of Spanner's two wire forms (protobuf or JSON).
pub(crate) trait Wire {
    fn is_null(&self) -> bool;
    fn as_bool(&self) -> Option<bool>;
    fn as_str(&self) -> Option<&str>;
    /// A JSON or protobuf number.
    fn as_f64(&self) -> Option<f64>;
    /// A JSON integer. Protobuf values never carry INT64 as a number.
    fn as_i64(&self) -> Option<i64>;
    fn elements(&self) -> Option<impl Iterator<Item = &Self>>;
    fn describe(&self) -> String;
}

impl Wire for serde_json::Value {
    fn is_null(&self) -> bool {
        self.is_null()
    }
    fn as_bool(&self) -> Option<bool> {
        self.as_bool()
    }
    fn as_str(&self) -> Option<&str> {
        self.as_str()
    }
    fn as_f64(&self) -> Option<f64> {
        self.as_f64()
    }
    fn as_i64(&self) -> Option<i64> {
        self.as_i64()
    }
    fn elements(&self) -> Option<impl Iterator<Item = &Self>> {
        self.as_array().map(|a| a.iter())
    }
    fn describe(&self) -> String {
        truncate(self.to_string())
    }
}

impl Wire for google_cloud_spanner::value::Value {
    fn is_null(&self) -> bool {
        self.is_null()
    }
    fn as_bool(&self) -> Option<bool> {
        self.as_bool()
    }
    fn as_str(&self) -> Option<&str> {
        self.as_str()
    }
    fn as_f64(&self) -> Option<f64> {
        self.as_f64()
    }
    fn as_i64(&self) -> Option<i64> {
        None
    }
    fn elements(&self) -> Option<impl Iterator<Item = &Self>> {
        self.as_list().map(|l| l.iter())
    }
    fn describe(&self) -> String {
        truncate(format!("{self:?}"))
    }
}

fn truncate(mut s: String) -> String {
    if s.len() > 100 {
        let mut end = 100;
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        s.truncate(end);
        s.push_str("...");
    }
    s
}

/// Decodes one value of type `ty`.
pub(crate) fn decode<W: Wire>(ty: &ColumnType, w: &W) -> Result<Value, String> {
    if w.is_null() {
        return Ok(Value::Null);
    }
    let decoded = match ty {
        ColumnType::Bool => w.as_bool().map(Value::Bool),
        ColumnType::Int64 => w
            .as_str()
            .and_then(|s| s.parse().ok())
            .or_else(|| w.as_i64())
            .map(Value::Int64),
        ColumnType::Float32 => decode_float(w).map(|f| {
            // Spanner widens FLOAT32 to a double on the wire, so narrowing is exact.
            #[allow(clippy::as_conversions)]
            let f = f as f32;
            Value::Float32(f)
        }),
        ColumnType::Float64 => decode_float(w).map(Value::Float64),
        ColumnType::Numeric => w.as_str().map(|s| Value::Numeric(s.to_string())),
        ColumnType::String => w.as_str().map(|s| Value::String(s.to_string())),
        ColumnType::Json => w.as_str().map(|s| Value::Json(s.to_string())),
        ColumnType::Bytes => w.as_str().and_then(|s| {
            base64::engine::general_purpose::STANDARD
                .decode(s)
                .ok()
                .map(Value::Bytes)
        }),
        ColumnType::Date => w.as_str().and_then(|s| parse_date(s).ok()).map(Value::Date),
        ColumnType::Timestamp => w
            .as_str()
            .and_then(|s| parse_timestamp_micros(s).ok())
            .map(Value::Timestamp),
        ColumnType::List(elem) => match w.elements() {
            Some(elements) => {
                let mut out = Vec::new();
                for e in elements {
                    out.push(decode_element(elem, e)?);
                }
                Some(Value::List(out))
            }
            None => None,
        },
    };
    decoded.ok_or_else(|| format!("cannot decode {} as {ty:?}", w.describe()))
}

fn decode_element<W: Wire>(ty: &ColumnType, w: &W) -> Result<Value, String> {
    // NOTE: the emulator encodes a NULL element of a non-string array as the
    // string "NULL" in change records. That string is not a valid encoding of
    // these types, so treating it as NULL cannot misread a real value. STRING
    // and BYTES arrays are excluded because "NULL" is valid text and base64.
    if w.as_str() == Some("NULL")
        && matches!(
            ty,
            ColumnType::Int64
                | ColumnType::Float32
                | ColumnType::Float64
                | ColumnType::Numeric
                | ColumnType::Date
                | ColumnType::Timestamp
        )
    {
        return Ok(Value::Null);
    }
    decode(ty, w)
}

fn decode_float<W: Wire>(w: &W) -> Option<f64> {
    w.as_f64().or_else(|| match w.as_str()? {
        "NaN" => Some(f64::NAN),
        "Infinity" => Some(f64::INFINITY),
        "-Infinity" => Some(f64::NEG_INFINITY),
        _ => None,
    })
}

fn parse_date(s: &str) -> Result<i32, String> {
    let date = NaiveDate::parse_from_str(s, "%Y-%m-%d").map_err(|e| format!("{s}: {e}"))?;
    let days = date.signed_duration_since(NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid"));
    i32::try_from(days.num_days()).map_err(|_| format!("date {s} out of range"))
}

/// Parses an RFC 3339 timestamp (`Z` or `+00:00`, up to nanoseconds) into
/// microseconds since the epoch, truncating toward negative infinity.
pub(crate) fn parse_timestamp_micros(s: &str) -> Result<i64, String> {
    DateTime::parse_from_rfc3339(s)
        .map(|ts| ts.timestamp_micros())
        .map_err(|e| format!("invalid timestamp {s}: {e}"))
}

/// Maps an `INFORMATION_SCHEMA.COLUMNS.SPANNER_TYPE` string. `None` means the
/// type is not supported.
pub(crate) fn column_type_from_spanner_type(ty: &str) -> Option<ColumnType> {
    let ty = ty.trim();
    if let Some(inner) = ty.strip_prefix("ARRAY<").and_then(|t| t.strip_suffix('>')) {
        return column_type_from_spanner_type(inner).map(|t| ColumnType::List(Box::new(t)));
    }
    if let Some(inner) = ty.strip_suffix("[]") {
        return column_type_from_spanner_type(inner).map(|t| ColumnType::List(Box::new(t)));
    }
    // Strip a length, as in STRING(MAX) or character varying(10).
    let base = ty.split('(').next().unwrap_or(ty).trim();
    let mapped = match base {
        "BOOL" | "boolean" => ColumnType::Bool,
        "INT64" | "bigint" => ColumnType::Int64,
        "FLOAT32" | "real" => ColumnType::Float32,
        "FLOAT64" | "double precision" => ColumnType::Float64,
        "NUMERIC" | "numeric" => ColumnType::Numeric,
        "STRING" | "character varying" | "text" | "UUID" | "uuid" => ColumnType::String,
        "BYTES" | "bytea" => ColumnType::Bytes,
        "DATE" | "date" => ColumnType::Date,
        "TIMESTAMP" | "timestamp with time zone" | "spanner.commit_timestamp" => {
            ColumnType::Timestamp
        }
        "JSON" | "jsonb" => ColumnType::Json,
        _ => return None,
    };
    Some(mapped)
}

/// Maps a change record `column_types[].type` JSON object, such as
/// `{"code":"ARRAY","array_element_type":{"code":"INT64"}}`. `None` means the
/// type is not supported.
pub(crate) fn column_type_from_record_type(ty: &serde_json::Value) -> Option<ColumnType> {
    let mapped = match ty.get("code")?.as_str()? {
        "BOOL" => ColumnType::Bool,
        "INT64" => ColumnType::Int64,
        "FLOAT32" => ColumnType::Float32,
        "FLOAT64" => ColumnType::Float64,
        "NUMERIC" => ColumnType::Numeric,
        "STRING" | "UUID" => ColumnType::String,
        "BYTES" => ColumnType::Bytes,
        "DATE" => ColumnType::Date,
        "TIMESTAMP" => ColumnType::Timestamp,
        "JSON" => ColumnType::Json,
        "ARRAY" => ColumnType::List(Box::new(column_type_from_record_type(
            ty.get("array_element_type")?,
        )?)),
        _ => return None,
    };
    Some(mapped)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn j(ty: &ColumnType, v: serde_json::Value) -> Value {
        decode(ty, &v).unwrap()
    }

    fn p(ty: &ColumnType, v: impl Into<google_cloud_spanner::value::Value>) -> Value {
        decode(ty, &v.into()).unwrap()
    }

    #[test]
    fn int64_is_a_string_and_keeps_precision() {
        assert_eq!(
            j(&ColumnType::Int64, json!("9007199254740993")),
            Value::Int64(9007199254740993)
        );
        assert_eq!(
            p(&ColumnType::Int64, "-9223372036854775808".to_string()),
            Value::Int64(i64::MIN)
        );
        // PostgreSQL dialect records can carry plain JSON integers.
        assert_eq!(j(&ColumnType::Int64, json!(7)), Value::Int64(7));
        assert!(decode(&ColumnType::Int64, &json!("1.5")).is_err());
    }

    #[test]
    fn floats_and_special_values() {
        assert_eq!(j(&ColumnType::Float64, json!(1.5)), Value::Float64(1.5));
        assert_eq!(j(&ColumnType::Float32, json!(0.1)), Value::Float32(0.1));
        // A FLOAT32 widened to a double on the protobuf wire narrows back exactly.
        assert_eq!(
            p(
                &ColumnType::Float32,
                google_cloud_spanner::value::Value::from(f64::from(0.1f32))
            ),
            Value::Float32(0.1)
        );
        assert_eq!(
            j(&ColumnType::Float64, json!("Infinity")),
            Value::Float64(f64::INFINITY)
        );
        assert_eq!(
            j(&ColumnType::Float32, json!("-Infinity")),
            Value::Float32(f32::NEG_INFINITY)
        );
        let Value::Float64(nan) = j(&ColumnType::Float64, json!("NaN")) else {
            panic!("expected a float");
        };
        assert!(nan.is_nan());
        // The emulator emits NaN and infinities as JSON null in change records,
        // which decodes to NULL. See the emulator notes in the crate docs.
        assert_eq!(j(&ColumnType::Float64, json!(null)), Value::Null);
    }

    #[test]
    fn text_types() {
        assert_eq!(
            j(
                &ColumnType::Numeric,
                json!("12345678901234567890123456789.123456789")
            ),
            Value::Numeric("12345678901234567890123456789.123456789".into())
        );
        assert_eq!(
            j(&ColumnType::String, json!("héllo \"q\"")),
            Value::String("héllo \"q\"".into())
        );
        assert_eq!(
            j(
                &ColumnType::String,
                json!("123e4567-e89b-12d3-a456-426614174000")
            ),
            Value::String("123e4567-e89b-12d3-a456-426614174000".into())
        );
        assert_eq!(
            j(&ColumnType::Json, json!("{\"a\":[1,2.5,null],\"b\":1}")),
            Value::Json("{\"a\":[1,2.5,null],\"b\":1}".into())
        );
        assert_eq!(
            j(&ColumnType::Bytes, json!("AP9hYmM=")),
            Value::Bytes(vec![0x00, 0xff, b'a', b'b', b'c'])
        );
        assert!(decode(&ColumnType::Bytes, &json!("not base64!")).is_err());
    }

    #[test]
    fn dates_and_timestamps() {
        assert_eq!(j(&ColumnType::Date, json!("1970-01-02")), Value::Date(1));
        assert_eq!(
            j(&ColumnType::Date, json!("2024-02-29")),
            Value::Date(19782)
        );
        assert_eq!(
            j(&ColumnType::Date, json!("0001-01-01")),
            Value::Date(-719162)
        );
        // Nanoseconds are truncated toward negative infinity.
        assert_eq!(
            j(
                &ColumnType::Timestamp,
                json!("2024-01-01T00:00:00.123456789Z")
            ),
            Value::Timestamp(1704067200123456)
        );
        assert_eq!(
            j(
                &ColumnType::Timestamp,
                json!("1969-12-31T23:59:59.9999999Z")
            ),
            Value::Timestamp(-1)
        );
        // The PostgreSQL dialect writes +00:00 instead of Z.
        assert_eq!(
            j(
                &ColumnType::Timestamp,
                json!("2024-01-01T00:00:00.123456+00:00")
            ),
            Value::Timestamp(1704067200123456)
        );
        // The emulator writes this sentinel for commit timestamp columns in
        // INSERT records. It is a valid timestamp, so it decodes as one.
        assert_eq!(
            j(&ColumnType::Timestamp, json!("9999-12-31T23:59:59.999999Z")),
            Value::Timestamp(253402300799999999)
        );
    }

    #[test]
    fn arrays() {
        let ints = ColumnType::List(Box::new(ColumnType::Int64));
        assert_eq!(
            j(&ints, json!(["1", null, "3"])),
            Value::List(vec![Value::Int64(1), Value::Null, Value::Int64(3)])
        );
        // The emulator encodes a NULL INT64 element as the string "NULL".
        assert_eq!(
            j(&ints, json!(["1", "NULL"])),
            Value::List(vec![Value::Int64(1), Value::Null])
        );
        // For STRING arrays "NULL" is a real value.
        let strings = ColumnType::List(Box::new(ColumnType::String));
        assert_eq!(
            j(&strings, json!(["NULL"])),
            Value::List(vec![Value::String("NULL".into())])
        );
        let proto_list = google_cloud_spanner::value::Value::from(vec![
            google_cloud_spanner::value::Value::from("1".to_string()),
            google_cloud_spanner::value::Value::null(),
        ]);
        assert_eq!(
            decode(&ints, &proto_list).unwrap(),
            Value::List(vec![Value::Int64(1), Value::Null])
        );
    }

    #[test]
    fn type_names() {
        assert_eq!(
            column_type_from_spanner_type("ARRAY<STRING(MAX)>"),
            Some(ColumnType::List(Box::new(ColumnType::String)))
        );
        assert_eq!(
            column_type_from_spanner_type("character varying(10)[]"),
            Some(ColumnType::List(Box::new(ColumnType::String)))
        );
        assert_eq!(
            column_type_from_spanner_type("timestamp with time zone"),
            Some(ColumnType::Timestamp)
        );
        assert_eq!(column_type_from_spanner_type("TOKENLIST"), None);
        assert_eq!(column_type_from_spanner_type("PROTO<a.B>"), None);
        assert_eq!(
            column_type_from_record_type(
                &json!({"code":"ARRAY","array_element_type":{"code":"UUID"}})
            ),
            Some(ColumnType::List(Box::new(ColumnType::String)))
        );
        assert_eq!(
            column_type_from_record_type(&json!({"code":"NUMERIC","type_annotation":"PG_NUMERIC"})),
            Some(ColumnType::Numeric)
        );
    }

    #[test]
    fn offsets() {
        let o = Offset::parse("2026-12-03T05:22:01.062124Z").unwrap();
        assert_eq!(o.to_string(), "2026-12-03T05:22:01.062124Z");
        assert_eq!(Offset::from_timestamp(&o.to_timestamp().unwrap()), o);
        assert!(Offset(u64::MAX).to_timestamp().is_err());
        assert_eq!(o.step_forward().step_back(), o);
    }
}
